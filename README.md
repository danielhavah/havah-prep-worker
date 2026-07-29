# HAVAH scene-prep worker — RunPod Serverless (CPU)

Scales scene prep horizontally so a single CPU pod stops being the ceiling.

```
serverless_prep/
  Dockerfile         ← Ubuntu 22.04 + WineHQ + Adobe DNG Converter 13.1 (installed at BUILD time)
  requirements.txt   ← generic deps only
  handler.py         ← bootstrap: pull raws + pipeline over S3, prep on LOCAL disk, push scene back
```

No proprietary HAVAH code is in this folder — the pipeline is fetched from the private volume's
S3 API at runtime, same as the GPU worker. Safe for a public repo.

## Why

Prep costs **~141 CPU-seconds per photo** (Adobe ~96, pipeline ~45) and saturates whatever box it
runs on. One 16-vCPU pod ≈ 400 photos/hour, and concurrent clients simply queue:

| Cores | photos/hr | 46-shot property | 10 clients × 46 |
|---|---|---|---|
| 16 (pod today) | ~400 | 12 min | ~68 min |
| 64 (bigger pod) | ~1,600 | ~5 min | ~17 min |
| **serverless ~200** | **~5,000** | **~3 min** | **~6 min** |

## Two rules

1. **Prep on LOCAL disk — never a mounted volume.** Measured 2026-07-29: the identical scene took
   **442.9s** written to the MooseFS volume vs **50.0s** on local disk (8.9×), with the CPU **95%
   idle** both times. Prep does thousands of small reads/writes and a network filesystem charges
   latency on every one. So this endpoint mounts **no** volume: raws in over S3, prep in `/scratch`,
   one bulk upload of the finished ~116 MB scene.
2. **Never reimplement the pipeline here.** `prep_scene.py` is training-exact (decode era, 3024
   into-GT-frame resample, ECC bracket→mid, cam16 own-thumbnail tone, exiftool conditioning). The
   portal calls the same module, so local and remote prep cannot drift. Verified byte-identical.

## Endpoint setup

1. **Source**: this folder in a code-free public repo → RunPod builds it. The Adobe installer is
   downloaded from Adobe's own URL at build time (not redistributed). Build is slow (~15 min) —
   Wine plus a 594 MB installer.
2. **Compute type: CPU.** More vCPU per worker helps, but many small workers beat few big ones —
   each job is one scene.
3. **Network volume: NONE** (see rule 1, and it would pin the endpoint to one datacenter).
4. **Workers**: min 0, max as high as your quota allows — this is the number that decides how fast
   a big batch and many concurrent clients go.
5. **Env**: `RUNPOD_S3_KEY`, `RUNPOD_S3_SECRET` (required — the only route to storage),
   optional `HAVAH_S3_ENDPOINT`, `HAVAH_S3_BUCKET`, `HAVAH_PREP_SCRATCH`.

The pipeline modules must be on the volume under `code/` (`prep_scene.py`, `backend.py`,
`raw_to_linear16.py`, `havah_align16.py`, `apply_dng_opcodes.py`, `cam16_transform.py`,
`lensfun_correct.py`). Re-push whenever prep changes, or workers run stale code.

## Test one scene
```bash
curl -s https://api.runpod.ai/v2/<PREP_ENDPOINT>/runsync \
  -H "Authorization: Bearer $RUNPOD_API_KEY" -H "Content-Type: application/json" \
  -d '{"input":{"scene":"scene_00000",
                "raws":[{"key":"projects/<cid>/<pid>/raws/<hash>.nef","name":"A.NEF"}, ...],
                "out_prefix":"projects/<cid>/<pid>/brackets/<stem>"}}'
```
`raws` must already be ordered **darkest→brightest** — the portal does that with `_order_brackets`;
the worker preserves the order for slot assignment. Expect
`{"ok":true,"timings":{"download":…,"prep":~50,"upload":…}}`.
