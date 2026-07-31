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

Measured head-to-head 2026-07-30, the SAME 30 scenes, both from a cold DNG cache:

| | Wall clock, 30 scenes | Failures |
|---|---|---|
| pod, 16 vCPU, 12 at once | 199 s (52 s Adobe pre-warm + 146 s prep) | 0 |
| 1 worker, pool 24 | 200 s | 1 (DNG conversion) |
| **2 workers, pool 15** | **105 s** | **0** |

**Concurrency past ~half the cores is strictly worse.** Each concurrent scene runs its own Adobe DNG
Converter under Wine, which costs far more than one core:

| pool (32-vCPU worker) | prep median | scenes/s per worker | failures |
|---|---|---|---|
| 6 | 32.3 s | 0.085 | 0 |
| **15** | **37.8 s** | **0.173** | **0** |
| 24 | 91.7 s | 0.161 | 1 |

Hence `HAVAH_PREP_CORE_FRAC` defaults to **0.5** (pool 16 on this worker), not 0.75. At 24 the
per-scene time more than doubles, throughput *drops*, and Adobe starts losing conversions outright.

Two workers at the right pool size beat the pod **1.9x**. Beyond speed, the bigger win is
**capacity**:

| | concurrent scenes | 10 clients × 46 shots |
|---|---|---|
| pod alone | 12, and every one steals CPU from serving the portal | ~30 min, portal sluggish throughout |
| 2 workers | 48, pod stays free | ~10 min |
| 5 workers | 120 | ~4 min |

The pod is not slow, it is *fixed*. Prep is also not currently the bottleneck — the GPU enhance
stage is — so local prep remains the default until concurrent clients actually demand otherwise.

Per-scene reference, measured 2026-07-30 — the pod is *not* slower per scene, it just has 16 cores:

| | Per scene, no contention |
|---|---|
| pod, warm DNG cache (production path — the portal pre-warms) | 41 s |
| pod, cold DNG cache | 110 s (81 s of it Adobe under Wine) |
| serverless worker, always cold | 29–36 s |

## The S3 gateway will fail under your own load

RunPod's volume S3 API answers PutObject with `AccessDenied ... failed to fetch user keys:
unexpected status 503` when hit hard — and **botocore never retries AccessDenied**, so the scene is
silently lost. Measured 2026-07-30: 10 of 30 scenes died this way with 2 workers running.

We were causing it. `HAVAH_S3_THREADS` is a PER-SCENE number, so a pool of 24 meant 192 concurrent
PutObjects from one worker. Transfer threads now come from a worker-wide budget
(`HAVAH_S3_TOTAL_THREADS`, default 16) divided by the actual pool size, and `_s3_retry` retries the
gateway's transient failures with backoff. Keep both if you touch this code: the cap alone still
loses scenes on a bad day, and the retry alone just makes the stampede last longer.

The portal also verifies **scene manifests on disk** after remote prep and preps anything missing
locally, so a gateway outage costs minutes rather than a client's upload.

## Sizing the endpoint — READ THIS BEFORE CHANGING WORKER COUNT

A worker preps `min(cores*0.75, free_disk/0.6GB, free_ram/2GB, scenes_in_job)` scenes at once.
**Container disk and memory decide throughput, not the worker quota.** Measured per scene on the
pod, 2026-07-30, 5-raw scene:

| Resource | Peak per scene |
|---|---|
| work-dir disk | 365 MB |
| DNG intermediates | 61 MB (now deleted per scene) |
| raws pulled from S3 | ~150 MB |
| **budgeted disk** | **0.6 GB** |
| **peak RSS** | **1.79 GB → budget 2.0 GB** |

Sizing is **container-aware**, which took two fixes worth knowing about (both measured on the pod,
2026-07-30, and both would have thrown the numbers off by 6x in opposite directions):

* `os.cpu_count()` reports the **host's** cores, not the container's. On the pod it said **96**
  while `nproc`/`sched_getaffinity` said **16**. The `128 vCPU` in the old worker logs was very
  likely the host too — so the real worker allocation is still unconfirmed, and the fixed worker
  now logs the truth. Sizing uses `sched_getaffinity` plus any CFS quota.
* cgroup memory usage **counts page cache**. The pod showed 19.5 GB used of a 32 GB limit, but
  18.9 GB of that was reclaimable cache and only 0.4 GB was RSS. `limit - usage` gave 11.6 GB
  "available" and would have capped the pool at 4; subtracting only anon/RSS gives the true 29.4 GB.

Sanity check: on the 16-vCPU pod the automatic calculation lands on **pool=12**, the same number
that was hand-tuned there by measurement.

### This endpoint's actual worker: 32 vCPU / 128 GB RAM

| Bound | Value | |
|---|---|---|
| cores | 32 x 0.75 | **24** |
| RAM | (128 - 2) / 2.0 | 63 |
| disk | (free - 2) / 0.6 | **set the container disk to 20 GB** and this is 30 |

So **24 scenes at once per worker** — twice the 16-vCPU pod's 12 — and RAM is nowhere near binding.
Disk is the only thing that can throttle it, and 20 GB removes that. Do not raise the container disk
beyond that expecting more: past 24 the cores bind, and that is the correct place to stop.
Give it less and it throttles — which is exactly what happened on 2026-07-30: the endpoint's small
container disk capped a 128-vCPU worker at **3–5 processes out of 96**, a 20–30x throttle that
nothing reported, because every job still succeeded and per-scene times still looked normal.
The pool now **logs its binding constraint on every job and warns loudly** when disk or RAM is the
binder. If you ever see `WARNING: DISK is throttling this worker`, raise the container disk before
touching anything else. `HAVAH_PREP_POOL` overrides the whole calculation.

## THREE rules

1. **Prep on LOCAL disk — never a mounted volume.** Measured 2026-07-29: the identical scene took
   **442.9s** written to the MooseFS volume vs **50.0s** on local disk (8.9×), with the CPU **95%
   idle** both times. Prep does thousands of small reads/writes and a network filesystem charges
   latency on every one. So this endpoint mounts **no** volume: raws in over S3, prep in `/scratch`,
   one bulk upload of the finished ~116 MB scene.
2. **Pin every dependency to the pod's versions.** Measured 2026-07-30: unpinned, the worker's
   prepped brackets differed from the pod's by up to **37% of pixels** (max delta 1756/65535) on the
   same RAWs — `rawpy` (libraw demosaic) and `lensfunpy` (lens DB) decide how a NEF becomes linear
   RGB. Any bump silently re-renders every client photo. Upgrade only alongside the pod's
   `deploy/requirements_portal.txt`, and re-run the byte-identity check below.
3. **Never reimplement the pipeline here.** `prep_scene.py` is training-exact (decode era, 3024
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
### Byte-identity check (run after ANY dependency or pipeline change)
Prep the same scene locally on the pod and remotely, then compare — first the file hashes, then the
PIXELS (`cv2.imread` both and diff the arrays). Hashes can differ harmlessly from TIFF container
details; pixels differing at all means the pipelines are NOT equivalent and the worker must not be
used. This check is what caught the unpinned-dependency drift.

`raws` must already be ordered **darkest→brightest** — the portal does that with `_order_brackets`;
the worker preserves the order for slot assignment. Expect
`{"ok":true,"timings":{"download":…,"prep":~50,"upload":…}}`.
