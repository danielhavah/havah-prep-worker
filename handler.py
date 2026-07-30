#!/usr/bin/env python3
"""HAVAH scene prep — RunPod Serverless CPU worker (bootstrap).

The ONLY code baked into the image. The prep pipeline itself (prep_scene.py + backend.py + the
raw/align/cam16 modules) is pulled from the PRIVATE network volume over its S3 API at runtime, so
nothing proprietary lives in the repo or the image.

WHY THIS EXISTS
    Prep costs ~141 CPU-seconds per photo (Adobe ~96, pipeline ~45) and saturates whatever box it
    runs on. One 16-vCPU pod tops out near 400 photos/hour, and several clients uploading at once
    just queue behind each other. These workers scale that out horizontally and back to zero.

TWO RULES THAT ARE NOT NEGOTIABLE
  1. **Prep on LOCAL disk.** Measured 2026-07-29: the identical scene took 442.9s written onto the
     MooseFS volume vs 50.0s on local disk — 8.9x, with the CPU 95% IDLE both times. Prep does
     thousands of small reads/writes and a network filesystem charges latency on every one. This
     worker therefore mounts NO volume: it pulls raws to /scratch, preps there, and pushes the
     finished ~116 MB scene back in one bulk upload.
  2. **The pipeline is training-exact.** prep_scene.py defines the environment the weights were
     trained in (decode era, 3024 into-GT-frame resample, ECC bracket→mid, cam16 own-thumbnail
     tone, exiftool conditioning). This file must never reimplement any of it — it only moves
     bytes around and calls prep_scene.prep_one.

MANY SCENES PER JOB. A worker here is a whole 32-vCPU machine; prepping one scene per job would
use ~2 of those cores and idle 30. So a job carries a LIST of scenes and preps them across a
process pool sized to the container. With a 2-worker quota that is ~24 scenes in flight (64 cores)
versus 16 on the portal pod — batching matters more than the worker count.

Job input (all paths RELATIVE to the volume root):
    {
      "scenes": [                                        # one or many; single-scene form also works
        {"scene": "scene_00000",
         "raws":  [{"key": "projects/<cid>/<pid>/raws/<hash>.nef",
                    "name": "DSC_1234.NEF"}, ...],       # ORDERED darkest→brightest by the portal
         "out_prefix": "projects/<cid>/<pid>/scenes/train/scene_00000"},
        ...
      ],
      "match_softening": 1, "tone_xfer": 0, "tone_xfer_sat": 0.85, "cam16_prep": true
    }
Returns {ok, results:[{scene, ok, uploaded, timings}], failed, timings}.

Endpoint env: RUNPOD_S3_KEY / RUNPOD_S3_SECRET (required), HAVAH_S3_ENDPOINT, HAVAH_S3_BUCKET.
"""
import os
import sys
import time
import json
import shutil
import traceback
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

import runpod

S3_ENDPOINT = os.environ.get("HAVAH_S3_ENDPOINT", "https://s3api-eu-ro-1.runpod.io")
S3_BUCKET = os.environ.get("HAVAH_S3_BUCKET", "rru7ojhsr7")
S3_REGION = os.environ.get("HAVAH_S3_REGION", "EU-RO-1")
XFER_THREADS = int(os.environ.get("HAVAH_S3_THREADS", "8"))
SCRATCH = os.environ.get("HAVAH_PREP_SCRATCH", "/scratch")
CODE_DIR = os.path.join(SCRATCH, "code")

_s3_client = None
_code_ready = False


def _log(m):
    print(f"[prep] {m}", flush=True)


# ── S3 (get_object / list_objects_v2 / upload_fileobj only — the gateway 403s head_object) ────
def _s3():
    global _s3_client
    if _s3_client is None:
        import boto3
        from botocore.config import Config
        k = os.environ.get("RUNPOD_S3_KEY", "").strip()
        s = os.environ.get("RUNPOD_S3_SECRET", "").strip()
        if not (k and s):
            raise RuntimeError("RUNPOD_S3_KEY / RUNPOD_S3_SECRET are not set on this endpoint")
        _s3_client = boto3.client("s3", endpoint_url=S3_ENDPOINT, aws_access_key_id=k,
                                  aws_secret_access_key=s, region_name=S3_REGION,
                                  config=Config(signature_version="s3v4",
                                                max_pool_connections=XFER_THREADS * 2,
                                                retries={"max_attempts": 5, "mode": "standard"}))
    return _s3_client


def _get_file(key, dest):
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    body = _s3().get_object(Bucket=S3_BUCKET, Key=key)["Body"]
    with open(dest, "wb") as f:
        shutil.copyfileobj(body, f, length=8 * 1024 * 1024)
    return os.path.getsize(dest)


def _list(prefix):
    keys, tok = [], None
    while True:
        kw = {"Bucket": S3_BUCKET, "Prefix": prefix}
        if tok:
            kw["ContinuationToken"] = tok
        r = _s3().list_objects_v2(**kw)
        keys += [o["Key"] for o in r.get("Contents", []) if not o["Key"].endswith("/")]
        if not r.get("IsTruncated"):
            return keys
        tok = r.get("NextContinuationToken")


def _ensure_code():
    """Pipeline modules, once per cold start. Kept on the private volume, never in the image."""
    global _code_ready
    if _code_ready and os.path.exists(os.path.join(CODE_DIR, "prep_scene.py")):
        return
    t = time.time()
    keys = _list("code/")
    with ThreadPoolExecutor(max_workers=XFER_THREADS) as ex:
        list(ex.map(lambda k: _get_file(k, os.path.join(CODE_DIR, k[len("code/"):])), keys))
    need = ("prep_scene.py", "backend.py", "raw_to_linear16.py", "havah_align16.py")
    missing = [n for n in need if not os.path.exists(os.path.join(CODE_DIR, n))]
    if missing:
        raise RuntimeError(f"prep modules missing from s3://{S3_BUCKET}/code/: {missing}")
    if CODE_DIR not in sys.path:
        sys.path.insert(0, CODE_DIR)
    _log(f"code: {len(keys)} modules in {time.time()-t:.1f}s")
    _code_ready = True


def _push_dir(local_dir, prefix):
    """One bulk upload of the finished scene (~116 MB) — the only volume traffic this worker makes."""
    files = [(os.path.join(r, f), os.path.relpath(os.path.join(r, f), local_dir))
             for r, _d, fs in os.walk(local_dir) for f in fs]

    def _one(pair):
        path, rel = pair
        with open(path, "rb") as fh:
            _s3().upload_fileobj(fh, S3_BUCKET, f"{prefix.strip('/')}/{rel}")
        return rel
    with ThreadPoolExecutor(max_workers=XFER_THREADS) as ex:
        return sorted(ex.map(_one, files))


def _pool_size(n_scenes):
    """Concurrency = cores, bounded by local disk. Peak per in-flight scene is ~730 MB (five
    full-res 16-bit TIFs, overwritten in place by the 3024 resize); the finished scene is ~116 MB
    and leaves immediately after upload."""
    cores = max(1, (os.cpu_count() or 4) * 3 // 4)
    try:
        free = shutil.disk_usage(SCRATCH).free
    except Exception:
        free = 8 * 1024 ** 3
    by_disk = max(1, int(free * 0.8 // 1_000_000_000))
    return max(1, min(n_scenes, cores, by_disk))


def _do_scene(spec):
    """Download → prep on LOCAL disk → upload → clean up. Runs in a forked child.

    FIRST: drop any inherited S3 client. fork() copies the parent's boto3 client — including its
    live TLS socket — so several children would write into the same connection and tear each other's
    stream apart. Measured 2026-07-30: 8 of 46 scenes died with
    "[SSL: DECRYPTION_FAILED_OR_BAD_RECORD_MAC]". Each process must build its own."""
    global _s3_client
    _s3_client = None
    import backend, prep_scene                                        # inherited via fork
    from backend import read_exif, compute_ev100
    scene = spec.get("scene") or "scene_00000"
    work = os.path.join(SCRATCH, f"s_{os.getpid()}_{scene}")
    timings = {}
    try:
        shutil.rmtree(work, ignore_errors=True)
        t = time.time()
        raw_dir = os.path.join(work, "raws")
        raws = spec["raws"]
        with ThreadPoolExecutor(max_workers=min(8, len(raws))) as ex:
            list(ex.map(lambda r: _get_file(r["key"], os.path.join(raw_dir,
                        os.path.basename(r["key"]))), raws))
        timings["download"] = round(time.time() - t, 1)

        ordered = []
        for r in raws:                       # portal already ordered these darkest→brightest
            path = os.path.join(raw_dir, os.path.basename(r["key"]))
            fid = os.path.splitext(os.path.basename(r["key"]))[0]
            ex_ = read_exif(Path(path))          # read_exif inspects .suffix — must be a Path
            backend.FILES[fid] = {
                "id": fid, "name": r.get("name") or os.path.basename(path), "path": path,
                "exif": ex_, "ev": compute_ev100(ex_.get("iso"), ex_.get("fnumber"),
                                                 ex_.get("shutter_s"), ex_.get("bias")),
                "is_raw": True, "ext": os.path.splitext(path)[1].lower()}
            ordered.append(fid)

        t = time.time()
        scene_root = os.path.join(work, "prepped")
        # prep_one does `scenes_root / "train" / ...` — pass a Path, exactly as the portal does.
        prep_scene.prep_one(0, ordered, Path(scene_root),
                            match_softening=int(spec.get("match_softening", 1)),
                            tone_xfer=int(spec.get("tone_xfer", 0)),
                            tone_xfer_sat=float(spec.get("tone_xfer_sat", 0.85)),
                            cam16_prep=bool(spec.get("cam16_prep", True)))
        timings["prep"] = round(time.time() - t, 1)

        produced = os.path.join(scene_root, "train", "scene_00000")
        if not os.path.isdir(produced):
            return {"scene": scene, "ok": False, "error": "prep produced no scene dir"}
        t = time.time()
        uploaded = _push_dir(produced, spec["out_prefix"])
        timings["upload"] = round(time.time() - t, 1)
        return {"scene": scene, "ok": True, "uploaded": uploaded, "timings": timings}
    except Exception as exc:
        return {"scene": scene, "ok": False, "error": str(exc),
                "log_tail": traceback.format_exc()[-1500:]}
    finally:
        shutil.rmtree(work, ignore_errors=True)


def handler(job):
    t0 = time.time()
    inp = job.get("input", {}) or {}
    scenes = inp.get("scenes")
    if not scenes:                                    # single-scene form (back-compat)
        if inp.get("raws") and inp.get("out_prefix"):
            scenes = [{k: inp[k] for k in ("scene", "raws", "out_prefix") if k in inp}]
        else:
            return {"ok": False, "error": "scenes[] (or raws[]+out_prefix) required"}
    # per-job flags apply to every scene unless the scene overrides them
    for sp in scenes:
        for k in ("match_softening", "tone_xfer", "tone_xfer_sat", "cam16_prep"):
            if k in inp and k not in sp:
                sp[k] = inp[k]
    try:
        _ensure_code()
        os.environ.setdefault("HAVAH_DNG_WINE", "1")
        os.environ.setdefault("WINEPREFIX", "/root/.wine")
        os.environ.setdefault("WINEDEBUG", "-all")
        os.environ.setdefault(
            "HAVAH_DNG_CONVERTER",
            "/root/.wine/drive_c/Program Files/Adobe/Adobe DNG Converter/Adobe DNG Converter.exe")
        os.environ.setdefault("HAVAH_DNG_CACHE", os.path.join(SCRATCH, "dng_cache"))

        n = _pool_size(len(scenes))
        # Discard the client the code-fetch just used, so the children never inherit a live socket
        # even before their own reset (belt and braces — this class of bug is silent and partial).
        global _s3_client
        _s3_client = None
        _log(f"{len(scenes)} scene(s) across {n} process(es) on {os.cpu_count()} vCPU")
        if n == 1:
            results = [_do_scene(scenes[0])] if len(scenes) == 1 else [_do_scene(s) for s in scenes]
        else:
            import multiprocessing as mp
            with mp.get_context("fork").Pool(processes=n) as pool:
                results = list(pool.imap_unordered(_do_scene, scenes))
        failed = [r for r in results if not r.get("ok")]
        preps = [r["timings"]["prep"] for r in results if r.get("ok") and r.get("timings")]
        _log(f"done: {len(results)-len(failed)}/{len(results)} ok in {time.time()-t0:.1f}s "
             f"(median prep {sorted(preps)[len(preps)//2] if preps else '?'}s)")
        return {"ok": not failed, "results": results, "failed": len(failed),
                "timings": {"total": round(time.time() - t0, 1), "scenes": len(scenes),
                            "pool": n}}
    except Exception as exc:
        return {"ok": False, "error": str(exc), "log_tail": traceback.format_exc()[-3000:]}


if __name__ == "__main__":
    _log(f"starting — scratch={SCRATCH} bucket={S3_BUCKET}")
    runpod.serverless.start({"handler": handler})
