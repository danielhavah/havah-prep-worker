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

Job input (all paths RELATIVE to the volume root):
    {
      "scene":       "scene_00000",                       # name for the produced scene dir
      "raws":        [{"key": "projects/<cid>/<pid>/raws/<hash>.nef",
                       "name": "DSC_1234.NEF"}, ...],     # ORDERED darkest→brightest by the portal
      "out_prefix":  "projects/<cid>/<pid>/brackets/<stem>",
      "match_softening": 1, "tone_xfer": 0, "tone_xfer_sat": 0.85, "cam16_prep": true
    }
Returns {ok, scene, uploaded, timings, log_tail}.

Endpoint env: RUNPOD_S3_KEY / RUNPOD_S3_SECRET (required), HAVAH_S3_ENDPOINT, HAVAH_S3_BUCKET.
"""
import os
import sys
import time
import json
import shutil
import traceback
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


def handler(job):
    t0 = time.time()
    inp = job.get("input", {}) or {}
    raws = inp.get("raws") or []
    if not raws or not inp.get("out_prefix"):
        return {"ok": False, "error": "raws[] and out_prefix are required"}

    work = os.path.join(SCRATCH, f"job_{job.get('id') or int(time.time()*1000)}")
    timings = {}
    try:
        _ensure_code()
        os.environ.setdefault("HAVAH_DNG_WINE", "1")
        os.environ.setdefault("WINEPREFIX", "/root/.wine")
        os.environ.setdefault("WINEDEBUG", "-all")
        os.environ.setdefault(
            "HAVAH_DNG_CONVERTER",
            "/root/.wine/drive_c/Program Files/Adobe/Adobe DNG Converter/Adobe DNG Converter.exe")
        # DNG cache on LOCAL disk too — it is written and re-read during decode.
        os.environ.setdefault("HAVAH_DNG_CACHE", os.path.join(SCRATCH, "dng_cache"))

        import backend, prep_scene                                    # noqa: E402
        from backend import read_exif, compute_ev100                  # noqa: E402

        # 1. pull this scene's raws to local disk (parallel)
        t = time.time()
        raw_dir = os.path.join(work, "raws")
        def _pull(r):
            return _get_file(r["key"], os.path.join(raw_dir, os.path.basename(r["key"])))
        with ThreadPoolExecutor(max_workers=XFER_THREADS) as ex:
            got = sum(ex.map(_pull, raws))
        timings["download"] = round(time.time() - t, 1)

        # 2. register them the way the portal does — save_dataset_scene resolves paths via FILES.
        #    The portal already ordered `raws` darkest→brightest, so slot assignment is preserved.
        ordered = []
        for r in raws:
            path = os.path.join(raw_dir, os.path.basename(r["key"]))
            fid = os.path.splitext(os.path.basename(r["key"]))[0]
            ex_ = read_exif(path)
            backend.FILES[fid] = {
                "id": fid, "name": r.get("name") or os.path.basename(path), "path": path,
                "exif": ex_, "ev": compute_ev100(ex_.get("iso"), ex_.get("fnumber"),
                                                 ex_.get("shutter_s"), ex_.get("bias")),
                "is_raw": True, "ext": os.path.splitext(path)[1].lower()}
            ordered.append(fid)

        # 3. prep — ON LOCAL DISK (rule 1)
        t = time.time()
        scene_root = os.path.join(work, "prepped")
        prep_scene.prep_one(0, ordered, scene_root,
                            match_softening=int(inp.get("match_softening", 1)),
                            tone_xfer=int(inp.get("tone_xfer", 0)),
                            tone_xfer_sat=float(inp.get("tone_xfer_sat", 0.85)),
                            cam16_prep=bool(inp.get("cam16_prep", True)))
        timings["prep"] = round(time.time() - t, 1)

        # 4. one bulk upload of the finished scene
        t = time.time()
        produced = os.path.join(scene_root, "train", "scene_00000")
        if not os.path.isdir(produced):
            return {"ok": False, "error": "prep produced no scene dir", "timings": timings}
        uploaded = _push_dir(produced, inp["out_prefix"])
        timings["upload"] = round(time.time() - t, 1)
        timings["total"] = round(time.time() - t0, 1)
        _log(f"{inp.get('scene')}: {timings} ({got/1e6:.0f} MB in, {len(uploaded)} files out)")
        return {"ok": True, "scene": inp.get("scene"), "uploaded": uploaded, "timings": timings}
    except Exception as exc:
        return {"ok": False, "error": str(exc), "timings": timings,
                "log_tail": traceback.format_exc()[-3000:]}
    finally:
        shutil.rmtree(work, ignore_errors=True)     # bound local disk across concurrent jobs


if __name__ == "__main__":
    _log(f"starting — scratch={SCRATCH} bucket={S3_BUCKET}")
    runpod.serverless.start({"handler": handler})
