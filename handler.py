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
SHARED_RAWS = os.path.join(SCRATCH, "raws_shared")   # phase-1 downloads land here, symlinked per scene

# ── Per-scene resource cost — MEASURED, not guessed (pod, 2026-07-30, 5-raw scene) ───────────────
#   peak work-dir disk 365 MB · DNG cache 61 MB · raws pulled ~150 MB  →  ~0.6 GB
#   peak RSS 1.79 GB
# These two numbers decide how many scenes a worker runs at once, so a wrong guess silently throttles
# the whole endpoint. The previous code assumed 1 GB/scene of disk and had no RAM bound at all; on a
# 128-vCPU worker with a small container disk that capped the pool at THREE processes out of 96
# available (observed in logs-havah-prep-worker.txt) — a 30x throttle nothing reported.
PER_SCENE_DISK = float(os.environ.get("HAVAH_PREP_SCENE_GB", "0.6")) * 1024 ** 3
PER_SCENE_RSS = float(os.environ.get("HAVAH_PREP_SCENE_RSS_GB", "2.0")) * 1024 ** 3
DISK_RESERVE = float(os.environ.get("HAVAH_PREP_DISK_RESERVE_GB", "2.0")) * 1024 ** 3
RAM_RESERVE = float(os.environ.get("HAVAH_PREP_RAM_RESERVE_GB", "2.0")) * 1024 ** 3

_s3_client = None
_code_ready = False


def _log(m):
    print(f"[prep] {m}", flush=True)


# ── S3 (get_object / list_objects_v2 / upload_fileobj only — the gateway 403s head_object) ────
_xfer_cfg = None


def _transfer_config():
    """upload_fileobj without an explicit config spins up its OWN TransferManager with
    max_concurrency=10 THREADS PER CALL. We already fan out across files with XFER_THREADS, so the
    real demand was 8 x 10 = 80 connections against a pool of 16 — botocore then logs
    "Connection pool is full, discarding connection" and renegotiates TLS for the overflow.
    Measured 2026-07-30 in logs-havah-prep-worker.txt: 101 such warnings in one job.
    Files here are ~20 MB, so single-threaded per file is the right shape; parallelism stays at the
    file level where it costs one connection each."""
    global _xfer_cfg
    if _xfer_cfg is None:
        from boto3.s3.transfer import TransferConfig
        _xfer_cfg = TransferConfig(use_threads=False, multipart_threshold=64 * 1024 ** 2,
                                   multipart_chunksize=32 * 1024 ** 2)
    return _xfer_cfg


def _s3():
    global _s3_client
    if _s3_client is None:
        import boto3
        from botocore.config import Config
        k = os.environ.get("RUNPOD_S3_KEY", "").strip()
        s = os.environ.get("RUNPOD_S3_SECRET", "").strip()
        if not (k and s):
            raise RuntimeError("RUNPOD_S3_KEY / RUNPOD_S3_SECRET are not set on this endpoint")
        # Pool must cover every thread that can be in flight at once, with slack — an undersized
        # pool does not fail, it silently serialises and re-handshakes TLS (see _transfer_config).
        _s3_client = boto3.client("s3", endpoint_url=S3_ENDPOINT, aws_access_key_id=k,
                                  aws_secret_access_key=s, region_name=S3_REGION,
                                  config=Config(signature_version="s3v4",
                                                max_pool_connections=max(32, XFER_THREADS * 4),
                                                retries={"max_attempts": 5, "mode": "standard"}))
    return _s3_client


# Transient failures the RunPod S3 gateway returns under concurrency. The nasty one is
# "failed to fetch user keys: unexpected status 503" delivered as **AccessDenied** — botocore's
# retry policy treats AccessDenied as a permanent client error and never retries it, so the scene
# just dies. Measured 2026-07-30: 10 of 30 scenes lost this way with 2 workers uploading at once.
_RETRYABLE = ("failed to fetch user keys", "SlowDown", "ServiceUnavailable",
              "InternalError", "RequestTimeout", "BrokenPipe", "Connection reset",
              "DECRYPTION_FAILED_OR_BAD_RECORD_MAC")


def _is_transient(msg):
    # Any 5xx the gateway reports — "An error occurred (503|524|500|502) when calling ...".
    # Listing codes individually missed 524 (a proxy timeout) and lost a scene on 2026-07-30;
    # match the whole class instead. 4xx stays permanent, EXCEPT the AccessDenied above, which is
    # a 503 from the key service wearing the wrong label.
    if "An error occurred (5" in msg:
        return True
    return any(s in msg for s in _RETRYABLE)


def _s3_retry(what, fn, *a, **kw):
    """Call an S3 op, retrying the gateway's transient auth/throttle failures with backoff."""
    delay = 1.0
    for attempt in range(6):
        try:
            return fn(*a, **kw)
        except Exception as exc:
            msg = str(exc)
            if attempt == 5 or not _is_transient(msg):
                raise
            _log(f"{what}: transient S3 error, retry {attempt+1}/5 in {delay:.0f}s ({msg[:90]})")
            if any(s in msg for s in ("DECRYPTION_FAILED", "Connection reset", "BrokenPipe")):
                # Socket-level damage — the client's pooled connection is unusable. Auth 503s and
                # throttles are NOT this: dropping the client for those would make every concurrent
                # thread rebuild its pool at the moment the gateway is already struggling.
                global _s3_client
                _s3_client = None
            time.sleep(delay)
            delay = min(delay * 2, 20.0)


def _get_file(key, dest):
    os.makedirs(os.path.dirname(dest), exist_ok=True)

    def _do():
        body = _s3().get_object(Bucket=S3_BUCKET, Key=key)["Body"]
        with open(dest, "wb") as f:
            shutil.copyfileobj(body, f, length=8 * 1024 * 1024)
    _s3_retry(f"get {os.path.basename(key)}", _do)
    return os.path.getsize(dest)


def _list(prefix):
    keys, tok = [], None
    while True:
        kw = {"Bucket": S3_BUCKET, "Prefix": prefix}
        if tok:
            kw["ContinuationToken"] = tok
        r = _s3_retry("list", lambda: _s3().list_objects_v2(**kw))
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


def _scene_xfer_threads():
    """Transfer threads PER SCENE, so the whole worker stays within a sane total.

    XFER_THREADS is a per-scene number; multiplied by a pool of 24 it becomes 192 simultaneous
    PutObjects from ONE worker, and two workers doubled that. The RunPod S3 gateway responds by
    failing key lookups — 10 of 30 scenes lost on 2026-07-30. Cap the worker's total in flight and
    divide it among the scenes actually running.

    The budget is 48, not 16. Measured the same day: a budget of 16 gave pool-24 scenes ONE upload
    thread each and the per-scene upload went 16.9s -> 66s, pushing a 30-scene job from 203s to
    294s. Reliability came from bounding the stampede AND retrying; it did not need this much
    strangling. Floor of 2 threads keeps a big pool from serialising. Tune with
    HAVAH_S3_TOTAL_THREADS as an endpoint env var — no image rebuild needed."""
    total = int(os.environ.get("HAVAH_S3_TOTAL_THREADS", "48"))
    pool = max(1, int(os.environ.get("_HAVAH_PREP_POOL_ACTUAL", "1")))
    return max(2, min(XFER_THREADS, -(-total // pool)))


def _push_dir(local_dir, prefix):
    """One bulk upload of the finished scene (~116 MB) — the only volume traffic this worker makes."""
    files = [(os.path.join(r, f), os.path.relpath(os.path.join(r, f), local_dir))
             for r, _d, fs in os.walk(local_dir) for f in fs]

    def _one(pair):
        path, rel = pair

        def _do():
            with open(path, "rb") as fh:
                _s3().upload_fileobj(fh, S3_BUCKET, f"{prefix.strip('/')}/{rel}",
                                     Config=_transfer_config())
        _s3_retry(f"put {rel}", _do)
        return rel
    with ThreadPoolExecutor(max_workers=_scene_xfer_threads()) as ex:
        return sorted(ex.map(_one, files))


def _read_int(path):
    try:
        with open(path) as f:
            v = f.read().strip()
        return int(v) if v and v != "max" else None
    except Exception:
        return None


def _cg_field(path, *names):
    """Sum the named fields out of a cgroup flat-keyed file (memory.stat)."""
    try:
        want, total, hit = set(names), 0, False
        with open(path) as f:
            for line in f:
                p = line.split()
                if len(p) >= 2 and p[0] in want:
                    total += int(p[1]); hit = True
        return total if hit else None
    except Exception:
        return None


def _cpu_count():
    """Cores this container may actually run on.

    os.cpu_count() reports the HOST's cores, not the container's share. Measured on the portal pod
    2026-07-30: os.cpu_count() said 96 while nproc/affinity said 16 — a 6x over-count that would
    size the pool for a machine we do not have. sched_getaffinity is what nproc uses; a CFS quota
    (cpu.max / cpu.cfs_quota_us) can bind tighter still."""
    n = None
    try:
        n = len(os.sched_getaffinity(0))
    except Exception:
        pass
    n = n or os.cpu_count() or 4
    try:                                               # v2: "<quota> <period>" on one line
        with open("/sys/fs/cgroup/cpu.max") as f:
            parts = f.read().split()
        if len(parts) == 2 and parts[0] != "max":
            n = min(n, max(1, int(parts[0]) // int(parts[1])))
    except Exception:
        pass
    quota = _read_int("/sys/fs/cgroup/cpu/cpu.cfs_quota_us")               # v1
    period = _read_int("/sys/fs/cgroup/cpu/cpu.cfs_period_us") or 100000
    if quota and quota > 0:
        n = min(n, max(1, quota // period))
    return max(1, n)


def _mem_available():
    """Bytes of RAM this container may actually use — limit minus the NON-reclaimable part.

    Two traps, both measured on the pod 2026-07-30:
      * /proc/meminfo reports the HOST (755 GB) while the container's cgroup limit was 32 GB.
      * cgroup usage counts PAGE CACHE. Here usage was 19.5 GB of a 32 GB limit, but 18.9 GB of it
        was cache and only 0.4 GB was RSS. Naively using limit-usage gave 11.6 GB "available" and
        throttled the pool to 4 — cache is reclaimed under pressure and must not be counted."""
    lim = _read_int("/sys/fs/cgroup/memory.max")                            # v2
    if lim:
        used = _cg_field("/sys/fs/cgroup/memory.stat", "anon", "slab_unreclaimable")
        if used is None:
            used = _read_int("/sys/fs/cgroup/memory.current") or 0
        return max(0, lim - used)
    lim = _read_int("/sys/fs/cgroup/memory/memory.limit_in_bytes")          # v1
    if lim and lim < (1 << 62):                       # v1 writes a huge sentinel when unlimited
        used = _cg_field("/sys/fs/cgroup/memory/memory.stat", "total_rss")
        if used is None:
            used = _read_int("/sys/fs/cgroup/memory/memory.usage_in_bytes") or 0
        return max(0, lim - used)
    try:
        with open("/proc/meminfo") as f:
            for line in f:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) * 1024
    except Exception:
        pass
    return 8 * 1024 ** 3


def _pool_size(n_scenes):
    """How many scenes this worker preps at once — cores, bounded by REAL disk and RAM headroom.

    NEVER let this cap silently. Each bound is computed separately and the binding one is logged,
    because the failure mode is invisible: the job still succeeds, just 30x slower, and the only
    symptom is a per-scene time that looks fine. Set HAVAH_PREP_POOL to override entirely."""
    forced = int(os.environ.get("HAVAH_PREP_POOL", "0") or 0)
    cores_total = _cpu_count()
    # 0.5, not 0.75. Every concurrent scene runs its own Adobe DNG Converter under Wine, which is
    # far heavier than one core's worth. Measured on a 32-vCPU worker, 2026-07-30:
    #   pool 15 -> prep median 37.8s, 0.173 scenes/s per worker, 0 failures
    #   pool 24 -> prep median 91.7s, 0.161 scenes/s per worker, and a DNG CONVERSION FAILURE
    # Past ~half the cores, per-scene time more than doubles, throughput drops, and Adobe starts
    # losing conversions outright. More concurrency was strictly worse in every dimension.
    frac = float(os.environ.get("HAVAH_PREP_CORE_FRAC", "0.5"))
    by_cores = max(1, int(cores_total * frac))
    try:
        free = shutil.disk_usage(SCRATCH).free
    except Exception:
        free = 8 * 1024 ** 3
    by_disk = max(1, int(max(0, free - DISK_RESERVE) // PER_SCENE_DISK))
    ram = _mem_available()
    by_ram = max(1, int(max(0, ram - RAM_RESERVE) // PER_SCENE_RSS))

    limits = [(by_cores, "cores"), (by_disk, "DISK"), (by_ram, "RAM")]
    headroom = min(v for v, _ in limits)
    n = max(1, min(forced if forced > 0 else headroom, n_scenes))
    bound = ("forced" if forced > 0 else
             "scenes" if n_scenes < headroom else min(limits)[1])
    _log(f"pool={n} (bound by {bound}) — "
         f"cores {cores_total}→{by_cores}, disk {free/1024**3:.0f}GiB→{by_disk}, "
         f"ram {ram/1024**3:.0f}GiB→{by_ram}, scenes {n_scenes}")
    if bound in ("DISK", "RAM") and n < by_cores // 2:
        _log(f"WARNING: {bound} is throttling this worker to {n} of {by_cores} usable cores. "
             f"Raise the endpoint's container {'disk' if bound == 'DISK' else 'memory'} — "
             f"each scene needs ~{PER_SCENE_DISK/1024**3:.1f}GiB disk / "
             f"{PER_SCENE_RSS/1024**3:.1f}GiB RAM.")
    return n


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
        # Phase 1 already pulled every raw into the shared dir and ran Adobe over all of them at
        # full width; skip the per-scene download when the file is there. Falls back to fetching
        # (single-scene jobs, or a phase-1 failure) so this path still works on its own.
        os.makedirs(raw_dir, exist_ok=True)
        _todo = []
        for r in raws:
            _base = os.path.basename(r["key"])
            _shared = os.path.join(SHARED_RAWS, _base)
            _dest = os.path.join(raw_dir, _base)
            if os.path.exists(_shared) and os.path.getsize(_shared) > 0:
                os.symlink(_shared, _dest) if not os.path.exists(_dest) else None
            else:
                _todo.append((r["key"], _dest))
        if _todo:
            with ThreadPoolExecutor(max_workers=max(1, min(_scene_xfer_threads(), len(_todo)))) as ex:
                list(ex.map(lambda kv: _get_file(kv[0], kv[1]), _todo))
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
        # Drop this scene's intermediate DNGs too. They live in a job-wide cache dir
        # (ensure_dng writes <cache>/<raw stem>.dng) and nothing else ever reads them again —
        # a worker sees each raw exactly once. Left alone they accumulate ~61 MB per scene for the
        # whole job, which is unbudgeted disk and would make _pool_size's estimate optimistic on a
        # long batch. Each raw belongs to exactly one scene, so a child only deletes its own.
        _cache = os.environ.get("HAVAH_DNG_CACHE") or os.path.join(SCRATCH, "dng_cache")
        for _r in (spec.get("raws") or []):
            try:
                os.remove(os.path.join(_cache,
                                       os.path.splitext(os.path.basename(_r["key"]))[0] + ".dng"))
            except Exception:
                pass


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
        # Children read this to size their own transfer fan-out (see _scene_xfer_threads); set it
        # before the fork so every child inherits the same value.
        os.environ["_HAVAH_PREP_POOL_ACTUAL"] = str(n)

        # ── PHASE 1: pull every raw, then run Adobe over ALL of them at full width ────────────
        # Without this, the prep pool is the only source of Adobe concurrency: with 12 scenes the
        # worker ran 12 converters on ~24 usable cores, and inside each scene the 5 brackets were
        # converted ONE AFTER ANOTHER — 60 conversions in 5 sequential rounds, half the box idle.
        # ensure_dng_parallel runs many single-threaded converters at once (the same call the
        # portal uses to pre-warm LOCAL prep, which is why local prep got fast in July). Doing it
        # up front turns those 5 rounds into ~2.5 and lets the pool phase run on a warm cache.
        # NON-DESTRUCTIVE: same converter, same files, same cache dir, same DNGs — only how many
        # run at once changes. Falls through to the old per-scene path on any failure.
        t_ph1 = t_dng = 0.0
        n_raws = 0
        if len(scenes) > 1:
            try:
                os.makedirs(SHARED_RAWS, exist_ok=True)
                _want = {}
                for _sp in scenes:
                    for _r in (_sp.get("raws") or []):
                        _want[_r["key"]] = os.path.join(SHARED_RAWS, os.path.basename(_r["key"]))
                _need = [(k, v) for k, v in _want.items()
                         if not (os.path.exists(v) and os.path.getsize(v) > 0)]
                _t = time.time()
                if _need:
                    with ThreadPoolExecutor(max_workers=max(4, XFER_THREADS * 2)) as _ex:
                        list(_ex.map(lambda kv: _get_file(kv[0], kv[1]), _need))
                t_ph1 = time.time() - _t
                n_raws = len(_want)

                from raw_to_linear16 import ensure_dng_parallel as _edp, DEFAULT_DNG_CACHE as _ddc
                _adobe = max(1, min(int(_cpu_count() * float(
                    os.environ.get("HAVAH_DNG_CORE_FRAC", "0.9"))), n_raws))
                _t = time.time()
                _edp(list(_want.values()), cache_dir=_ddc, workers=_adobe, batch=4)
                t_dng = time.time() - _t
                _log(f"phase1: {n_raws} raw(s) pulled in {t_ph1:.0f}s, converted by {_adobe} "
                     f"parallel Adobe process(es) in {t_dng:.0f}s")
            except Exception as _p1:
                _log(f"phase1 skipped ({_p1}) — scenes will convert their own raws")
        # Discard the client the code-fetch just used, so the children never inherit a live socket
        # even before their own reset (belt and braces — this class of bug is silent and partial).
        global _s3_client
        _s3_client = None
        _log(f"{len(scenes)} scene(s) across {n} process(es) on {_cpu_count()} usable vCPU")
        _waves = -(-len(scenes) // n)
        if _waves > 1:
            _log(f"{_waves} waves of {n} — expect ~{_waves} x per-scene time for this job")
        if n == 1:
            results = [_do_scene(scenes[0])] if len(scenes) == 1 else [_do_scene(s) for s in scenes]
        else:
            import multiprocessing as mp
            with mp.get_context("fork").Pool(processes=n) as pool:
                results = list(pool.imap_unordered(_do_scene, scenes))
        shutil.rmtree(SHARED_RAWS, ignore_errors=True)     # phase-1 raws, ~30 MB each
        failed = [r for r in results if not r.get("ok")]
        preps = [r["timings"]["prep"] for r in results if r.get("ok") and r.get("timings")]
        _log(f"done: {len(results)-len(failed)}/{len(results)} ok in {time.time()-t0:.1f}s "
             f"(median prep {sorted(preps)[len(preps)//2] if preps else '?'}s)")
        return {"ok": not failed, "results": results, "failed": len(failed),
                "timings": {"total": round(time.time() - t0, 1), "scenes": len(scenes),
                            "pool": n, "vcpu": _cpu_count(), "waves": _waves,
                            "phase1_download": round(t_ph1, 1), "phase1_adobe": round(t_dng, 1),
                            "phase1_raws": n_raws}}
    except Exception as exc:
        return {"ok": False, "error": str(exc), "log_tail": traceback.format_exc()[-3000:]}


if __name__ == "__main__":
    _log(f"starting — scratch={SCRATCH} bucket={S3_BUCKET}")
    runpod.serverless.start({"handler": handler})
