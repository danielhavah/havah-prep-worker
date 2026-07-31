# HAVAH scene-prep worker — GENERIC image: Wine + Adobe DNG Converter + deps + a thin bootstrap.
# NO proprietary HAVAH code is baked in. The prep pipeline (prep_scene.py, backend.py, …) is pulled
# from the PRIVATE network volume over its S3 API at runtime, exactly like the GPU worker.
#
# Why this image exists: prep is ~141 CPU-seconds per photo (Adobe ~96, pipeline ~45) and saturates
# whatever box it runs on, so a single CPU pod is a hard ceiling — ~400 photos/hour, and several
# clients uploading at once simply queue. Serverless CPU workers scale that out and back to zero.
#
# Baking Adobe in at BUILD time also kills the pod's setup_pod.sh rebuild-on-every-restart problem.
# The installer is downloaded from Adobe's own URL during the build; it is not redistributed here.
FROM ubuntu:22.04

ENV DEBIAN_FRONTEND=noninteractive
ENV WINEPREFIX=/root/.wine WINEARCH=win64 WINEDEBUG=-all
ENV WINEDLLOVERRIDES="mscoree=d;mshtml=d"

# ── system + Python 3.11 ──────────────────────────────────────────────────────────────────────
RUN apt-get update && apt-get install -y --no-install-recommends \
        software-properties-common wget ca-certificates gnupg curl xvfb cabextract \
        libgl1 libglib2.0-0 exiftool \
    && add-apt-repository -y ppa:deadsnakes/ppa \
    && apt-get update && apt-get install -y --no-install-recommends \
        python3.11 python3.11-venv python3.11-dev python3-pip \
    && rm -rf /var/lib/apt/lists/*

# ── WineHQ stable (Ubuntu's own Wine is too old for the Adobe converter) ──────────────────────
# dpkg --add-architecture i386 is REQUIRED and easy to miss: winehq-stable depends on 32-bit libs
# even for a win64 prefix, and without i386 enabled apt cannot resolve them and dies with exit 100.
# (First build failed exactly here, 2026-07-30.)
RUN dpkg --add-architecture i386 \
    && mkdir -pm755 /etc/apt/keyrings \
    && wget -qO /etc/apt/keyrings/winehq-archive.key https://dl.winehq.org/wine-builds/winehq.key \
    && wget -qNP /etc/apt/sources.list.d/ https://dl.winehq.org/wine-builds/ubuntu/dists/jammy/winehq-jammy.sources \
    && apt-get update \
    && apt-get install -y --install-recommends winehq-stable \
    && rm -rf /var/lib/apt/lists/* \
    && wine --version

# ── Adobe DNG Converter 18.4.1 under Wine, INSTALLED AT BUILD TIME ────────────────────────────
# USE THE SAME VERSION THE MAC USES — that is the one the dataset was built with, so it defines
# the lens correction the weights were trained on. This previously pinned 13.1 with a comment
# claiming 13.1 was the reference; that was BACKWARDS (Daniel, 2026-07-31). 13.1 was the drift.
#
# 13.1 also predates any camera released after early 2020, so it silently could not read them:
# a Sony A7 IV (ILCE-7M4) upload died with "DNG conversion failed" on all 31 scenes, after prep,
# with no useful message. Keep this current or new cameras break the same way.
#
# Downloaded from Adobe's own URL at build time, not redistributed. NOTE THE FILENAME PATTERN:
# current builds are AdobeDNGConverter_x64_<major>_<minor>.exe. The old DNGConverter_<v>.exe form
# only exists for legacy versions — guessing that pattern for 18.x returns 404 and makes it look
# like Adobe stopped hosting them. It hasn't.
# THE SILENT FLAG IS NOT /S. 13.1 was an NSIS installer (/S); 18.4.1 is INNO SETUP, which ignores
# /S entirely — it exits 0 having installed nothing, so the failure looks like "Wine can't run it"
# rather than "wrong flag". Cost an hour on 2026-07-31. Inno wants /VERYSILENT.
# The `test -f` below is what turns a silent no-op into a failed build instead of a broken image.
ARG DNG_URL=https://download.adobe.com/pub/adobe/dng/win/AdobeDNGConverter_x64_18_4_1.exe
RUN xvfb-run -a wineboot --init >/dev/null 2>&1 || true \
    && wget -qO /tmp/dng.exe "$DNG_URL" \
    && xvfb-run -a wine /tmp/dng.exe /VERYSILENT /SUPPRESSMSGBOXES /NORESTART >/dev/null 2>&1 || true \
    && sleep 5 && rm -f /tmp/dng.exe \
    && test -f "/root/.wine/drive_c/Program Files/Adobe/Adobe DNG Converter/Adobe DNG Converter.exe" \
    && echo "Adobe DNG Converter installed"

WORKDIR /app
COPY requirements.txt .
RUN python3.11 -m pip install --no-cache-dir -r requirements.txt

COPY handler.py .

# Prep MUST write to local container disk, never to a mounted network volume: measured 2026-07-29,
# the identical scene took 442.9s on MooseFS vs 50.0s on local disk (8.9x) with the CPU 95% idle.
ENV HAVAH_PREP_SCRATCH=/scratch
RUN mkdir -p /scratch

CMD ["python3.11", "-u", "handler.py"]
