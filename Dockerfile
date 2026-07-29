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

# ── Adobe DNG Converter 13.1 under Wine, INSTALLED AT BUILD TIME ──────────────────────────────
# 13.1 is deliberate: its lens opcodes were verified bit-identical to the Mac's 18.3, and the
# weights were trained on that exact correction. Do not bump this without re-verifying parity.
RUN xvfb-run -a wineboot --init >/dev/null 2>&1 || true \
    && wget -qO /tmp/dng.exe https://download.adobe.com/pub/adobe/dng/win/DNGConverter_13_1.exe \
    && xvfb-run -a wine /tmp/dng.exe /S >/dev/null 2>&1 || true \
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
