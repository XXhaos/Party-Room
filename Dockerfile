FROM docker.m.daocloud.io/library/python:3.12-slim-trixie

ARG TARGETARCH
ARG HTTP_PROXY
ARG HTTPS_PROXY
ARG GO_LIBRESPOT_VERSION=v0.10.8
ARG CLIAIRPLAY_VERSION=v0.5.29

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends \
      ca-certificates \
      curl \
      iproute2 \
      iptables \
      iputils-ping \
      libatomic1 \
      libvorbisfile3 \
      procps \
      pulseaudio \
      redsocks; \
    rm -rf /var/lib/apt/lists/*

RUN set -eux; \
    mkdir -p /app/bin /app/data /app/run; \
    arch="${TARGETARCH:-amd64}"; \
    case "${arch}" in \
      amd64|x86_64) \
        ls_arch="x86_64"; \
        ap_arch="x86_64"; \
        ;; \
      arm64|aarch64) \
        ls_arch="arm64"; \
        ap_arch="aarch64"; \
        ;; \
      *) \
        echo "Unsupported TARGETARCH: ${arch}" >&2; exit 1; \
        ;; \
    esac; \
    curl -fL --retry 3 \
      "https://github.com/devgianlu/go-librespot/releases/download/${GO_LIBRESPOT_VERSION}/go-librespot_linux_${ls_arch}.tar.gz" \
      | tar -xz -C /app/bin go-librespot; \
    curl -fL --retry 3 \
      "https://github.com/music-assistant/airplay-cli/releases/download/${CLIAIRPLAY_VERSION}/cliairplay-linux-${ap_arch}" \
      -o /app/bin/cliairplay; \
    chmod +x /app/bin/go-librespot /app/bin/cliairplay; \
    ! (ldd /app/bin/go-librespot | grep -q "not found"); \
    ! (ldd /app/bin/cliairplay | grep -q "not found")

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir --break-system-packages -r /app/requirements.txt \
    || pip install --no-cache-dir -r /app/requirements.txt

COPY server.py /app/server.py
COPY soloist_engine.py /app/soloist_engine.py
COPY spotify_catalog.py /app/spotify_catalog.py
COPY tls_manager.py /app/tls_manager.py
COPY static /app/static

ENV HTTP_PROXY="" \
    HTTPS_PROXY="" \
    ALL_PROXY="" \
    http_proxy="" \
    https_proxy="" \
    all_proxy=""

VOLUME ["/app/data"]
EXPOSE 80 443 8095

HEALTHCHECK --interval=30s --timeout=4s --start-period=10s --retries=3 \
  CMD curl -fsS http://127.0.0.1:8095/favicon.ico >/dev/null || exit 1

CMD ["python3", "/app/server.py"]
