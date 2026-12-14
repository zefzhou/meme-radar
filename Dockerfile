# syntax=docker/dockerfile:1.7
# D11-compliant multi-stage Dockerfile for host-side memory-capped BuildKit builds.
# Supports `--secret id=git_creds` without ever baking credentials into any image layer.

FROM golang:1.23.4-bookworm AS builder

ARG GOPRIVATE=github.com/zefzhou/*
ARG GOMAXPROCS=2
ARG GOMEMLIMIT=1800MiB

ENV CGO_ENABLED=0 \
    GOTOOLCHAIN=local \
    GOPRIVATE=${GOPRIVATE} \
    GONOSUMDB=${GOPRIVATE} \
    GOMAXPROCS=${GOMAXPROCS} \
    GOMEMLIMIT=${GOMEMLIMIT}

WORKDIR /src

COPY go.mod go.sum ./

RUN --mount=type=secret,id=git_creds,required=false \
    --mount=type=ssh,required=false \
    --mount=type=cache,target=/go/pkg/mod \
    set -eu; \
    if [ -s /run/secrets/git_creds ]; then \
      git config --global credential.helper 'store --file=/run/secrets/git_creds'; \
    elif [ -n "${SSH_AUTH_SOCK:-}" ]; then \
      mkdir -p -m 0700 /root/.ssh; \
      ssh-keyscan -t ed25519,rsa github.com >> /root/.ssh/known_hosts 2>/dev/null || true; \
      git config --global url."git@github.com:".insteadOf "https://github.com/"; \
    fi; \
    go mod download; \
    rm -f /root/.gitconfig

COPY . .

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -ldflags="-s -w" -o /out/meme-radar .

FROM debian:bookworm-slim

ARG DEBIAN_FRONTEND=noninteractive

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 app \
    && useradd --uid 10001 --gid app --create-home --home-dir /home/app --shell /usr/sbin/nologin app \
    && mkdir -p /etc/meme-radar \
    && chown -R app:app /etc/meme-radar

COPY --from=builder /out/meme-radar /usr/local/bin/meme-radar
COPY configs/meme-radar.example.yaml /etc/meme-radar/meme-radar.example.yaml

ENV MALLOC_ARENA_MAX=2 \
    MEME_RADAR_LISTEN_ADDR=:8082

USER app
EXPOSE 8082

HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
  CMD curl -fsS --max-time 2 http://127.0.0.1:8082/healthz >/dev/null || exit 1

ENTRYPOINT ["/usr/local/bin/meme-radar"]
