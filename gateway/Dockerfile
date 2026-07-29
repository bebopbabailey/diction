FROM golang:1.23-alpine@sha256:383395b794dffa5b53012a212365d40c8e37109a626ca30d6151c8348d380b5f AS builder

WORKDIR /build
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
COPY core/ core/

RUN CGO_ENABLED=0 go build -ldflags="-s -w" -o gateway .

FROM python:3.10-slim@sha256:c1e4e6c01eb489c422288b2de34b0761ca316f7a2d98e2c33f47659a73ed108a

ARG SOURCE_REVISION=unknown
LABEL org.opencontainers.image.source="https://github.com/bebopbabailey/diction" \
      org.opencontainers.image.revision="${SOURCE_REVISION}"

RUN apt-get update \
    && apt-get install --yes --no-install-recommends ca-certificates tini \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /build/gateway /usr/local/bin/gateway
COPY livekit_adapter/requirements.txt /tmp/livekit-adapter-requirements.txt
RUN python3 -m pip install \
    --no-cache-dir \
    --disable-pip-version-check \
    --require-hashes \
    --requirement /tmp/livekit-adapter-requirements.txt \
    && rm /tmp/livekit-adapter-requirements.txt
COPY livekit_adapter/adapter.py /usr/local/lib/diction-livekit-adapter.py
COPY livekit_adapter/transcript-cleanup.prompt /etc/diction/transcript-cleanup.prompt

EXPOSE 8080

ENTRYPOINT ["/usr/bin/tini", "--", "python3", "/usr/local/lib/diction-livekit-adapter.py"]
