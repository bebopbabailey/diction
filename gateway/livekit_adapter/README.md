# Diction Streaming Gateway

This directory contains Bebop's fixed, streaming-only bridge for the Diction
iOS self-hosted protocol. The custom gateway image owns the complete request:

```text
Diction WebSocket
  -> frame-for-frame 16 kHz mono PCM relay
  -> LiveKit NVIDIA STT plugin
  -> existing NVIDIA Riva streaming listener
  -> ordered final transcript segments
  -> one direct llama.cpp cleanup request
  -> Diction {"text":"..."} response
```

There is no PCM batch buffer, normalization map, vocabulary rewrite, LiteLLM
hop, cleanup retry, or Diction LLM feature flag. Diction's optional context
frame is relayed and ignored by the adapter; the app's My Words behavior
remains client-owned.

## Public WebSocket contract

The existing Diction client contract is unchanged:

```text
GET /v1/audio/stream?language=en
client binary: signed 16-bit little-endian mono PCM at 16 kHz
client text: optional context JSON
client text: {"action":"done"}
server text: {"text":"<cleaned transcript>"}
```

The gateway relays frames to the loopback-only adapter at
`ws://127.0.0.1:8091/v1/audio/stream`. It returns one response after Riva has
drained final transcript events. `POST /v1/audio/transcriptions` intentionally
returns HTTP 501.

## Downstream boundaries

The adapter requires:

- `RIVA_SERVER`: existing insecure Riva gRPC listener in `host:port` form.
- `CLEANUP_URL`: direct llama.cpp
  `/v1/chat/completions` endpoint; no credential is sent.
- `CLEANUP_PROMPT_FILE`: optional override of the image-owned prompt path,
  which defaults to `/etc/diction/transcript-cleanup.prompt`.

Riva is fixed to English, 16 kHz mono audio, its deployed streaming model,
punctuation disabled, diarization disabled, and zero connection retries.
Interim events are discarded. Each non-empty `FINAL_TRANSCRIPT` alternative is
appended once and joined with a single space.

Cleanup is one non-streaming `local-cleanup` request with the prompt as the
system message, the exact joined Riva text as the user message, temperature
zero, and an 8,192-token output ceiling. There is no input-length or truncation
logic. An HTTP error, timeout, malformed or empty response, or non-empty
`reasoning_content` returns the raw Riva transcript without retry.

## Local verification

From `gateway/`:

```sh
go test ./...
python3 -m unittest livekit_adapter/test_adapter.py
docker build --tag diction-gateway:local .
```

The Python tests require the pinned packages in `requirements.txt`. Runtime
addresses and credentials must remain outside this repository.
