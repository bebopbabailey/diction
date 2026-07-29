#!/usr/bin/env python3
"""Streaming-only Diction PCM adapter for NVIDIA Riva and llama.cpp."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import time
from pathlib import Path
from typing import Any

from aiohttp import ClientSession, ClientTimeout, WSMsgType, web
from livekit import rtc
from livekit.agents import stt
from livekit.agents.types import APIConnectOptions
from livekit.plugins import nvidia

SAMPLE_RATE = 16_000
CHANNELS = 1
RIVA_MODEL = "conformer-en-US-asr-streaming-asr-bls-ensemble"
RIVA_LANGUAGE = "en-US"
DEFAULT_PROMPT_FILE = "/etc/diction/transcript-cleanup.prompt"
CLEANUP_MODEL = "local-cleanup"
MAX_OUTPUT_TOKENS = 8_192
FINAL_TIMEOUT_SECONDS = 30.0
CLEANUP_TIMEOUT_SECONDS = 15.0
INTERNAL_PORT = 8_091

logger = logging.getLogger("diction-livekit-adapter")


def required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"{name} is required")
    return value


class Adapter:
    """Own one fixed Riva-streaming-to-Gemma pipeline."""

    def __init__(
        self,
        *,
        riva_server: str,
        cleanup_url: str,
        prompt: str,
        http_session: ClientSession,
    ) -> None:
        self._cleanup_url = cleanup_url
        self._prompt = prompt
        self._http_session = http_session
        self._stt = nvidia.STT(
            server=riva_server,
            use_ssl=False,
            model=RIVA_MODEL,
            language_code=RIVA_LANGUAGE,
            sample_rate=SAMPLE_RATE,
            punctuate=False,
            enable_diarization=False,
        )

    async def health(self, _request: web.Request) -> web.Response:
        return web.json_response({"status": "ok"})

    async def stream(self, request: web.Request) -> web.WebSocketResponse:
        websocket = web.WebSocketResponse(max_msg_size=0, heartbeat=30.0)
        await websocket.prepare(request)

        recognize_stream = self._stt.stream(
            conn_options=APIConnectOptions(
                max_retry=0,
                retry_interval=0.0,
                timeout=10.0,
            )
        )
        final_segments: list[str] = []
        audio_bytes = 0
        started = time.perf_counter()

        async def collect_events() -> None:
            async for event in recognize_stream:
                if event.type != stt.SpeechEventType.FINAL_TRANSCRIPT:
                    continue
                if not event.alternatives:
                    continue
                text = event.alternatives[0].text.strip()
                if text:
                    final_segments.append(text)

        collector = asyncio.create_task(collect_events())
        done_received = False
        try:
            async for message in websocket:
                if message.type == WSMsgType.BINARY:
                    pcm = bytes(message.data)
                    if not pcm:
                        continue
                    if len(pcm) % 2 != 0:
                        await websocket.close(
                            code=4002,
                            message=b"invalid PCM frame",
                        )
                        return websocket
                    recognize_stream.push_frame(
                        rtc.AudioFrame(
                            data=pcm,
                            sample_rate=SAMPLE_RATE,
                            num_channels=CHANNELS,
                            samples_per_channel=len(pcm) // 2,
                        )
                    )
                    audio_bytes += len(pcm)
                    continue

                if message.type != WSMsgType.TEXT:
                    continue
                try:
                    payload = json.loads(message.data)
                except (TypeError, json.JSONDecodeError):
                    # Diction may send one opaque context frame. It is
                    # deliberately ignored: no backend normalization occurs.
                    continue
                if isinstance(payload, dict) and payload.get("action") == "done":
                    done_received = True
                    recognize_stream.end_input()
                    break

            if not done_received or audio_bytes == 0:
                await websocket.close(code=4004, message=b"no audio received")
                return websocket

            try:
                await asyncio.wait_for(collector, timeout=FINAL_TIMEOUT_SECONDS)
            except TimeoutError:
                await websocket.close(
                    code=4002,
                    message=b"transcription failed",
                )
                return websocket

            raw_transcript = " ".join(final_segments).strip()
            if not raw_transcript:
                await websocket.close(
                    code=4002,
                    message=b"transcription failed",
                )
                return websocket

            cleaned, used_fallback = await self._cleanup(raw_transcript)
            await websocket.send_json({"text": cleaned})
            logger.info(
                "stream complete audio_bytes=%d final_segments=%d "
                "output_chars=%d fallback=%s elapsed_ms=%d",
                audio_bytes,
                len(final_segments),
                len(cleaned),
                used_fallback,
                round((time.perf_counter() - started) * 1000),
            )
            await websocket.close()
            return websocket
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception(
                "stream failed audio_bytes=%d final_segments=%d",
                audio_bytes,
                len(final_segments),
            )
            if not websocket.closed:
                await websocket.close(code=4002, message=b"transcription failed")
            return websocket
        finally:
            if not collector.done():
                collector.cancel()
                await asyncio.gather(collector, return_exceptions=True)
            await recognize_stream.aclose()

    async def _cleanup(self, transcript: str) -> tuple[str, bool]:
        payload: dict[str, Any] = {
            "model": CLEANUP_MODEL,
            "messages": [
                {"role": "system", "content": self._prompt},
                {"role": "user", "content": transcript},
            ],
            "temperature": 0,
            "max_tokens": MAX_OUTPUT_TOKENS,
            "stream": False,
        }
        try:
            async with self._http_session.post(
                self._cleanup_url,
                json=payload,
            ) as response:
                if response.status != 200:
                    return transcript, True
                body = await response.json(content_type=None)
            message = body["choices"][0]["message"]
            reasoning = message.get("reasoning_content")
            content = message.get("content")
            if reasoning or not isinstance(content, str) or not content.strip():
                return transcript, True
            return content.strip(), False
        except (TimeoutError, KeyError, IndexError, TypeError, ValueError):
            return transcript, True
        except Exception:
            logger.exception("cleanup transport failed input_chars=%d", len(transcript))
            return transcript, True


async def build_application() -> web.Application:
    riva_server = required_env("RIVA_SERVER")
    cleanup_url = required_env("CLEANUP_URL")
    prompt_file = Path(os.getenv("CLEANUP_PROMPT_FILE", DEFAULT_PROMPT_FILE))
    prompt = prompt_file.read_text(encoding="utf-8").strip()
    if not prompt:
        raise RuntimeError("cleanup prompt is empty")

    session = ClientSession(timeout=ClientTimeout(total=CLEANUP_TIMEOUT_SECONDS))
    adapter = Adapter(
        riva_server=riva_server,
        cleanup_url=cleanup_url,
        prompt=prompt,
        http_session=session,
    )
    application = web.Application()
    application["http_session"] = session
    application.router.add_get("/health", adapter.health)
    application.router.add_get("/v1/audio/stream", adapter.stream)

    async def close_session(_application: web.Application) -> None:
        await session.close()

    application.on_cleanup.append(close_session)
    return application


async def run() -> None:
    application = await build_application()
    runner = web.AppRunner(application, access_log=None)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", INTERNAL_PORT)
    await site.start()

    gateway = await asyncio.create_subprocess_exec("/usr/local/bin/gateway")
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for handled_signal in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(handled_signal, stop.set)

    gateway_wait = asyncio.create_task(gateway.wait())
    stop_wait = asyncio.create_task(stop.wait())
    done, pending = await asyncio.wait(
        {gateway_wait, stop_wait},
        return_when=asyncio.FIRST_COMPLETED,
    )
    for task in pending:
        task.cancel()
    await asyncio.gather(*pending, return_exceptions=True)

    if gateway.returncode is None:
        gateway.terminate()
        try:
            await asyncio.wait_for(gateway.wait(), timeout=5.0)
        except TimeoutError:
            gateway.kill()
            await gateway.wait()
    await runner.cleanup()

    if gateway_wait in done and gateway.returncode:
        raise RuntimeError(f"gateway exited with status {gateway.returncode}")


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    asyncio.run(run())
