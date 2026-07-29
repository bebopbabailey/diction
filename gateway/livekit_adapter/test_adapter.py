"""Contract tests for the streaming-only LiveKit adapter."""

from __future__ import annotations

import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiohttp import ClientSession, ClientTimeout, web
from aiohttp.test_utils import TestClient, TestServer
from livekit.agents import stt

import adapter as adapter_module


class FakeRecognizeStream:
    def __init__(self) -> None:
        self.frames: list[object] = []
        self.events: asyncio.Queue[object | None] = asyncio.Queue()
        self.closed = False

    def push_frame(self, frame: object) -> None:
        self.frames.append(frame)

    def end_input(self) -> None:
        interim = SimpleNamespace(
            type=stt.SpeechEventType.INTERIM_TRANSCRIPT,
            alternatives=[SimpleNamespace(text="ignored interim")],
        )
        first = SimpleNamespace(
            type=stt.SpeechEventType.FINAL_TRANSCRIPT,
            alternatives=[SimpleNamespace(text="tail scale")],
        )
        second = SimpleNamespace(
            type=stt.SpeechEventType.FINAL_TRANSCRIPT,
            alternatives=[SimpleNamespace(text="um")],
        )
        self.events.put_nowait(interim)
        self.events.put_nowait(first)
        self.events.put_nowait(second)
        self.events.put_nowait(None)

    def __aiter__(self) -> FakeRecognizeStream:
        return self

    async def __anext__(self) -> object:
        event = await self.events.get()
        if event is None:
            raise StopAsyncIteration
        return event

    async def aclose(self) -> None:
        self.closed = True


class FakeSTT:
    def __init__(self, stream: FakeRecognizeStream) -> None:
        self.recognize_stream = stream
        self.stream_options: dict[str, object] | None = None

    def stream(self, **kwargs: object) -> FakeRecognizeStream:
        self.stream_options = kwargs
        return self.recognize_stream


class AdapterTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.http_session = ClientSession(timeout=ClientTimeout(total=1))
        self.adapter = adapter_module.Adapter(
            riva_server="unused:50051",
            cleanup_url="http://127.0.0.1:1/v1/chat/completions",
            prompt="Literal punctuation only.",
            http_session=self.http_session,
        )
        self.fake_stream = FakeRecognizeStream()
        self.adapter._stt = FakeSTT(self.fake_stream)
        self.adapter._cleanup = AsyncMock(
            return_value=("Tail scale—um.", False)
        )

        app = web.Application()
        app.router.add_get("/v1/audio/stream", self.adapter.stream)
        self.client = TestClient(TestServer(app))
        await self.client.start_server()

    async def asyncTearDown(self) -> None:
        await self.client.close()
        await self.http_session.close()

    async def test_pcm_stream_assembles_only_final_segments_without_normalizing(
        self,
    ) -> None:
        websocket = await self.client.ws_connect("/v1/audio/stream?language=en")
        await websocket.send_str(
            json.dumps({"customWords": [{"word": "Tailscale"}]})
        )
        await websocket.send_bytes(bytes(3_200))
        await websocket.send_str(json.dumps({"action": "done"}))

        response = await websocket.receive_json()
        self.assertEqual(response, {"text": "Tail scale—um."})
        await websocket.receive()
        for _ in range(20):
            if self.fake_stream.closed:
                break
            await asyncio.sleep(0.01)
        self.adapter._cleanup.assert_awaited_once_with("tail scale um")
        self.assertEqual(len(self.fake_stream.frames), 1)
        self.assertEqual(self.fake_stream.frames[0].sample_rate, 16_000)
        self.assertEqual(self.fake_stream.frames[0].num_channels, 1)
        self.assertIsNotNone(self.adapter._stt.stream_options)
        connection_options = self.adapter._stt.stream_options["conn_options"]
        self.assertEqual(connection_options.max_retry, 0)
        self.assertTrue(self.fake_stream.closed)

    async def test_invalid_pcm_frame_closes_without_cleanup(self) -> None:
        websocket = await self.client.ws_connect("/v1/audio/stream")
        await websocket.send_bytes(b"\x00")

        response = await websocket.receive()
        self.assertEqual(response.type, adapter_module.WSMsgType.CLOSE)
        self.assertEqual(response.data, 4002)
        self.adapter._cleanup.assert_not_awaited()

    async def test_done_without_audio_closes_without_cleanup(self) -> None:
        websocket = await self.client.ws_connect("/v1/audio/stream")
        await websocket.send_str(json.dumps({"action": "done"}))

        response = await websocket.receive()
        self.assertEqual(response.type, adapter_module.WSMsgType.CLOSE)
        self.assertEqual(response.data, 4004)
        self.adapter._cleanup.assert_not_awaited()

    async def test_cleanup_request_is_exactly_one_plain_chat(self) -> None:
        requests: list[dict[str, object]] = []

        async def clean(request: web.Request) -> web.Response:
            requests.append(await request.json())
            return web.json_response(
                {"choices": [{"message": {"content": "Raw—um."}}]}
            )

        cleanup_app = web.Application()
        cleanup_app.router.add_post("/v1/chat/completions", clean)
        cleanup_server = TestServer(cleanup_app)
        await cleanup_server.start_server()
        try:
            self.adapter._cleanup = adapter_module.Adapter._cleanup.__get__(
                self.adapter,
                adapter_module.Adapter,
            )
            self.adapter._cleanup_url = str(
                cleanup_server.make_url("/v1/chat/completions")
            )
            cleaned, fallback = await self.adapter._cleanup("raw um")
        finally:
            await cleanup_server.close()

        self.assertEqual(cleaned, "Raw—um.")
        self.assertFalse(fallback)
        self.assertEqual(
            requests,
            [
                {
                    "model": "local-cleanup",
                    "messages": [
                        {
                            "role": "system",
                            "content": "Literal punctuation only.",
                        },
                        {"role": "user", "content": "raw um"},
                    ],
                    "temperature": 0,
                    "max_tokens": 8_192,
                    "stream": False,
                }
            ],
        )

    async def test_reasoning_cleanup_response_returns_raw_transcript(self) -> None:
        async def reason(_request: web.Request) -> web.Response:
            return web.json_response(
                {
                    "choices": [
                        {
                            "message": {
                                "content": "Rewritten.",
                                "reasoning_content": "I changed it.",
                            }
                        }
                    ]
                }
            )

        cleanup_app = web.Application()
        cleanup_app.router.add_post("/v1/chat/completions", reason)
        cleanup_server = TestServer(cleanup_app)
        await cleanup_server.start_server()
        try:
            self.adapter._cleanup = adapter_module.Adapter._cleanup.__get__(
                self.adapter,
                adapter_module.Adapter,
            )
            self.adapter._cleanup_url = str(
                cleanup_server.make_url("/v1/chat/completions")
            )
            cleaned, fallback = await self.adapter._cleanup("raw um")
        finally:
            await cleanup_server.close()

        self.assertEqual(cleaned, "raw um")
        self.assertTrue(fallback)

    async def test_cleanup_http_failure_returns_raw_transcript(self) -> None:
        async def fail(_request: web.Request) -> web.Response:
            return web.json_response({"error": "unavailable"}, status=503)

        cleanup_app = web.Application()
        cleanup_app.router.add_post("/v1/chat/completions", fail)
        cleanup_server = TestServer(cleanup_app)
        await cleanup_server.start_server()
        try:
            self.adapter._cleanup = adapter_module.Adapter._cleanup.__get__(
                self.adapter,
                adapter_module.Adapter,
            )
            self.adapter._cleanup_url = str(
                cleanup_server.make_url("/v1/chat/completions")
            )
            cleaned, fallback = await self.adapter._cleanup("raw unpunctuated")
        finally:
            await cleanup_server.close()

        self.assertEqual(cleaned, "raw unpunctuated")
        self.assertTrue(fallback)

    async def test_riva_configuration_disables_backend_punctuation(self) -> None:
        with patch.object(adapter_module.nvidia, "STT") as constructor:
            adapter_module.Adapter(
                riva_server="riva.example:50051",
                cleanup_url="http://cleanup.example/v1/chat/completions",
                prompt="Literal punctuation only.",
                http_session=self.http_session,
            )

        constructor.assert_called_once_with(
            server="riva.example:50051",
            use_ssl=False,
            model="conformer-en-US-asr-streaming-asr-bls-ensemble",
            language_code="en-US",
            sample_rate=16_000,
            punctuate=False,
            enable_diarization=False,
        )

    def test_downstream_endpoints_are_required(self) -> None:
        with patch.dict(adapter_module.os.environ, {}, clear=True):
            with self.assertRaisesRegex(RuntimeError, "RIVA_SERVER is required"):
                adapter_module.required_env("RIVA_SERVER")


if __name__ == "__main__":
    unittest.main()
