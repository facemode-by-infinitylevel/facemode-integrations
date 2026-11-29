import asyncio
import json
import unittest

from pipecat.frames.frames import InterruptionFrame, TTSAudioRawFrame, TTSStartedFrame
from pipecat.processors.frame_processor import FrameDirection

from pipecat_facemode.models import LiveKitRoom, SessionDetails
from pipecat_facemode.service import FaceModeVideoService

from test_reconnect import (
    _FakeWebSocket,
    _RecordingClient,
    _session_payload,
)


def _started_service(testcase, websocket=None):
    service = FaceModeVideoService(
        api_key="api-key",
        room=testcase.room,
        http_session=_RecordingClient(),
        input_provider="deepgram",
        protocol_timeout=5.0,
    )
    service.session = SessionDetails.from_api(_session_payload("token-initial", testcase.room))
    service.websocket = websocket or _FakeWebSocket()
    service._started = True
    service._protocol_started = True
    service._protocol_start_sent = True
    service._protocol_started_event.set()
    service._audio_sample_rate = 24_000
    service._audio_channels = 1
    service._transport_ready_event.set()
    return service


def _tts_frame(service, samples=240):
    return TTSAudioRawFrame(
        audio=b"\x01\x00" * samples,
        sample_rate=service._audio_sample_rate,
        num_channels=service._audio_channels,
    )


class InterruptionHandlingTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.room = LiveKitRoom(
            url="wss://livekit.example.test",
            token="worker-room-token",
            name="room-123",
        )
        self.service = None

    async def asyncTearDown(self):
        if self.service is not None:
            self.service._stopping = True
            await self.service._shutdown(send_end_session=False)

    def control_types(self, service):
        return [
            json.loads(raw)["type"]
            for raw in service.websocket.sent_text
            if json.loads(raw)["type"] in ("start_utterance", "end_utterance", "cancel_utterance")
        ]

    async def test_interrupted_state_resets_on_tts_started_frame(self):
        service = _started_service(self)
        self.service = service
        service._interrupted = True

        await service.process_frame(TTSStartedFrame(), FrameDirection.DOWNSTREAM)
        self.assertFalse(service._interrupted)

    async def test_tts_audio_flows_again_after_interruption_reset(self):
        service = _started_service(self)
        self.service = service

        # user interrupts: gate closes, cancel goes out
        await service.process_frame(InterruptionFrame(), FrameDirection.DOWNSTREAM)
        self.assertTrue(service._interrupted)
        self.assertIn("cancel_utterance", self.control_types(service))

        # frames of the interrupted turn still in flight are dropped
        before = len(service.websocket.sent_binary)
        await service.process_frame(_tts_frame(service), FrameDirection.DOWNSTREAM)
        self.assertEqual(len(service.websocket.sent_binary), before)

        # the new conversational turn reopens the gate
        await service.process_frame(TTSStartedFrame(), FrameDirection.DOWNSTREAM)
        self.assertFalse(service._interrupted)

    async def test_cancel_sent_even_after_utterance_already_ended(self):
        service = _started_service(self)
        self.service = service
        # utterance already ended client-side (idle timer or TTSStoppedFrame),
        # but the server-side drain may still be playing out
        service._utterance_active = False

        await service.process_frame(InterruptionFrame(), FrameDirection.DOWNSTREAM)
        self.assertIn("cancel_utterance", self.control_types(service))

    async def test_end_utterance_suppressed_when_interrupted(self):
        service = _started_service(self)
        self.service = service
        service._utterance_active = True
        service._interrupted = True

        await service._end_utterance()
        self.assertNotIn("end_utterance", self.control_types(service))

    async def test_end_utterance_sent_normally_when_not_interrupted(self):
        service = _started_service(self)
        self.service = service
        service._utterance_active = True

        await service._end_utterance()
        self.assertIn("end_utterance", self.control_types(service))

    async def test_flush_audio_drain_waits_for_mid_drain_item(self):
        service = _started_service(self)
        self.service = service

        consumed = asyncio.Event()
        release = asyncio.Event()

        async def slow_send(chunk):
            consumed.set()
            await release.wait()

        service._send_binary = slow_send  # type: ignore[method-assign]
        service._audio_drain_queue = asyncio.Queue()
        service._audio_drain_task = asyncio.create_task(service._audio_drain_loop())
        service._audio_send_due = 0.0
        await service._audio_drain_queue.put(b"x" * 100)
        await asyncio.wait_for(consumed.wait(), timeout=5)

        # the item is dequeued but not finished: empty() is True here, yet the
        # flush must still wait for task_done rather than returning early
        self.assertTrue(service._audio_drain_queue.empty())
        flush = asyncio.create_task(service._flush_audio_drain(timeout=2.0))
        await asyncio.sleep(0.05)
        self.assertFalse(flush.done())

        release.set()
        await asyncio.wait_for(flush, timeout=5)


if __name__ == "__main__":
    unittest.main()
