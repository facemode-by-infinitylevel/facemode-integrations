import asyncio
import json
import unittest
from unittest.mock import patch

from livekit import rtc

from livekit_plugins_facemode import avatar as avatar_module
from livekit_plugins_facemode.avatar import AvatarSession
from livekit_plugins_facemode.models import LiveKitRoom, SessionDetails

from test_ingestion import _FakeWebSocket, _PostClient, _Response, _fake_connect


def _running_avatar(room):
    """A session that already negotiated the canonical protocol once."""
    avatar = AvatarSession(
        api_key="api-key",
        avatar_id="avatar-1",
        api_url="https://api.example.test/api",
    )
    avatar.session = SessionDetails.from_api(
        {
            "sessionId": "session-123",
            "room": room.to_payload(),
            "workerStatus": "ACTIVE",
            "ingestion": {
                "ready": True,
                "url": "wss://worker.example.test/ws/session-123",
                "wsToken": "token-1",
            },
        }
    )
    avatar._websocket = _FakeWebSocket()
    avatar._protocol_started.set()
    avatar._protocol_response.set()
    avatar._audio_sample_rate = 16000
    avatar._audio_channels = 1
    avatar._session_log_marker = "session-123"
    return avatar


def _reconnect_response(token):
    return _Response(
        json.dumps(
            {
                "workerStatus": "ACTIVE",
                "ingestion": {
                    "ready": True,
                    "url": "wss://worker.example.test/ws/session-123",
                    "wsToken": token,
                    "headers": {},
                },
            }
        )
    )


class _PlaybackHarness:
    """Wires a running avatar to its audio output and captures playback reports."""

    def __init__(self, avatar):
        self.avatar = avatar
        self.output = avatar_module._FaceModeAudioOutput(avatar)
        avatar._audio_output = self.output
        self.finished = []
        self.output.on("playback_finished", self.finished.append)

    def frame(self, samples=160, rate=16000):
        return rtc.AudioFrame(
            data=b"\x01\x00" * samples,
            sample_rate=rate,
            num_channels=1,
            samples_per_channel=samples,
        )

    async def capture(self, count=2, samples=160, rate=16000):
        for _ in range(count):
            await self.output.capture_frame(self.frame(samples, rate))

    def utterance_ended(self, seq, cancelled=False):
        self.avatar._dispatch_message(
            json.dumps(
                {"type": "utterance_ended", "seq": seq, "cycles": 3, "cancelled": cancelled}
            )
        )

    def control_types(self):
        return [
            m["type"]
            for m in self.avatar._websocket.text_messages()
            if m["type"] in ("start_utterance", "end_utterance", "cancel_utterance")
        ]

    def control_seq(self, message_type):
        return next(
            m["seq"]
            for m in self.avatar._websocket.text_messages()
            if m["type"] == message_type
        )


class _RoomMixin:
    def setUp(self):
        self.room = LiveKitRoom(
            url="wss://livekit.example.test",
            token="worker-room-token",
            name="room-123",
        )


class LiveKitPlaybackReportingTests(_RoomMixin, unittest.IsolatedAsyncioTestCase):
    async def test_playback_finished_waits_for_server_confirmation(self):
        harness = _PlaybackHarness(_running_avatar(self.room))
        await harness.capture(count=2)  # 2 x 10ms at 16kHz = 0.02s of audio
        harness.output.flush()
        await harness.avatar._drain_control_tasks()

        # end_utterance went out, but playback must not be reported yet
        self.assertIn("end_utterance", harness.control_types())
        self.assertEqual(harness.finished, [])

        harness.utterance_ended(harness.control_seq("end_utterance"))
        self.assertEqual(len(harness.finished), 1)
        event = harness.finished[0]
        self.assertFalse(event.interrupted)
        self.assertAlmostEqual(event.playback_position, 0.02, places=3)

    async def test_interruption_after_flush_sends_end_then_cancel(self):
        harness = _PlaybackHarness(_running_avatar(self.room))
        await harness.capture(count=2)
        harness.output.flush()
        harness.output.clear_buffer()
        await harness.avatar._drain_control_tasks()

        types = harness.control_types()
        self.assertIn("end_utterance", types)
        self.assertIn("cancel_utterance", types)
        self.assertLess(types.index("end_utterance"), types.index("cancel_utterance"))

        # exactly one report for the single captured segment, interrupted
        self.assertEqual(len(harness.finished), 1)
        self.assertTrue(harness.finished[0].interrupted)

    async def test_confirmed_completion_then_idle_interruption_sends_no_cancel(self):
        harness = _PlaybackHarness(_running_avatar(self.room))
        await harness.capture(count=1)
        harness.output.flush()
        await harness.avatar._drain_control_tasks()
        harness.utterance_ended(harness.control_seq("end_utterance"))
        self.assertEqual(len(harness.finished), 1)

        # playback fully confirmed: a later stray clear_buffer is a no-op
        harness.output.clear_buffer()
        await harness.avatar._drain_control_tasks()
        self.assertNotIn("cancel_utterance", harness.control_types())
        self.assertEqual(len(harness.finished), 1)

    async def test_reconnect_settles_pending_playback_as_interrupted(self):
        harness = _PlaybackHarness(_running_avatar(self.room))
        await harness.capture(count=2)
        harness.output.flush()
        await harness.avatar._drain_control_tasks()
        self.assertEqual(harness.finished, [])

        # transport drops while the protocol is still up, as in the receiver path
        harness.avatar._start_reconnect()
        self.assertEqual(len(harness.finished), 1)
        self.assertTrue(harness.finished[0].interrupted)
        harness.avatar._reconnect_task.cancel()
        try:
            await harness.avatar._reconnect_task
        except asyncio.CancelledError:
            pass

    async def test_end_dropped_during_reconnect_settles_segment(self):
        harness = _PlaybackHarness(_running_avatar(self.room))
        await harness.capture(count=1)
        # simulate transport loss before the end send executes: the protocol
        # is down, so end_utterance silently cannot go out
        harness.avatar._protocol_started.clear()
        harness.output.flush()
        await harness.avatar._drain_control_tasks()

        self.assertNotIn("end_utterance", harness.control_types())
        self.assertEqual(len(harness.finished), 1)
        self.assertTrue(harness.finished[0].interrupted)
        self.assertEqual(harness.avatar._pending_playback, {})

    async def test_pipelined_segments_each_report_exactly_once(self):
        harness = _PlaybackHarness(_running_avatar(self.room))
        # segment A completes input-side
        await harness.capture(count=1)
        harness.output.flush()
        await harness.avatar._drain_control_tasks()
        # segment B starts before A's confirmation arrives, then interruption
        await harness.capture(count=1)
        harness.output.flush()
        harness.output.clear_buffer()
        await harness.avatar._drain_control_tasks()

        self.assertEqual(len(harness.finished), 2)
        self.assertTrue(all(ev.interrupted for ev in harness.finished))
        self.assertEqual(harness.avatar._pending_playback, {})

    async def test_unmatched_utterance_ended_is_ignored(self):
        harness = _PlaybackHarness(_running_avatar(self.room))
        harness.utterance_ended(999)
        self.assertEqual(harness.finished, [])

    async def test_failed_capture_settles_framework_segment(self):
        harness = _PlaybackHarness(_running_avatar(self.room))
        harness.avatar._websocket.closed = True

        with self.assertRaises(RuntimeError):
            await harness.output.capture_frame(harness.frame())

        self.assertEqual(len(harness.finished), 1)
        self.assertTrue(harness.finished[0].interrupted)
        self.assertEqual(harness.output._pending_playback_count, 0)

    async def test_fatal_error_reuses_one_session_cleanup_task(self):
        avatar = _running_avatar(self.room)
        deleted = []

        async def fake_delete(session_id):
            deleted.append(session_id)

        avatar._delete_session = fake_delete
        avatar._dispatch_message(
            json.dumps({"type": "error", "code": "INTERNAL_ERROR", "message": "fatal", "fatal": True})
        )

        task = avatar._session_cleanup_task
        self.assertIsNotNone(task)
        self.assertIs(avatar._ensure_session_cleanup(), task)
        await task
        self.assertEqual(deleted, ["session-123"])


class LiveKitReconnectRetryTests(_RoomMixin, unittest.IsolatedAsyncioTestCase):
    async def test_retry_rearms_protocol_response_event(self):
        """A failed attempt sets _protocol_response through the error path; the
        next attempt must clear it or _wait_for_send_ready spins freely."""
        avatar = _running_avatar(self.room)
        # first socket negotiates with the WRONG session id: the error path
        # records a protocol error, which also sets the response event
        bad_socket = _FakeWebSocket(session_id="wrong-session")
        good_socket = _FakeWebSocket(session_id="session-123")
        client = _PostClient(
            [_reconnect_response("token-2"), _reconnect_response("token-3")]
        )
        event_states = []
        original_request = avatar._request_reconnect_session

        async def recording_request():
            event_states.append(avatar._protocol_response.is_set())
            return await original_request()

        avatar._request_reconnect_session = recording_request

        with (
            patch(
                "livekit_plugins_facemode.avatar.websockets.connect",
                _fake_connect([bad_socket, good_socket], []),
            ),
            patch(
                "livekit_plugins_facemode.avatar.aiohttp.ClientSession",
                return_value=client,
            ),
        ):
            avatar._protocol_started.clear()
            avatar._protocol_response.clear()
            await avatar._reconnect()

        # reconnect eventually succeeded on the good socket
        self.assertTrue(avatar._protocol_started.is_set())
        self.assertIsNone(avatar._protocol_error)
        # two attempts happened; the second must have re-armed a cleared event
        self.assertEqual(len(event_states), 2)
        self.assertFalse(event_states[1])


if __name__ == "__main__":
    unittest.main()
