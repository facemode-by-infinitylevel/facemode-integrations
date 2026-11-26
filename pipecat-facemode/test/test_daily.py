import asyncio
import json
import sys
import types
import unittest
from unittest.mock import patch

import pipecat_facemode.daily_client as daily_client
from pipecat_facemode.exceptions import (
    FaceModeConfigurationError,
    FaceModeNotReadyError,
)
from pipecat_facemode.models import (
    DailyRoom,
    LiveKitRoom,
    SessionDetails,
    SessionRequest,
    parse_room,
)
from pipecat_facemode.service import FaceModeVideoService


class _FakeVideoFrame:
    """daily-python VideoFrame stand-in."""

    def __init__(self, buffer, width, height, color_format="RGBA"):
        self.buffer = buffer
        self.width = width
        self.height = height
        self.color_format = color_format
        self.timestamp_us = 0


class _FakeAudioData:
    """daily-python AudioData stand-in."""

    def __init__(self, audio_frames, sample_rate=48_000, num_channels=1):
        self.audio_frames = audio_frames
        self.sample_rate = sample_rate
        self.num_channels = num_channels
        self.bits_per_sample = 16


class _FakeEventHandler:
    """daily-python EventHandler base stand-in."""

    def on_participant_joined(self, participant):
        pass

    def on_participant_updated(self, participant):
        pass

    def on_participant_left(self, participant, reason=""):
        pass

    def on_call_state_updated(self, state):
        pass

    def on_error(self, message):
        pass


class _FakeCallClient:
    """daily-python CallClient stand-in recording every interaction."""

    instances = []

    def __init__(self, event_handler=None, *args):
        if event_handler is None and args:
            event_handler = args[0]
        self.event_handler = event_handler
        self.join_calls = []
        self.leave_calls = 0
        self.released = False
        self._participants = {}
        self.video_renderers = {}
        self.audio_renderers = {}
        self.join_error = None
        self.join_silence = False
        _FakeCallClient.instances.append(self)

    def join(self, url, token=None, client_settings=None, completion=None):
        self.join_calls.append(
            {"url": url, "token": token, "settings": client_settings}
        )
        if completion is None:
            return None
        if self.join_silence:
            return None
        if self.join_error is not None:
            completion(None, self.join_error)
        else:
            completion({"joined": True}, None)
        return None

    def leave(self, completion=None):
        self.leave_calls += 1
        if completion is not None:
            completion()
        return None

    def release(self):
        self.released = True

    def participants(self):
        return self._participants

    def set_video_renderer(
        self,
        participant_id,
        callback,
        video_source="camera",
        color_format="RGBA",
        **_kwargs,
    ):
        if color_format not in ("RGB", "RGBA"):
            raise ValueError(f"invalid color format '{color_format}'")
        self.video_renderers[participant_id] = {
            "callback": callback,
            "video_source": video_source,
            "color_format": color_format,
        }

    def set_audio_renderer(
        self,
        participant_id,
        callback,
        audio_source="microphone",
        sample_rate=16_000,
        callback_interval_ms=20,
        **_kwargs,
    ):
        self.audio_renderers[participant_id] = {
            "callback": callback,
            "audio_source": audio_source,
            "sample_rate": sample_rate,
            "callback_interval_ms": callback_interval_ms,
        }


def _fake_daily_module():
    module = types.ModuleType("daily")
    module.CallClient = _FakeCallClient
    module.EventHandler = _FakeEventHandler
    module.Daily = type("Daily", (), {"init": staticmethod(lambda: None)})
    return module


def _avatar_participant(participant_id="participant-avatar", name="facemode-avatar"):
    return {"id": participant_id, "info": {"userName": name}}


def _daily_room(**kwargs):
    defaults = {
        "url": "https://customer.daily.co/room-abc",
        "token": "daily-meeting-token",
        "name": "room-abc",
    }
    defaults.update(kwargs)
    return DailyRoom(**defaults)


async def _yield(turns=8):
    for _ in range(turns):
        await asyncio.sleep(0)


class DailyRoomModelTests(unittest.TestCase):
    def test_daily_room_payload(self):
        room = _daily_room()
        self.assertEqual(room.type, "daily")
        self.assertEqual(
            room.to_payload(),
            {
                "type": "daily",
                "url": "https://customer.daily.co/room-abc",
                "token": "daily-meeting-token",
                "name": "room-abc",
            },
        )
        self.assertNotIn("daily-meeting-token", repr(room))

    def test_daily_room_requires_https_url(self):
        for bad in ("", "wss://customer.daily.co/r", "http://x.daily.co/r"):
            with self.assertRaises(ValueError):
                DailyRoom(url=bad, token="t")

    def test_daily_room_requires_token_and_type(self):
        with self.assertRaises(ValueError):
            DailyRoom(url="https://x.daily.co/r", token="")
        with self.assertRaises(ValueError):
            DailyRoom(url="https://x.daily.co/r", token="t", type="livekit")

    def test_daily_room_from_value(self):
        room = DailyRoom.from_value(
            {
                "type": "daily",
                "url": "https://x.daily.co/r",
                "token": "t",
            }
        )
        self.assertIsInstance(room, DailyRoom)
        with self.assertRaises(ValueError):
            DailyRoom.from_value({"type": "livekit", "url": "wss://x", "token": "t"})
        with self.assertRaises(ValueError):
            DailyRoom.from_value({"type": "daily", "token": "t"})
        with self.assertRaises(ValueError):
            DailyRoom.from_value("not-a-mapping")

    def test_parse_room_dispatch(self):
        self.assertIsInstance(
            parse_room({"type": "livekit", "url": "wss://x", "token": "t"}),
            LiveKitRoom,
        )
        self.assertIsInstance(
            parse_room(
                {"type": "daily", "url": "https://x.daily.co/r", "token": "t"}
            ),
            DailyRoom,
        )
        livekit = LiveKitRoom(url="wss://x", token="t")
        daily = _daily_room()
        self.assertIs(parse_room(livekit), livekit)
        self.assertIs(parse_room(daily), daily)
        for bad in (
            {"type": "agora", "url": "https://x", "token": "t"},
            {"url": "https://x.daily.co/r", "token": "t"},
            "not-a-mapping",
        ):
            with self.assertRaises(ValueError):
                parse_room(bad)

    def test_session_request_daily_omits_livekit_room_id(self):
        request = SessionRequest(
            avatar_id="avatar-1", room=_daily_room(), room_name="ignored"
        )
        payload = request.to_payload()
        self.assertNotIn("livekit_room_id", payload)
        self.assertEqual(payload["room"]["type"], "daily")
        self.assertEqual(payload["room"]["name"], "room-abc")

    def test_session_request_daily_room_name_folds_into_room(self):
        room = DailyRoom(url="https://x.daily.co/r", token="t")
        request = SessionRequest(
            avatar_id="avatar-1", room=room, room_name="named-room"
        )
        payload = request.to_payload()
        self.assertNotIn("livekit_room_id", payload)
        self.assertEqual(payload["room"]["name"], "named-room")

    def test_session_request_livekit_keeps_livekit_room_id(self):
        request = SessionRequest(
            avatar_id="avatar-1",
            room=LiveKitRoom(url="wss://x", token="t"),
            room_name="room-1",
        )
        self.assertEqual(request.to_payload()["livekit_room_id"], "room-1")

    def test_session_details_parses_daily_room(self):
        details = SessionDetails.from_api(
            {
                "sessionId": "session-daily",
                "room": _daily_room().to_payload(),
                "ingestion": {
                    "ready": True,
                    "url": "wss://worker.example.test/ws/session-daily",
                    "wsToken": "token-1",
                },
            }
        )
        self.assertIsInstance(details.room, DailyRoom)
        self.assertEqual(details.room.type, "daily")


class DailyClientTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        _FakeCallClient.instances = []
        self._fake_module = _fake_daily_module()
        patcher = patch.dict(sys.modules, {"daily": self._fake_module})
        patcher.start()
        self.addCleanup(patcher.stop)
        daily_client._daily_module = None
        self.addCleanup(setattr, daily_client, "_daily_module", None)

    def _client(self, **kwargs):
        defaults = {
            "url": "https://customer.daily.co/room-abc",
            "token": "subscriber-token",
        }
        defaults.update(kwargs)
        return daily_client.DailyRoomClient(**defaults)

    def _use_fake(self, fake):
        """Return a pre-seeded fake while still recording the event handler."""

        def factory(*args, **kwargs):
            fake.event_handler = kwargs.get("event_handler") or (
                args[0] if args else None
            )
            return fake

        self._fake_module.CallClient = factory

    async def test_missing_sdk_raises_configuration_error(self):
        with patch.dict(sys.modules, {"daily": None}):
            daily_client._daily_module = None
            with self.assertRaisesRegex(
                FaceModeConfigurationError, "pipecat-facemode\\[daily\\]"
            ):
                await self._client().join()

    async def test_join_uses_receive_only_settings_and_scans_participants(self):
        client = self._client()
        fake = _FakeCallClient()
        self._use_fake(fake)
        fake._participants = {
            "local": {"id": "local-1", "info": {"userName": "pipecat-sub"}},
            "participant-avatar": _avatar_participant(),
        }

        await client.join()

        self.assertEqual(len(fake.join_calls), 1)
        call = fake.join_calls[0]
        self.assertEqual(call["url"], "https://customer.daily.co/room-abc")
        self.assertEqual(call["token"], "subscriber-token")
        settings = call["settings"]
        self.assertFalse(settings["inputs"]["camera"]["isEnabled"])
        self.assertFalse(settings["inputs"]["microphone"]["isEnabled"])
        self.assertFalse(settings["publishing"]["camera"]["isPublishing"])
        self.assertFalse(settings["publishing"]["microphone"]["isPublishing"])
        self.assertEqual(client.avatar_participant_id, "participant-avatar")
        self.assertIn("participant-avatar", fake.video_renderers)
        self.assertIn("participant-avatar", fake.audio_renderers)

    async def test_join_failure_raises_not_ready_and_releases(self):
        fake = _FakeCallClient()
        fake.join_error = "meeting token subscriber-token rejected"
        self._use_fake(fake)
        client = self._client()

        with self.assertRaises(FaceModeNotReadyError) as ctx:
            await client.join()

        self.assertNotIn("subscriber-token", str(ctx.exception))
        self.assertTrue(fake.released)
        self.assertFalse(client.connected)

    async def test_join_timeout_is_bounded(self):
        fake = _FakeCallClient()
        fake.join_silence = True
        self._use_fake(fake)
        client = self._client()

        with self.assertRaisesRegex(FaceModeNotReadyError, "Timed out"):
            await client.join(timeout=0.05)

        self.assertTrue(fake.released)

    async def test_participant_joined_event_registers_renderers(self):
        fake = _FakeCallClient()
        self._use_fake(fake)
        fake._participants = {
            "local": {"id": "local-1", "info": {"userName": "pipecat-sub"}}
        }
        client = self._client()
        await client.join()
        self.assertEqual(client.avatar_participant_id, "")

        fake.event_handler.on_participant_joined(_avatar_participant())
        await _yield()

        self.assertEqual(client.avatar_participant_id, "participant-avatar")
        self.assertIn("participant-avatar", fake.video_renderers)
        renderer = fake.audio_renderers["participant-avatar"]
        self.assertEqual(renderer["sample_rate"], 48_000)

    async def test_non_avatar_and_local_participants_are_ignored(self):
        fake = _FakeCallClient()
        self._use_fake(fake)
        fake._participants = {
            "local": _avatar_participant("local-1"),
            "participant-other": {
                "id": "participant-other",
                "info": {"userName": "someone-else"},
            },
        }
        client = self._client()
        await client.join()

        self.assertEqual(client.avatar_participant_id, "")
        self.assertEqual(fake.video_renderers, {})
        self.assertEqual(fake.audio_renderers, {})

    async def test_participant_left_clears_avatar_tracking(self):
        fake = _FakeCallClient()
        self._use_fake(fake)
        fake._participants = {
            "local": {"id": "local-1", "info": {"userName": "pipecat-sub"}},
            "participant-avatar": _avatar_participant(),
        }
        client = self._client()
        await client.join()
        self.assertEqual(client.avatar_participant_id, "participant-avatar")

        fake.event_handler.on_participant_left(
            _avatar_participant(), "hidden"
        )
        await _yield()

        self.assertEqual(client.avatar_participant_id, "")

    async def test_set_expected_identity_rescans_participants(self):
        fake = _FakeCallClient()
        self._use_fake(fake)
        fake._participants = {
            "local": {"id": "local-1", "info": {"userName": "pipecat-sub"}},
            "participant-avatar": _avatar_participant(name="custom-worker"),
        }
        client = self._client()
        await client.join()
        self.assertEqual(client.avatar_participant_id, "")

        client.set_expected_identity("custom-worker")

        self.assertEqual(client.avatar_participant_id, "participant-avatar")

    async def test_video_frame_callback_marshals_into_queue(self):
        fake = _FakeCallClient()
        self._use_fake(fake)
        fake._participants = {
            "local": {"id": "local-1", "info": {"userName": "pipecat-sub"}},
            "participant-avatar": _avatar_participant(),
        }
        client = self._client()
        await client.join()
        callback = fake.video_renderers["participant-avatar"]["callback"]

        callback(
            "participant-avatar",
            _FakeVideoFrame(b"\x01" * 12, 2, 2),
            "camera",
        )
        frame = await asyncio.wait_for(client.next_video_frame(), timeout=2)

        self.assertEqual(frame.width, 2)
        self.assertEqual(frame.height, 2)
        self.assertEqual(frame.data, b"\x01" * 12)

    async def test_audio_chunk_callback_marshals_into_queue(self):
        fake = _FakeCallClient()
        self._use_fake(fake)
        fake._participants = {
            "local": {"id": "local-1", "info": {"userName": "pipecat-sub"}},
            "participant-avatar": _avatar_participant(),
        }
        client = self._client()
        await client.join()
        callback = fake.audio_renderers["participant-avatar"]["callback"]

        callback(
            "participant-avatar",
            _FakeAudioData(b"\x00\x01" * 480, sample_rate=48_000),
            "microphone",
        )
        chunk = await asyncio.wait_for(client.next_audio_chunk(), timeout=2)

        self.assertEqual(chunk.audio, b"\x00\x01" * 480)
        self.assertEqual(chunk.sample_rate, 48_000)
        self.assertEqual(chunk.num_channels, 1)

    async def test_video_queue_drops_oldest_when_full(self):
        client = self._client()
        await client.join()
        fake = _FakeCallClient.instances[-1]
        fake._participants = {
            "participant-avatar": _avatar_participant()
        }
        client._scan_participants()
        callback = fake.video_renderers["participant-avatar"]["callback"]

        for value in (b"first", b"second", b"third"):
            callback(
                "participant-avatar",
                _FakeVideoFrame(value * 12, 2, 2),
                "camera",
            )
        await _yield()

        frame = await client.next_video_frame()
        self.assertEqual(frame.data, b"third" * 12)

    async def test_call_state_left_closes_streams(self):
        client = self._client()
        await client.join()
        fake = _FakeCallClient.instances[-1]

        fake.event_handler.on_call_state_updated("left")
        video = await asyncio.wait_for(client.next_video_frame(), timeout=2)
        audio = await asyncio.wait_for(client.next_audio_chunk(), timeout=2)

        self.assertIsNone(video)
        self.assertIsNone(audio)
        self.assertFalse(client.connected)

    async def test_leave_unregisters_releases_and_closes(self):
        fake = _FakeCallClient()
        self._use_fake(fake)
        fake._participants = {
            "local": {"id": "local-1", "info": {"userName": "pipecat-sub"}},
            "participant-avatar": _avatar_participant(),
        }
        client = self._client()
        await client.join()

        await client.leave()

        self.assertEqual(fake.leave_calls, 1)
        self.assertTrue(fake.released)
        self.assertIsNone(fake.video_renderers["participant-avatar"]["callback"])
        self.assertIsNone(fake.audio_renderers["participant-avatar"]["callback"])
        self.assertIsNone(await client.next_video_frame())
        self.assertIsNone(await client.next_audio_chunk())

    async def test_leave_is_bounded_when_completion_never_fires(self):
        client = self._client()
        await client.join()
        fake = _FakeCallClient.instances[-1]
        fake.leave = lambda completion=None: None

        await asyncio.wait_for(client.leave(timeout=0.05), timeout=2)

        self.assertTrue(fake.released)


class _Response:
    def __init__(self, body, status=200):
        self._body = body
        self.status = status

    async def text(self):
        return self._body


class _Request:
    def __init__(self, response):
        self._response = response

    async def __aenter__(self):
        if isinstance(self._response, BaseException):
            raise self._response
        return self._response

    async def __aexit__(self, *_args):
        return False


class _RecordingClient:
    """Minimal aiohttp-shaped fake that records requests."""

    def __init__(self, *, posts=None, gets=None):
        self.post_calls = []
        self.get_calls = []
        self._posts = list(posts or [])
        self._gets = list(gets or [])

    def post(self, url, **kwargs):
        self.post_calls.append({"url": url, **kwargs})
        response = self._posts.pop(0) if self._posts else _Response("{}")
        return _Request(response)

    def get(self, url, **kwargs):
        self.get_calls.append({"url": url, **kwargs})
        response = self._gets.pop(0) if self._gets else _Response("{}")
        return _Request(response)


def _daily_session_payload(room, token="one-time-token"):
    return json.dumps(
        {
            "sessionId": "session-daily",
            "workerStatus": "ASSIGNED",
            "room": room.to_payload(),
            "avatarParticipantIdentity": "facemode-avatar",
            "ingestion": {
                "ready": True,
                "url": "wss://worker.example.test/ws/session-daily",
                "wsToken": token,
            },
        }
    )


class _StubDailyClient:
    """DailyRoomClient stand-in used for service-level tests."""

    instances = []

    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.joined = False
        self.left = False
        self.expected_identities = []
        _StubDailyClient.instances.append(self)

    async def join(self, **_kwargs):
        self.joined = True

    async def leave(self, **_kwargs):
        self.left = True

    def set_expected_identity(self, name):
        self.expected_identities.append(name)

    async def next_video_frame(self):
        return None

    async def next_audio_chunk(self):
        return None


class DailyInitTests(unittest.TestCase):
    """_initialize_daily must run the SDK's one-time init exactly once.

    daily-python panics in the Rust layer on a second Daily.init(), so the
    plugin coordinates with pipecat's DailyTransportClient._daily_initialized
    flag instead of probing the SDK.
    """

    def setUp(self):
        self._prior_flag = daily_client._daily_context_initialized
        daily_client._daily_context_initialized = False
        self._pipecat_client = daily_client._pipecat_daily_transport_client()
        self._prior_pipecat_flag = None
        if self._pipecat_client is not None:
            self._prior_pipecat_flag = getattr(
                self._pipecat_client, "_daily_initialized", None
            )
            self._pipecat_client._daily_initialized = False

    def tearDown(self):
        daily_client._daily_context_initialized = self._prior_flag
        if self._pipecat_client is not None:
            self._pipecat_client._daily_initialized = self._prior_pipecat_flag

    def _module(self, initializer):
        module = types.ModuleType("daily")
        module.Daily = type("Daily", (), {"init": staticmethod(initializer)})
        return module

    def test_runs_init_once_and_marks_pipecat_flag(self):
        calls = []
        module = self._module(lambda: calls.append(1))

        daily_client._initialize_daily(module)

        self.assertEqual(calls, [1])
        self.assertTrue(daily_client._daily_context_initialized)
        if self._pipecat_client is not None:
            self.assertTrue(self._pipecat_client._daily_initialized)

        daily_client._initialize_daily(module)
        self.assertEqual(calls, [1])

    def test_skips_init_when_pipecat_transport_already_initialized(self):
        if self._pipecat_client is None:
            self.skipTest("pipecat daily transport unavailable")
        self._pipecat_client._daily_initialized = True
        calls = []

        daily_client._initialize_daily(self._module(lambda: calls.append(1)))

        self.assertEqual(calls, [])
        self.assertTrue(daily_client._daily_context_initialized)

    def test_tolerates_already_initialized_runtime_error(self):
        def init():
            raise RuntimeError("daily context already initialized")

        daily_client._initialize_daily(self._module(init))

        self.assertTrue(daily_client._daily_context_initialized)

    def test_unexpected_init_error_resets_flags_and_reraises(self):
        def init():
            raise RuntimeError("no audio devices available")

        with self.assertRaisesRegex(RuntimeError, "no audio devices"):
            daily_client._initialize_daily(self._module(init))

        self.assertFalse(daily_client._daily_context_initialized)
        if self._pipecat_client is not None:
            self.assertFalse(self._pipecat_client._daily_initialized)


class DailyServiceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.room = _daily_room()

    def test_service_accepts_daily_room_mapping(self):
        service = FaceModeVideoService(
            api_key="api-key",
            room={
                "type": "daily",
                "url": "https://customer.daily.co/room-abc",
                "token": "daily-meeting-token",
            },
            subscriber_token="subscriber-token",
        )
        self.assertIsInstance(service.room_config, DailyRoom)
        self.assertEqual(service.subscriber_token, "subscriber-token")

    def test_service_rejects_unknown_room_type(self):
        with self.assertRaises(FaceModeConfigurationError):
            FaceModeVideoService(
                api_key="api-key",
                room={"type": "agora", "url": "https://x", "token": "t"},
            )

    def test_subscriber_token_falls_back_to_room_token(self):
        service = FaceModeVideoService(api_key="api-key", room=self.room)
        self.assertEqual(service.subscriber_token, "daily-meeting-token")

    async def test_create_session_sends_daily_room_without_livekit_id(self):
        room = DailyRoom(
            url="https://customer.daily.co/room-abc",
            token="daily-meeting-token",
        )
        client = _RecordingClient(
            posts=[_Response(_daily_session_payload(room), status=201)]
        )
        service = FaceModeVideoService(
            api_key="api-key",
            room=room,
            http_session=client,
            room_name="session-room",
        )

        session = await service._create_session("session-room")

        call = client.post_calls[0]
        body = call["json"]
        self.assertNotIn("livekit_room_id", body)
        self.assertEqual(body["room"]["type"], "daily")
        self.assertEqual(body["room"]["name"], "session-room")
        self.assertTrue(session.ingestion.ready)
        self.assertIsInstance(session.room, DailyRoom)

    async def test_reconnect_payload_preserves_daily_room(self):
        client = _RecordingClient(
            posts=[_Response(_daily_session_payload(self.room))]
        )
        service = FaceModeVideoService(
            api_key="api-key",
            room=self.room,
            http_session=client,
        )
        session = SessionDetails.from_api(
            json.loads(_daily_session_payload(self.room))
        )

        await service._request_session_reconnect(session)

        body = client.post_calls[0]["json"]
        self.assertEqual(set(body.keys()), {"room"})
        self.assertEqual(body["room"], self.room.to_payload())

    async def test_connect_room_dispatches_to_daily(self):
        _StubDailyClient.instances = []
        service = FaceModeVideoService(
            api_key="api-key",
            room=self.room,
            subscriber_token="subscriber-token",
            avatar_participant_identity="facemode-avatar",
        )
        with patch(
            "pipecat_facemode.service.DailyRoomClient", _StubDailyClient
        ):
            await service._connect_room()

        self.assertEqual(len(_StubDailyClient.instances), 1)
        stub = _StubDailyClient.instances[0]
        self.assertEqual(
            stub.kwargs["url"], "https://customer.daily.co/room-abc"
        )
        self.assertEqual(stub.kwargs["token"], "subscriber-token")
        self.assertTrue(stub.joined)
        self.assertIs(service._daily_client, stub)

    async def test_daily_consumers_start_and_shutdown_leaves_room(self):
        _StubDailyClient.instances = []
        service = FaceModeVideoService(api_key="api-key", room=self.room)
        stub = _StubDailyClient()
        service._daily_client = stub
        service._stopping = False
        service._accept_tracks = True

        service._subscribe_to_existing_tracks()

        self.assertIn("daily-video", service._track_tasks)
        self.assertIn("daily-audio", service._track_tasks)

        service._started = True
        service.websocket = None
        await service._shutdown(send_end_session=False)

        self.assertTrue(stub.left)
        self.assertIsNone(service._daily_client)
        self.assertEqual(service._track_tasks, {})


if __name__ == "__main__":
    unittest.main()
