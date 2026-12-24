"""Pipecat FrameProcessor for FaceMode LiveKit and Daily avatar sessions."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
from collections.abc import Mapping
from typing import Any

import aiohttp
import numpy as np
import websockets
from livekit import rtc
from pipecat.frames.frames import (
    CancelFrame,
    EndFrame,
    Frame,
    ImageRawFrame,
    OutputAudioRawFrame,
    StartFrame,
    TTSAudioRawFrame,
)
from pipecat.frames.frames import InterruptionFrame

try:
    from pipecat.frames.frames import StartInterruptionFrame
except ImportError:  # Pipecat 1.7 uses InterruptionFrame for this event
    StartInterruptionFrame = None  # type: ignore[assignment,misc]

try:
    from pipecat.frames.frames import StopInterruptionFrame
except ImportError:  # Pipecat 1.7 has no separate stop event
    StopInterruptionFrame = None  # type: ignore[assignment,misc]
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor

from .daily_client import DailyRoomClient
from .exceptions import (
    FaceModeAPIError,
    FaceModeConfigurationError,
    FaceModeError,
    FaceModeNotReadyError,
    FaceModeProtocolError,
)
from .models import (
    DailyRoom,
    LiveKitRoom,
    Room,
    SessionDetails,
    SessionRequest,
    parse_room,
)

try:
    from pipecat.frames.frames import OutputImageRawFrame
except ImportError:  # pragma: no cover - depends on the installed Pipecat release
    OutputImageRawFrame = None  # type: ignore[assignment,misc]

try:
    from pipecat.frames.frames import OutputVideoRawFrame
except ImportError:  # pragma: no cover - kept for older Pipecat releases
    OutputVideoRawFrame = None  # type: ignore[assignment,misc]


logger = logging.getLogger("pipecat_facemode")

_MIN_INPUT_SAMPLE_RATE = 8_000
_MAX_INPUT_SAMPLE_RATE = 48_000
_INGESTION_READY_TIMEOUT_SECONDS = 240.0
_INGESTION_INITIAL_RETRY_SECONDS = 0.25
_INGESTION_MAX_RETRY_SECONDS = 2.0
_END_ACK_TIMEOUT_SECONDS = 3.0
_WS_OPEN_TIMEOUT_SECONDS = 240.0
_WS_CLOSE_TIMEOUT = 2.0
_APPLICATION_KEEPALIVE_SECONDS = 15.0
_APPLICATION_PONG_TIMEOUT_SECONDS = 2 * _APPLICATION_KEEPALIVE_SECONDS
# Teardown must always complete: every shutdown wait is bounded so a wedged
# LiveKit stream, send lock, or room disconnect cannot stall the EndFrame path.
_SHUTDOWN_LOCK_TIMEOUT_SECONDS = 10.0
_END_SIGNAL_TIMEOUT_SECONDS = 5.0
_TASK_JOIN_TIMEOUT_SECONDS = 3.0
_SESSION_CLEANUP_WAIT_SECONDS = 3.0
_STREAM_CLOSE_TIMEOUT_SECONDS = 2.0
_ROOM_DISCONNECT_TIMEOUT_SECONDS = 3.0
_RECONNECT_MAX_ATTEMPTS = 2
_RECONNECT_INITIAL_BACKOFF_SECONDS = 0.5
_RECONNECT_MAX_BACKOFF_SECONDS = 2.0
_MAX_BINARY_CHUNK_SECONDS = 0.1
_AUDIO_DRAIN_FLUSH_TIMEOUT_SECONDS = 10.0
_SESSION_CREATE_RETRY_BUDGET_SECONDS = 30.0
_SESSION_CREATE_INITIAL_RETRY_SECONDS = 2.0
_SESSION_CREATE_MAX_RETRY_SECONDS = 8.0
_AUDIO_DRAIN_STOP = object()
_PREFERRED_SAMPLE_RATES = frozenset(
    {8_000, 11_025, 12_000, 16_000, 22_050, 24_000, 32_000, 44_100, 48_000}
)
_SUPPORTED_CHANNELS = frozenset({1, 2})
_SUPPORTED_INPUT_PROVIDERS = frozenset(
    {
        "deepgram",
        "gemini",
        "gnani",
        "elevenlabs",
        "openai",
        "cartesia",
        "sarvam",
        "custom",
    }
)


class FaceModeVideoService(FrameProcessor):
    """Bridge Pipecat TTS audio to a FaceMode avatar room output.

    The processor creates a FaceMode session when the pipeline receives its
    ``StartFrame``. TTS PCM is sent through FaceMode's canonical WebSocket, while
    the avatar's room audio and video tracks (LiveKit or Daily, depending on
    ``room.type``) are converted back into Pipecat output frames. TTS frames are
    consumed by default so a pipeline does not send the source TTS audio and the
    avatar audio twice.

    ``room.token`` is the server-side worker token sent to FaceMode. A separate
    ``subscriber_token`` can be supplied for this processor's room connection.
    If it is omitted, the worker room token is also used for subscribing.
    Supplying separate tokens is recommended because room participant
    identities should not be reused by the avatar worker and the Pipecat
    process. ``livekit_subscriber_token`` remains as a LiveKit-only alias.
    """

    def __init__(
        self,
        *,
        api_key: str,
        room: Room | Mapping[str, Any],
        avatar_id: str = "",
        api_url: str = "https://api.facemode.io/api",
        room_name: str | None = None,
        subscriber_token: str | None = None,
        livekit_subscriber_token: str | None = None,
        avatar_participant_identity: str | None = None,
        input_provider: str | None = None,
        forward_tts_audio: bool = False,
        utterance_idle_timeout: float = 0.35,
        protocol_timeout: float = 15.0,
        api_timeout: float = 30.0,
        http_session: aiohttp.ClientSession | None = None,
        name: str | None = None,
        **kwargs: Any,
    ) -> None:
        """Create a FaceMode Pipecat processor.

        Args:
            api_key: FaceMode REST API key.
            room: Customer room object with ``type``, ``url``, and server-side
                ``token`` fields. The token is sent to FaceMode for the worker.
                ``type`` is ``livekit`` or ``daily``.
            avatar_id: Optional FaceMode avatar identifier.
            api_url: FaceMode API root. Defaults to the hosted API.
            room_name: Room name for the session record. For LiveKit it is
                required when the room itself cannot provide one. For Daily it
                is optional and folds into the room object's ``name`` field.
            subscriber_token: Optional token for this process to subscribe to
                the room (LiveKit token or Daily meeting token).
            livekit_subscriber_token: Legacy alias of ``subscriber_token``.
            avatar_participant_identity: Optional identity filter for avatar
                media; defaults to ``facemode-avatar`` when omitted. For Daily
                rooms it matches the participant ``userName``.
            input_provider: Optional speech input provider for the session. One of
                ``deepgram``, ``gemini``, ``gnani``, ``elevenlabs``, ``openai``,
                ``cartesia``, ``sarvam``, or ``custom``. The backend persists the
                value for the session lifetime; reconnects reuse it.
            forward_tts_audio: Also pass source TTS frames downstream when true.
            utterance_idle_timeout: Seconds of silence after which an utterance ends.
            protocol_timeout: WebSocket start acknowledgement timeout.
            api_timeout: REST request timeout in seconds.
            http_session: Optional caller-owned aiohttp session.
            name: Optional Pipecat processor name.
            **kwargs: Additional arguments accepted by ``FrameProcessor``.
        """
        super().__init__(name=name or "FaceModeVideoService", **kwargs)

        if not api_key:
            raise FaceModeConfigurationError("api_key is required")
        try:
            room_config = parse_room(room)
        except ValueError as error:
            raise FaceModeConfigurationError(str(error)) from error
        if not api_url:
            raise FaceModeConfigurationError("api_url is required")
        if utterance_idle_timeout <= 0:
            raise FaceModeConfigurationError("utterance_idle_timeout must be positive")
        if protocol_timeout <= 0:
            raise FaceModeConfigurationError("protocol_timeout must be positive")
        if api_timeout <= 0:
            raise FaceModeConfigurationError("api_timeout must be positive")
        if input_provider is not None:
            if not isinstance(input_provider, str) or not input_provider.strip():
                raise FaceModeConfigurationError(
                    "input_provider must be a non-empty string"
                )
            input_provider = input_provider.strip().lower()
            if input_provider not in _SUPPORTED_INPUT_PROVIDERS:
                raise FaceModeConfigurationError(
                    "input_provider must be one of "
                    f"{sorted(_SUPPORTED_INPUT_PROVIDERS)}"
                )

        self.api_key = api_key
        self.avatar_id = avatar_id
        self.api_url = api_url.rstrip("/")
        self.room_config = room_config
        self.subscriber_token = (
            subscriber_token or livekit_subscriber_token or room_config.token
        )
        self.livekit_subscriber_token = self.subscriber_token
        self.room_name = room_name
        self.avatar_participant_identity = avatar_participant_identity
        self.input_provider = input_provider
        self.forward_tts_audio = forward_tts_audio
        self.utterance_idle_timeout = utterance_idle_timeout
        self.protocol_timeout = protocol_timeout
        self.api_timeout = api_timeout
        self._http_session = http_session

        self.session: SessionDetails | None = None
        self.room: rtc.Room | None = None
        self._daily_client: DailyRoomClient | None = None
        self.websocket: Any = None

        self._lifecycle_lock = asyncio.Lock()
        self._send_lock = asyncio.Lock()
        self._reconnect_lock = asyncio.Lock()
        self._protocol_started_event = asyncio.Event()
        self._session_ended_event = asyncio.Event()
        self._avatar_ready_event = asyncio.Event()
        self._transport_ready_event = asyncio.Event()
        self._transport_terminal = False
        self._protocol_started = False
        self._protocol_start_sent = False
        self._protocol_error: FaceModeProtocolError | None = None
        self._sequence = 0
        self._pending_cancel_sequence: int | None = None
        self._session_cleanup_task: asyncio.Task[None] | None = None
        self._audio_sample_rate: int | None = None
        self._audio_channels: int | None = None
        self._session_log_marker: str | None = None
        self._utterance_active = False
        self._utterance_context_id: str | None = None
        self._utterance_generation = 0
        self._interrupted = False
        self._audio_drain_queue: asyncio.Queue[Any] | None = None
        self._audio_drain_task: asyncio.Task[Any] | None = None
        self._audio_send_due = 0.0
        self._started = False
        self._stopping = False
        self._accept_tracks = False

        self._receiver_task: asyncio.Task[Any] | None = None
        self._keepalive_task: asyncio.Task[Any] | None = None
        self._last_pong_at: float | None = None
        self._utterance_end_task: asyncio.Task[Any] | None = None
        self._track_tasks: dict[str, asyncio.Task[Any]] = {}
        self._track_streams: dict[str, Any] = {}
        self._track_kinds: dict[str, Any] = {}

    @property
    def session_id(self) -> str | None:
        """Return the active FaceMode session ID, if a session exists."""
        return self.session.session_id if self.session else None

    @property
    def is_started(self) -> bool:
        """Return whether the FaceMode session resources are active."""
        return self._started and not self._stopping

    @property
    def avatar_ready(self) -> bool:
        """Return whether FaceMode or the room transport reported avatar media."""
        return self._avatar_ready_event.is_set()

    async def wait_for_avatar(self, timeout: float | None = 30.0) -> None:
        """Wait until FaceMode reports ``audio_ready`` or a video frame arrives."""
        try:
            if timeout is None:
                await self._avatar_ready_event.wait()
            else:
                await asyncio.wait_for(
                    self._avatar_ready_event.wait(), timeout=timeout
                )
        except asyncio.TimeoutError as error:
            raise FaceModeNotReadyError(
                "Timed out waiting for FaceMode avatar media"
            ) from error

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        """Handle lifecycle, TTS, and interruption frames.

        The base implementation is deliberately called first, as required by the
        Pipecat custom ``FrameProcessor`` contract. Frames that this integration does
        not consume are always pushed in their original direction.
        """
        await super().process_frame(frame, direction)

        if isinstance(frame, StartFrame):
            await self._start_session(frame)
            try:
                await self.push_frame(frame, direction)
                self._accept_tracks = True
                self._subscribe_to_existing_tracks()
            except BaseException:
                await self._shutdown(send_end_session=False)
                raise
            return

        if isinstance(frame, EndFrame):
            logger.info("FaceMode teardown starting on EndFrame")
            await self._shutdown(send_end_session=True)
            logger.info("FaceMode teardown complete; forwarding EndFrame")
            await self.push_frame(frame, direction)
            return

        if isinstance(frame, CancelFrame):
            await self._shutdown(send_end_session=False)
            await self.push_frame(frame, direction)
            return

        stop_interruption_types = _frame_types(StopInterruptionFrame)
        if stop_interruption_types and isinstance(frame, stop_interruption_types):
            self._interrupted = False
            await self.push_frame(frame, direction)
            return

        start_interruption_types = _frame_types(StartInterruptionFrame, InterruptionFrame)
        if isinstance(frame, start_interruption_types):
            self._interrupted = True
            with contextlib.suppress(FaceModeError):
                await self._cancel_utterance()
            await self.push_frame(frame, direction)
            return

        if isinstance(frame, TTSAudioRawFrame):
            if self._started and not self._interrupted:
                await self._send_tts_frame(frame)
            if self.forward_tts_audio:
                await self.push_frame(frame, direction)
            return

        # A new synthesis turn proves the pipeline has moved past the
        # interruption, so stale-frame dropping must end here. Neither
        # StartInterruptionFrame nor StopInterruptionFrame exists in any
        # supported pipecat version, which makes these the only reliable
        # reset signals. Use class-name checks so this package remains
        # importable with versions that do not expose every frame type.
        if frame.__class__.__name__ in {"TTSStartedFrame", "BotStartedSpeakingFrame"}:
            self._interrupted = False
            await self.push_frame(frame, direction)
            return

        # Pipecat 1.7 emits TTSStoppedFrame after an utterance. Use a class-name
        # check so this package remains importable with versions that do not expose
        # that frame, while the required frames above stay explicit and typed.
        if frame.__class__.__name__ in {"TTSStoppedFrame", "BotStoppedSpeakingFrame"}:
            await self._end_utterance()
            await self.push_frame(frame, direction)
            return

        await self.push_frame(frame, direction)

    async def cleanup(self) -> None:
        """Release WebSocket, LiveKit, and receive-task resources."""
        await self._shutdown(send_end_session=True)
        await super().cleanup()

    async def stop(self) -> None:
        """Stop an active FaceMode session outside normal frame processing."""
        await self._shutdown(send_end_session=True)

    async def aclose(self) -> None:
        """Async-close alias for applications that manage the processor directly."""
        await self.stop()

    async def _start_session(self, frame: StartFrame) -> None:
        async with self._lifecycle_lock:
            if self._started:
                return

            self._stopping = False
            self._interrupted = False
            self._protocol_started = False
            self._protocol_start_sent = False
            self._protocol_error = None
            self._transport_terminal = False
            self._protocol_started_event = asyncio.Event()
            self._session_ended_event = asyncio.Event()
            self._avatar_ready_event = asyncio.Event()
            self._transport_ready_event = asyncio.Event()
            self._sequence = 0
            self._pending_cancel_sequence = None
            self._session_cleanup_task = None
            self._audio_send_due = 0.0
            self._audio_drain_queue = None
            self._audio_drain_task = None
            self._audio_sample_rate = _optional_int(
                getattr(frame, "audio_out_sample_rate", None)
            )
            self._audio_channels = None

            try:
                await self._connect_room()
                current_room_name = (
                    self.room_name
                    or self.room_config.name
                    or (self.room.name if self.room else "")
                )
                if isinstance(self.room_config, LiveKitRoom) and not current_room_name:
                    raise FaceModeConfigurationError(
                        "room_name is required when LiveKit does not provide a room name"
                    )
                self.session = await self._create_session(current_room_name)
                self.session = await self._wait_for_ingestion(self.session)
                self._session_log_marker = _sanitize_session_marker(self.session.session_id)
                if self._daily_client is not None:
                    self._daily_client.set_expected_identity(
                        self.avatar_participant_identity
                        or self.session.avatar_participant_identity
                        or "facemode-avatar"
                    )
                await self._open_protocol_socket()
                self._started = True
                logger.info("FaceMode Pipecat session started session=%s", self._session_log_marker)
            except BaseException:
                # The lifecycle lock is already held here, so run the teardown
                # body directly; re-entering _shutdown would deadlock on it.
                await self._shutdown_locked(send_end_session=False)
                raise

    async def _connect_room(self) -> None:
        """Connect to the configured room transport for avatar subscription."""
        if isinstance(self.room_config, DailyRoom):
            await self._connect_daily()
        else:
            await self._connect_livekit()

    async def _connect_livekit(self) -> None:
        room = rtc.Room()
        self.room = room
        room.on("track_subscribed", self._on_track_subscribed)
        room.on("track_unsubscribed", self._on_track_unsubscribed)
        try:
            # LiveKit defaults to auto-subscribe. Pass the option explicitly when
            # supported, and keep a two-argument fallback for older SDKs.
            room_options_type = getattr(rtc, "RoomOptions", None)
            if room_options_type is not None:
                try:
                    options = room_options_type(auto_subscribe=True)
                    await room.connect(
                        self.room_config.url,
                        self.livekit_subscriber_token,
                        options=options,
                    )
                except TypeError:
                    await room.connect(self.room_config.url, self.livekit_subscriber_token)
            else:
                await room.connect(self.room_config.url, self.livekit_subscriber_token)
        except Exception as error:
            raise FaceModeNotReadyError(
                f"Unable to connect to the LiveKit room: {_safe_error(error, self.livekit_subscriber_token)}"
            ) from error

    async def _connect_daily(self) -> None:
        client = DailyRoomClient(
            url=self.room_config.url,
            token=self.subscriber_token,
            expected_user_name=self.avatar_participant_identity
            or "facemode-avatar",
        )
        try:
            await client.join()
        except FaceModeError:
            raise
        except Exception as error:
            raise FaceModeNotReadyError(
                f"Unable to connect to the Daily room: {_safe_error(error, self.subscriber_token)}"
            ) from error
        self._daily_client = client

    def _subscribe_to_existing_tracks(self) -> None:
        if self._daily_client is not None:
            self._start_daily_consumers()
            return
        room = self.room
        if room is None:
            return
        for participant in room.remote_participants.values():
            for publication in participant.track_publications.values():
                track = getattr(publication, "track", None)
                if track is not None:
                    self._on_track_subscribed(track, publication, participant)

    async def _delete_session(self, session_id: str) -> None:
        try:
            timeout = aiohttp.ClientTimeout(total=2.5)
            headers = {"Authorization": f"Bearer {self.api_key}"}
            async with aiohttp.ClientSession(timeout=timeout) as client:
                async with client.delete(
                    f"{self.api_url}/sessions/{session_id}", headers=headers
                ) as response:
                    if response.status not in {200, 202, 404}:
                        logger.warning(
                            "FaceMode session cleanup was not accepted session=%s status=%s",
                            _sanitize_session_marker(session_id),
                            response.status,
                        )
        except Exception as error:
            logger.warning(
                "FaceMode session cleanup request failed session=%s error_type=%s",
                _sanitize_session_marker(session_id),
                error.__class__.__name__,
            )

    def _ensure_session_cleanup(self) -> asyncio.Task[None] | None:
        session = self.session
        if session is None or self._session_ended_event.is_set():
            return None
        if self._session_cleanup_task is None:
            self._session_cleanup_task = asyncio.create_task(
                self._delete_session(session.session_id),
                name="facemode-session-cleanup",
            )
        return self._session_cleanup_task

    async def _create_session(self, room_name: str) -> SessionDetails:
        request = SessionRequest(
            avatar_id=self.avatar_id,
            room=self.room_config,
            room_name=room_name,
            input_provider=self.input_provider,
        )
        payload = request.to_payload()
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }

        async def post(client: aiohttp.ClientSession) -> SessionDetails:
            # 429 means the account's concurrent-session slot is still draining
            # from a previous session; retry on a bounded budget instead of
            # failing the pipeline instantly.
            retry_delay = _SESSION_CREATE_INITIAL_RETRY_SECONDS
            retry_deadline = (
                asyncio.get_running_loop().time() + _SESSION_CREATE_RETRY_BUDGET_SECONDS
            )
            while True:
                try:
                    async with client.post(
                        f"{self.api_url}/sessions", json=payload, headers=headers
                    ) as response:
                        body = await response.text()
                        status = response.status
                except FaceModeAPIError:
                    raise
                except Exception as error:
                    raise FaceModeAPIError(
                        f"FaceMode session request failed: {_safe_error(error, self.api_key, self.room_config.token)}"
                    ) from error
                if status == 429:
                    remaining = retry_deadline - asyncio.get_running_loop().time()
                    if remaining <= 0:
                        break
                    delay = min(retry_delay, remaining)
                    retry_delay = min(
                        retry_delay * 1.5, _SESSION_CREATE_MAX_RETRY_SECONDS
                    )
                    logger.warning(
                        "FaceMode session creation hit HTTP 429; retrying in %.1fs",
                        delay,
                    )
                    await asyncio.sleep(delay)
                    continue
                if status >= 400:
                    raise FaceModeAPIError(
                        f"FaceMode session creation failed (HTTP {status})"
                    )
                break
            if status >= 400:
                raise FaceModeAPIError(
                    f"FaceMode session creation failed (HTTP {status})"
                )

            try:
                response_payload = json.loads(body)
            except json.JSONDecodeError as error:
                raise FaceModeAPIError("FaceMode session response was not JSON") from error
            if not isinstance(response_payload, Mapping):
                raise FaceModeAPIError("FaceMode session response was not an object")
            try:
                return SessionDetails.from_api(response_payload)
            except ValueError as error:
                raise FaceModeAPIError("FaceMode session response is incomplete") from error

        timeout = aiohttp.ClientTimeout(total=self.api_timeout)
        if self._http_session is not None:
            return await post(self._http_session)
        async with aiohttp.ClientSession(timeout=timeout) as client:
            return await post(client)

    async def _wait_for_ingestion(self, initial_session: SessionDetails) -> SessionDetails:
        """Poll the session resource until the canonical WebSocket is assigned."""
        session = initial_session
        deadline = asyncio.get_running_loop().time() + _INGESTION_READY_TIMEOUT_SECONDS
        delay = _INGESTION_INITIAL_RETRY_SECONDS
        headers = {"Authorization": f"Bearer {self.api_key}"}

        async def get_status(client: aiohttp.ClientSession) -> SessionDetails:
            try:
                async with client.get(
                    f"{self.api_url}/sessions/{session.session_id}", headers=headers
                ) as response:
                    body = await response.text()
                    if response.status >= 400:
                        raise FaceModeAPIError(
                            f"FaceMode ingestion status failed (HTTP {response.status})"
                        )
            except FaceModeAPIError:
                raise
            except Exception as error:
                raise FaceModeAPIError(
                    "FaceMode ingestion status request failed: "
                    f"{_safe_error(error, self.api_key)}"
                ) from error
            try:
                payload = json.loads(body)
            except json.JSONDecodeError as error:
                raise FaceModeAPIError("FaceMode ingestion status response was not JSON") from error
            if not isinstance(payload, Mapping):
                raise FaceModeAPIError("FaceMode ingestion status response was not an object")
            try:
                return SessionDetails.from_api(payload, fallback=session)
            except ValueError as error:
                raise FaceModeAPIError("FaceMode ingestion status response is incomplete") from error

        timeout = aiohttp.ClientTimeout(total=self.api_timeout)
        owned_session: aiohttp.ClientSession | None = None
        client = self._http_session
        if client is None:
            owned_session = aiohttp.ClientSession(timeout=timeout)
            client = owned_session
        try:
            while not session.ingestion.ready:
                if asyncio.get_running_loop().time() >= deadline:
                    raise FaceModeAPIError("Timed out waiting for FaceMode ingestion assignment")
                await asyncio.sleep(delay)
                delay = min(delay * 1.5, _INGESTION_MAX_RETRY_SECONDS)
                session = await get_status(client)
                if session.worker_status in {"FAILED", "ENDED"}:
                    raise FaceModeAPIError(
                        f"FaceMode ingestion worker entered {session.worker_status.lower()} state"
                    )
        finally:
            if owned_session is not None:
                await owned_session.close()

        if not session.ingestion.url or not session.ingestion.ws_token:
            raise FaceModeAPIError(
                "FaceMode ingestion assignment is missing WebSocket credentials"
            )
        return session

    async def _connect_websocket(self) -> None:
        if self.session is None:
            raise FaceModeProtocolError("FaceMode session has not been created")
        ingestion = self.session.ingestion
        if not ingestion.ready or not ingestion.url or not ingestion.ws_token:
            raise FaceModeProtocolError(
                "FaceMode ingestion assignment is not ready"
            )
        subprotocols = [f"facemode.{ingestion.ws_token}"]
        try:
            # pyproject.toml requires websockets>=14, where additional_headers is
            # the supported custom-handshake API. Do not retry without the headers:
            # they may contain the backend-issued strict worker affinity directive.
            self.websocket = await websockets.connect(
                ingestion.url,
                subprotocols=subprotocols,
                additional_headers=dict(ingestion.headers),
                max_size=2**20,
                ping_interval=None,
                compression=None,
                open_timeout=_WS_OPEN_TIMEOUT_SECONDS,
            )
        except Exception as error:
            raise FaceModeProtocolError(
                f"Unable to connect to FaceMode WebSocket: {_safe_error(error, ingestion.ws_token)}"
            ) from error
        self._transport_ready_event.set()

    async def _open_protocol_socket(self) -> None:
        """Open the canonical socket and run the start handshake on it."""
        await self._connect_websocket()
        if self._stopping:
            websocket = self.websocket
            self.websocket = None
            if websocket is not None:
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(
                        websocket.close(), timeout=_WS_CLOSE_TIMEOUT
                    )
            raise FaceModeProtocolError("FaceMode session is stopping")
        self._receiver_task = asyncio.create_task(
            self._receive_events(), name="facemode-ws-receiver"
        )
        self._keepalive_task = asyncio.create_task(
            self._keepalive_loop(), name="facemode-ws-keepalive"
        )
        await self._ensure_protocol_started(
            self._audio_sample_rate or 24_000, self._audio_channels or 1
        )
        if self._pending_cancel_sequence is not None:
            sequence = self._pending_cancel_sequence
            await self._send_control("cancel_utterance", sequence)
            self._pending_cancel_sequence = None

    def _reconnect_blocked(self) -> bool:
        """Return whether transport recovery is currently disallowed."""
        return (
            self._stopping
            or not self._started
            or self.session is None
            or self._transport_terminal
            or self._session_ended_event.is_set()
        )

    async def _await_transport(self) -> None:
        """Block a send while a dropped socket is being reconnected."""
        if self.websocket is not None:
            return
        if self._reconnect_blocked():
            if self._protocol_error is not None:
                raise self._protocol_error
            raise FaceModeProtocolError("FaceMode WebSocket is not connected")
        try:
            await asyncio.wait_for(
                self._transport_ready_event.wait(), timeout=self.protocol_timeout
            )
        except asyncio.TimeoutError as error:
            raise FaceModeProtocolError(
                "Timed out waiting for FaceMode WebSocket reconnect"
            ) from error
        if self.websocket is not None:
            return
        if self._protocol_error is not None:
            raise self._protocol_error
        raise FaceModeProtocolError("FaceMode WebSocket is not connected")

    async def _maybe_recover_transport(self, websocket: Any) -> bool:
        """Single-flight reconnect after the canonical socket dropped.

        Only runs when the session was fully started and the loss was not an
        intentional close, a server-terminal state, or an ``ended`` frame. At
        most ``_RECONNECT_MAX_ATTEMPTS`` reconnects are tried with backoff, and
        each attempt fetches a fresh one-time WebSocket token. Returns True when
        a new socket negotiated ``started`` and the session resumed.
        """
        if self.websocket is not None and self.websocket is not websocket:
            return True  # a concurrent flight already reconnected
        if self._reconnect_blocked():
            return False
        async with self._reconnect_lock:
            if self.websocket is not None and self.websocket is not websocket:
                return True
            if self._reconnect_blocked():
                return False
            delay = _RECONNECT_INITIAL_BACKOFF_SECONDS
            last_error: FaceModeError | None = None
            for attempt in range(1, _RECONNECT_MAX_ATTEMPTS + 1):
                try:
                    await self._reconnect_once()
                except asyncio.CancelledError:
                    # A cancelled flight must not leave a half-open socket or
                    # orphaned receiver/keepalive tasks behind.
                    with contextlib.suppress(Exception):
                        await self._drop_connection_attempt()
                    raise
                except Exception as error:
                    await self._drop_connection_attempt()
                    last_error = (
                        error
                        if isinstance(error, FaceModeError)
                        else FaceModeProtocolError(
                            "FaceMode reconnect attempt failed: "
                            f"{_safe_error(error)}"
                        )
                    )
                    logger.warning(
                        "FaceMode reconnect attempt %s/%s failed session=%s: %s",
                        attempt,
                        _RECONNECT_MAX_ATTEMPTS,
                        self._session_log_marker,
                        _safe_error(last_error),
                    )
                    if self._reconnect_blocked():
                        break
                    if attempt < _RECONNECT_MAX_ATTEMPTS:
                        await asyncio.sleep(delay)
                        delay = min(delay * 2.0, _RECONNECT_MAX_BACKOFF_SECONDS)
                    continue
                logger.info(
                    "FaceMode WebSocket reconnected session=%s",
                    self._session_log_marker,
                )
                return True
            if not self._started or self.session is None:
                return False  # the session was torn down while reconnecting
            self._transport_terminal = True
            detail = ""
            if last_error is not None:
                detail = ": " + _safe_error(
                    last_error,
                    self.session.ingestion.ws_token if self.session else None,
                )
            self._ensure_session_cleanup()
            self._set_protocol_error(
                FaceModeProtocolError(
                    "FaceMode WebSocket reconnect failed after "
                    f"{_RECONNECT_MAX_ATTEMPTS} attempts{detail}"
                )
            )
            self._transport_ready_event.set()
            return False

    async def _reconnect_once(self) -> None:
        """Run one reconnect attempt against a clean per-connection slate."""
        await self._drop_connection_attempt()
        session = self.session
        if session is None:
            raise FaceModeProtocolError("FaceMode session is not initialized")
        if self._stopping or self._transport_terminal:
            raise FaceModeProtocolError("FaceMode session stopped during reconnect")
        refreshed = await self._request_session_reconnect(session)
        if self._stopping or self._transport_terminal:
            raise FaceModeProtocolError("FaceMode session stopped during reconnect")
        if refreshed.session_id != session.session_id:
            raise FaceModeProtocolError(
                "FaceMode reconnect returned a different session"
            )
        if refreshed.worker_status in {"FAILED", "ENDED"}:
            raise FaceModeAPIError(
                "FaceMode worker entered "
                f"{refreshed.worker_status.lower()} state during reconnect"
            )
        ingestion = refreshed.ingestion
        if not ingestion.ready or not ingestion.url or not ingestion.ws_token:
            raise FaceModeAPIError(
                "FaceMode reconnect response is missing WebSocket credentials"
            )
        self.session = refreshed
        self._session_ended_event.clear()
        self._utterance_context_id = None
        self._cancel_utterance_timer()
        await self._open_protocol_socket()
        if self._stopping or self._transport_terminal:
            raise FaceModeProtocolError("FaceMode session stopped during reconnect")
        if self._utterance_active:
            # The fresh socket has no utterance state. Re-declare the open
            # utterance so following audio stays inside it without replaying.
            await self._send_control("start_utterance")
            self._arm_utterance_end_timer()

    async def _drop_connection_attempt(self) -> None:
        """Cancel per-connection tasks and close the current socket."""
        current = asyncio.current_task()
        keepalive = self._keepalive_task
        self._keepalive_task = None
        receiver = self._receiver_task
        if receiver is not current:
            self._receiver_task = None
        for task in (keepalive, receiver):
            if task is not None and task is not current and not task.done():
                task.cancel()
        for task in (keepalive, receiver):
            if task is not None and task is not current:
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
        websocket = self.websocket
        self.websocket = None
        self._transport_ready_event.clear()
        if websocket is not None:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(websocket.close(), timeout=_WS_CLOSE_TIMEOUT)
        self._protocol_started = False
        self._protocol_start_sent = False
        self._protocol_error = None
        self._last_pong_at = None
        self._protocol_started_event.clear()

    async def _request_session_reconnect(self, session: SessionDetails) -> SessionDetails:
        """Ask the API for a fresh one-time WebSocket credential.

        The reconnect body carries only the original room object plus the
        persisted ``inputProvider`` when one was configured; the backend rejects
        any other field and any attempt to change the provider.
        """
        payload: dict[str, Any] = {"room": self.room_config.to_payload()}
        if self.input_provider:
            payload["inputProvider"] = self.input_provider
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }

        async def post(client: aiohttp.ClientSession) -> SessionDetails:
            try:
                async with client.post(
                    f"{self.api_url}/sessions/{session.session_id}/reconnect",
                    json=payload,
                    headers=headers,
                ) as response:
                    body = await response.text()
                    if response.status >= 400:
                        raise FaceModeAPIError(
                            "FaceMode session reconnect failed "
                            f"(HTTP {response.status})"
                        )
            except FaceModeAPIError:
                raise
            except Exception as error:
                raise FaceModeAPIError(
                    "FaceMode session reconnect request failed: "
                    f"{_safe_error(error, self.api_key, self.room_config.token)}"
                ) from error

            try:
                response_payload = json.loads(body)
            except json.JSONDecodeError as error:
                raise FaceModeAPIError(
                    "FaceMode reconnect response was not JSON"
                ) from error
            if not isinstance(response_payload, Mapping):
                raise FaceModeAPIError(
                    "FaceMode reconnect response was not an object"
                )
            try:
                return SessionDetails.from_api(response_payload, fallback=session)
            except ValueError as error:
                raise FaceModeAPIError(
                    "FaceMode reconnect response is incomplete"
                ) from error

        timeout = aiohttp.ClientTimeout(total=self.api_timeout)
        if self._http_session is not None:
            return await post(self._http_session)
        async with aiohttp.ClientSession(timeout=timeout) as client:
            return await post(client)

    async def _send_tts_frame(self, frame: TTSAudioRawFrame) -> None:
        sample_rate = _optional_int(getattr(frame, "sample_rate", None))
        channels = _optional_int(getattr(frame, "num_channels", None))
        if sample_rate is None or channels is None:
            raise FaceModeProtocolError("TTS audio is missing sample rate or channel count")
        await self._ensure_protocol_started(sample_rate, channels)

        context_id = getattr(frame, "context_id", None)
        context_id = str(context_id) if context_id is not None else None
        if self._utterance_active and context_id and self._utterance_context_id:
            if context_id != self._utterance_context_id:
                await self._end_utterance()
        if not self._utterance_active:
            await self._send_control("start_utterance")
            self._utterance_active = True
            self._utterance_context_id = context_id

        audio = bytes(getattr(frame, "audio", b""))
        if not audio:
            return
        if len(audio) % (2 * channels):
            raise FaceModeProtocolError("TTS PCM payload is not channel aligned")
        self._ensure_audio_drain()
        drain_queue = self._audio_drain_queue
        if drain_queue is None:
            raise FaceModeProtocolError("FaceMode audio drain is not running")
        drain_queue.put_nowait(audio)

    async def _ensure_protocol_started(self, sample_rate: int, channels: int) -> None:
        if self._protocol_error is not None:
            raise self._protocol_error
        if isinstance(sample_rate, bool) or not isinstance(sample_rate, int):
            raise FaceModeProtocolError("TTS sample rate for FaceMode must be an integer")
        if not _MIN_INPUT_SAMPLE_RATE <= sample_rate <= _MAX_INPUT_SAMPLE_RATE:
            raise FaceModeProtocolError(
                f"TTS sample rate for FaceMode must be between {_MIN_INPUT_SAMPLE_RATE} "
                f"and {_MAX_INPUT_SAMPLE_RATE}: {sample_rate}"
            )
        if sample_rate not in _PREFERRED_SAMPLE_RATES:
            logger.info("Using uncommon Pipecat TTS sample rate: %s", sample_rate)
        if channels not in _SUPPORTED_CHANNELS:
            raise FaceModeProtocolError(
                f"Unsupported TTS channel count for FaceMode: {channels}"
            )
        if self.websocket is None:
            await self._await_transport()
        if self.websocket is None or self.session is None:
            raise FaceModeProtocolError("FaceMode WebSocket is not connected")

        if self._protocol_started or self._protocol_start_sent:
            if self._audio_sample_rate != sample_rate or self._audio_channels != channels:
                raise FaceModeProtocolError(
                    "TTS audio format changed during the FaceMode session"
                )
            if self._protocol_started:
                return

        async with self._send_lock:
            if self._protocol_started:
                return
            if self._protocol_start_sent:
                start_already_sent = True
            else:
                start_already_sent = False
                self._protocol_start_sent = True
            self._audio_sample_rate = sample_rate
            self._audio_channels = channels
            if not start_already_sent:
                await self._send_json(
                    {
                        "type": "start",
                        "session_id": self.session.session_id,
                        "audio_encoding": "pcm_s16le",
                        "sample_rate": sample_rate,
                        "channels": channels,
                        "avatar_id": self.avatar_id,
                        "metadata": {"source": "pipecat-facemode"},
                    },
                    assume_lock=True,
                )

        try:
            await asyncio.wait_for(
                self._protocol_started_event.wait(), timeout=self.protocol_timeout
            )
        except asyncio.TimeoutError as error:
            raise FaceModeProtocolError(
                "FaceMode did not acknowledge protocol negotiation"
            ) from error
        if self._protocol_error is not None:
            raise self._protocol_error
        if not self._protocol_started:
            raise FaceModeProtocolError("FaceMode protocol negotiation did not start")

    async def _send_control(self, message_type: str, sequence: int | None = None) -> None:
        if message_type == "ping":
            await self._send_json({"type": "ping", "ts": int(time.time() * 1000)})
            return
        wire_sequence = self._next_sequence() if sequence is None else sequence
        await self._send_json({"type": message_type, "seq": wire_sequence})
        if message_type == "start_utterance":
            self._pending_cancel_sequence = None

    async def _send_binary(self, audio: bytes) -> None:
        if self._protocol_error is not None:
            raise self._protocol_error
        await self._await_transport()
        # Audio may only flow after the start handshake, so a frame that arrives
        # while a reconnect renegotiates waits for the fresh ``started`` first.
        await self._ensure_protocol_started(
            self._audio_sample_rate or 24_000, self._audio_channels or 1
        )
        async with self._send_lock:
            websocket = self.websocket
            if websocket is None:
                raise FaceModeProtocolError("FaceMode WebSocket is not connected")
            max_bytes = _max_binary_chunk_bytes(
                self._audio_sample_rate or 24_000, self._audio_channels or 1
            )
            try:
                for offset in range(0, len(audio), max_bytes):
                    await websocket.send(audio[offset : offset + max_bytes])
            except Exception as error:
                raise FaceModeProtocolError(
                    f"Unable to send audio to FaceMode: {_safe_error(error, self.session.ingestion.ws_token if self.session else None)}"
                ) from error

    def _ensure_audio_drain(self) -> None:
        """Start the paced audio drain task; called lazily before enqueueing TTS."""
        if self._audio_drain_task is not None and not self._audio_drain_task.done():
            return
        self._audio_drain_queue = asyncio.Queue()
        self._audio_drain_task = asyncio.create_task(
            self._audio_drain_loop(), name="facemode-audio-drain"
        )

    async def _audio_drain_loop(self) -> None:
        """Send queued TTS payloads sliced to the protocol chunk bound.

        Burst-shaped TTS providers can hand a whole utterance to the service in
        one TTSAudioRawFrame. The FaceMode worker rejects single audio messages
        longer than ~500ms and bounds queued inbound audio, so chunks are paced
        near realtime here instead of bursting the wire. The frame task only
        enqueues, which keeps interruption handling responsive mid-burst.
        """
        loop = asyncio.get_running_loop()
        try:
            while True:
                audio = await self._audio_drain_queue.get()
                if audio is _AUDIO_DRAIN_STOP:
                    return
                try:
                    sample_rate = self._audio_sample_rate or 24_000
                    channels = self._audio_channels or 1
                    bytes_per_second = sample_rate * 2 * channels
                    max_bytes = _max_binary_chunk_bytes(sample_rate, channels)
                    offset = 0
                    while offset < len(audio):
                        if self._interrupted or self._stopping:
                            break
                        chunk = audio[offset : offset + max_bytes]
                        offset += len(chunk)
                        now = loop.time()
                        due = self._audio_send_due
                        if due < now:
                            due = now
                        elif due - now > 0:
                            await asyncio.sleep(due - now)
                            if self._interrupted or self._stopping:
                                break
                        await self._send_binary(chunk)
                        self._audio_send_due = due + len(chunk) / bytes_per_second
                finally:
                    self._audio_drain_queue.task_done()
                if not (self._interrupted or self._stopping):
                    self._arm_utterance_end_timer()
        finally:
            self._purge_audio_drain()

    def _purge_audio_drain(self) -> None:
        """Drop queued TTS audio on interruption/cancel/shutdown."""
        self._audio_send_due = 0.0
        queue = self._audio_drain_queue
        if queue is None:
            return
        while True:
            try:
                queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            queue.task_done()

    async def _flush_audio_drain(self, timeout: float | None = None) -> None:
        """Wait for queued audio to reach the wire before a boundary marker."""
        queue = self._audio_drain_queue
        task = self._audio_drain_task
        if queue is None or task is None or task.done():
            return
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(
                queue.join(),
                timeout=timeout or _AUDIO_DRAIN_FLUSH_TIMEOUT_SECONDS,
            )

    async def _send_json(self, message: dict[str, Any], *, assume_lock: bool = False) -> None:
        if assume_lock:
            await self._send_json_locked(message)
            return
        await self._await_transport()
        async with self._send_lock:
            await self._send_json_locked(message)

    async def _send_json_locked(self, message: dict[str, Any]) -> None:
        websocket = self.websocket
        if websocket is None:
            raise FaceModeProtocolError("FaceMode WebSocket is not connected")
        try:
            await websocket.send(json.dumps(message, separators=(",", ":")))
        except Exception as error:
            protocol_error = FaceModeProtocolError(
                f"Unable to send FaceMode protocol message: {_safe_error(error)}"
            )
            self._set_protocol_error(protocol_error)
            raise protocol_error from error

    async def _receive_events(self) -> None:
        websocket = self.websocket
        if websocket is None:
            return
        try:
            async for raw in websocket:
                if isinstance(raw, (bytes, bytearray, memoryview)):
                    continue
                try:
                    message = json.loads(raw)
                except (TypeError, json.JSONDecodeError) as error:
                    raise FaceModeProtocolError(
                        "FaceMode WebSocket message was not JSON"
                    ) from error
                if not isinstance(message, Mapping):
                    raise FaceModeProtocolError(
                        "FaceMode WebSocket message was not an object"
                    )
                message_type = str(message.get("type", ""))
                if message_type == "started":
                    if self.session is None:
                        raise FaceModeProtocolError("FaceMode session is not initialized")
                    if str(message.get("session_id", "")) != self.session.session_id:
                        raise FaceModeProtocolError(
                            "FaceMode started response session ID did not match"
                        )
                    if (
                        message.get("server_sample_rate") != 48_000
                        or message.get("server_channels") != 1
                    ):
                        raise FaceModeProtocolError(
                            "FaceMode server reported an unsupported canonical audio format"
                        )
                    self._protocol_started = True
                    self._last_pong_at = time.monotonic()
                    self._protocol_started_event.set()
                    logger.info("FaceMode protocol started session=%s", self._session_log_marker)
                elif message_type == "audio_ready":
                    self._avatar_ready_event.set()
                elif message_type == "utterance_ended":
                    logger.debug(
                        "FaceMode utterance ended seq=%s cycles=%s",
                        message.get("seq"),
                        message.get("cycles"),
                    )
                elif message_type == "pong":
                    self._last_pong_at = time.monotonic()
                    logger.debug("FaceMode keepalive acknowledged")
                elif message_type == "session_ending":
                    self._transport_terminal = True
                    raise FaceModeProtocolError(
                        f"FaceMode session is ending: {_safe_text(message.get('reason'), 'unknown')}"
                    )
                elif message_type == "ended":
                    self._transport_terminal = True
                    self._session_ended_event.set()
                    break
                elif message_type == "error":
                    code = _safe_text(message.get("code"), "INTERNAL_ERROR")
                    detail = _safe_text(message.get("message"), "FaceMode protocol error")
                    protocol_error = FaceModeProtocolError(f"{code}: {detail}")
                    self._set_protocol_error(protocol_error)
                    logger.error("FaceMode protocol error code=%s", code)
                    if bool(message.get("fatal", False)):
                        self._transport_terminal = True
                        self._ensure_session_cleanup()
                    if bool(message.get("fatal", False)) or not self._protocol_started:
                        break
                else:
                    logger.debug("FaceMode WebSocket unhandled message type: %s", message_type)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            if not self._stopping:
                # Transport faults are recoverable after a successful start;
                # protocol violations are authoritative and are not retried.
                if not isinstance(error, FaceModeProtocolError) and (
                    await self._maybe_recover_transport(websocket)
                ):
                    return
                protocol_error = (
                    error
                    if isinstance(error, FaceModeProtocolError)
                    else FaceModeProtocolError(
                        "FaceMode WebSocket receiver stopped: "
                        f"{_safe_error(error)}{_websocket_close_details(error)}"
                    )
                )
                self._set_protocol_error(protocol_error)
                logger.warning("FaceMode WebSocket receiver stopped", exc_info=protocol_error)
        else:
            if not self._stopping:
                if await self._maybe_recover_transport(websocket):
                    return
                if self._protocol_error is None:
                    self._set_protocol_error(
                        FaceModeProtocolError(
                            "FaceMode WebSocket closed unexpectedly"
                            f"{_websocket_close_details(websocket)}"
                        )
                    )

    def _pong_timed_out(self) -> bool:
        last_pong_at = self._last_pong_at
        return (
            last_pong_at is not None
            and time.monotonic() - last_pong_at > _APPLICATION_PONG_TIMEOUT_SECONDS
        )

    @staticmethod
    def _abort_websocket_transport(websocket: Any) -> None:
        transport = getattr(websocket, "transport", None)
        abort = getattr(transport, "abort", None)
        if callable(abort):
            abort()

    async def _keepalive_loop(self) -> None:
        try:
            await self._protocol_started_event.wait()
            if not self._protocol_started or self._protocol_error is not None:
                return
            while not self._stopping:
                await asyncio.sleep(_APPLICATION_KEEPALIVE_SECONDS)
                websocket = self.websocket
                if websocket is None or self._stopping:
                    return
                if self._pong_timed_out():
                    logger.warning(
                        "FaceMode keepalive timed out after %.1f seconds without pong; aborting WebSocket",
                        _APPLICATION_PONG_TIMEOUT_SECONDS,
                    )
                    self._abort_websocket_transport(websocket)
                    continue
                try:
                    await asyncio.wait_for(
                        self._send_control("ping"), timeout=_APPLICATION_KEEPALIVE_SECONDS
                    )
                except asyncio.TimeoutError:
                    logger.warning("FaceMode keepalive write stalled; aborting WebSocket")
                    self._abort_websocket_transport(websocket)
                    continue
                except FaceModeError as error:
                    if not self._stopping:
                        self._set_protocol_error(error)
                        logger.warning("FaceMode keepalive stopped: %s", _safe_error(error))
                    return
        except asyncio.CancelledError:
            raise

    async def _end_utterance(self) -> None:
        self._cancel_utterance_timer()
        if not self._utterance_active:
            return
        self._utterance_active = False
        self._utterance_context_id = None
        if self._protocol_started and self.websocket is not None and not self._stopping:
            # Flush queued audio first so the end marker cannot overtake the
            # tail of a paced burst and split it into an implicit utterance.
            await self._flush_audio_drain()
            if self._interrupted or self._stopping:
                return
            await self._send_control("end_utterance")

    async def _cancel_utterance(self) -> None:
        self._cancel_utterance_timer()
        self._utterance_active = False
        self._utterance_context_id = None
        self._purge_audio_drain()
        # The server-side cancel wipes all queued speech unconditionally, so it
        # is sent even when the client-side utterance already ended: playback of
        # the server-side drain may still be in flight, and a redundant cancel
        # on an idle server queue is harmless.
        sequence = self._next_sequence()
        self._pending_cancel_sequence = sequence
        if self._protocol_started and self.websocket is not None:
            await self._send_control("cancel_utterance", sequence)

    def _arm_utterance_end_timer(self) -> None:
        self._cancel_utterance_timer()
        self._utterance_generation += 1
        generation = self._utterance_generation
        self._utterance_end_task = asyncio.create_task(
            self._end_utterance_after_idle(generation), name="facemode-utterance-end"
        )

    async def _end_utterance_after_idle(self, generation: int) -> None:
        try:
            await asyncio.sleep(self.utterance_idle_timeout)
            if generation == self._utterance_generation and not self._stopping:
                self._utterance_end_task = None
                await self._end_utterance()
        except asyncio.CancelledError:
            raise
        except FaceModeError as error:
            if not self._stopping:
                logger.warning("Unable to end FaceMode utterance: %s", _safe_error(error))

    def _cancel_utterance_timer(self) -> None:
        task = self._utterance_end_task
        self._utterance_end_task = None
        if (
            task is not None
            and task is not asyncio.current_task()
            and not task.done()
        ):
            task.cancel()

    def _on_track_subscribed(
        self,
        track: Any,
        publication: Any,
        participant: Any,
    ) -> None:
        if (
            self._stopping
            or not self._accept_tracks
            or not self._is_avatar_participant(participant)
        ):
            return
        kind = getattr(track, "kind", None)
        if not _is_audio_track_kind(kind) and not _is_video_track_kind(kind):
            return
        key = str(
            getattr(publication, "sid", None)
            or getattr(track, "sid", None)
            or id(track)
        )
        self._cancel_track_task(key)
        self._track_kinds[key] = kind
        if _is_video_track_kind(kind):
            task = asyncio.create_task(
                self._consume_video_track(key, track), name="facemode-livekit-video"
            )
        else:
            task = asyncio.create_task(
                self._consume_audio_track(key, track), name="facemode-livekit-audio"
            )
        self._track_tasks[key] = task

    def _on_track_unsubscribed(self, track: Any, publication: Any, participant: Any) -> None:
        del track, participant
        key = str(getattr(publication, "sid", None) or "")
        if key:
            self._cancel_track_task(key)

    def _is_avatar_participant(self, participant: Any) -> bool:
        identity = str(getattr(participant, "identity", ""))
        local_identity = ""
        if self.room is not None:
            local_participant = getattr(self.room, "local_participant", None)
            local_identity = str(getattr(local_participant, "identity", ""))
        if identity and identity == local_identity:
            return False
        expected = self.avatar_participant_identity or (
            self.session.avatar_participant_identity if self.session else None
        ) or "facemode-avatar"
        return identity == expected

    async def _consume_audio_track(self, key: str, track: Any) -> None:
        stream = None
        try:
            try:
                stream = rtc.AudioStream(track, capacity=8)
            except TypeError:
                stream = rtc.AudioStream(track)
            self._track_streams[key] = stream
            async for event in stream:
                if self._stopping:
                    break
                audio_frame = getattr(event, "frame", event)
                audio = bytes(getattr(audio_frame, "data", b""))
                if not audio:
                    continue
                output = OutputAudioRawFrame(
                    audio=audio,
                    sample_rate=_optional_int(getattr(audio_frame, "sample_rate", None)) or 48_000,
                    num_channels=_optional_int(getattr(audio_frame, "num_channels", None)) or 1,
                )
                await self.push_frame(output, FrameDirection.DOWNSTREAM)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            if not self._stopping:
                logger.warning(
                    "FaceMode LiveKit audio receiver stopped: %s", _safe_error(error)
                )
        finally:
            await _close_async_resource(stream)
            if self._track_streams.get(key) is stream:
                self._track_streams.pop(key, None)

    async def _consume_video_track(self, key: str, track: Any) -> None:
        stream = None
        try:
            stream = _make_video_stream(track)
            self._track_streams[key] = stream
            async for event in stream:
                if self._stopping:
                    break
                video_frame = getattr(event, "frame", event)
                output = _video_frame_to_pipecat(video_frame)
                if output is not None:
                    self._avatar_ready_event.set()
                    await self.push_frame(output, FrameDirection.DOWNSTREAM)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            if not self._stopping:
                logger.warning(
                    "FaceMode LiveKit video receiver stopped: %s", _safe_error(error)
                )
        finally:
            await _close_async_resource(stream)
            if self._track_streams.get(key) is stream:
                self._track_streams.pop(key, None)

    def _start_daily_consumers(self) -> None:
        """Start the tasks that drain the Daily client's frame queues."""
        for key in ("daily-video", "daily-audio"):
            self._cancel_track_task(key)
            self._track_kinds[key] = key
        self._track_tasks["daily-video"] = asyncio.create_task(
            self._consume_daily_video(), name="facemode-daily-video"
        )
        self._track_tasks["daily-audio"] = asyncio.create_task(
            self._consume_daily_audio(), name="facemode-daily-audio"
        )

    async def _consume_daily_video(self) -> None:
        client = self._daily_client
        if client is None:
            return
        try:
            while not self._stopping:
                frame = await client.next_video_frame()
                if frame is None:
                    break
                output = _video_frame_to_pipecat(frame)
                if output is not None:
                    self._avatar_ready_event.set()
                    await self.push_frame(output, FrameDirection.DOWNSTREAM)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            if not self._stopping:
                logger.warning(
                    "FaceMode Daily video receiver stopped: %s",
                    _safe_error(error),
                )

    async def _consume_daily_audio(self) -> None:
        client = self._daily_client
        if client is None:
            return
        try:
            while not self._stopping:
                chunk = await client.next_audio_chunk()
                if chunk is None:
                    break
                output = OutputAudioRawFrame(
                    audio=chunk.audio,
                    sample_rate=chunk.sample_rate or 48_000,
                    num_channels=chunk.num_channels or 1,
                )
                await self.push_frame(output, FrameDirection.DOWNSTREAM)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            if not self._stopping:
                logger.warning(
                    "FaceMode Daily audio receiver stopped: %s",
                    _safe_error(error),
                )

    def _cancel_track_task(self, key: str) -> None:
        task = self._track_tasks.pop(key, None)
        self._track_kinds.pop(key, None)
        if task is not None and not task.done():
            task.cancel()

    async def _shutdown(self, *, send_end_session: bool) -> None:
        # Trip the bail flags before taking the lock so a startup or reconnect
        # sequence holding it exits at its next check, and bound the acquire
        # itself for the same reason.
        self._stopping = True
        self._transport_terminal = True
        self._transport_ready_event.set()
        try:
            await asyncio.wait_for(
                self._lifecycle_lock.acquire(),
                timeout=_SHUTDOWN_LOCK_TIMEOUT_SECONDS,
            )
        except asyncio.TimeoutError:
            logger.warning(
                "FaceMode shutdown: lifecycle lock held over %.1fs; "
                "tearing down without it",
                _SHUTDOWN_LOCK_TIMEOUT_SECONDS,
            )
            await self._shutdown_locked(send_end_session=send_end_session)
            return
        try:
            await self._shutdown_locked(send_end_session=send_end_session)
        finally:
            self._lifecycle_lock.release()

    async def _shutdown_locked(self, *, send_end_session: bool) -> None:
        """Tear down session resources; caller must hold ``_lifecycle_lock``."""
        if (
            self._stopping
            and not self._started
            and self.websocket is None
            and self.room is None
            and self._daily_client is None
        ):
            return
        self._stopping = True
        self._transport_terminal = True
        self._transport_ready_event.set()
        self._accept_tracks = False
        self._cancel_utterance_timer()
        self._purge_audio_drain()
        logger.info("FaceMode shutdown: signaling end session")

        session = self.session
        websocket = self.websocket
        if send_end_session and websocket is not None and self._protocol_started:
            # wait_for raises builtin TimeoutError when the server never sends
            # "ended"; it must not escape or the teardown below is skipped. The
            # outer bound also covers a wedged send or a send-lock holder that
            # never releases.
            async def _signal_end() -> None:
                if self._utterance_active:
                    await self._send_control("end_utterance")
                await self._send_control("end_session")
                await asyncio.wait_for(
                    self._session_ended_event.wait(),
                    timeout=_END_ACK_TIMEOUT_SECONDS,
                )

            with contextlib.suppress(
                FaceModeError, asyncio.TimeoutError, asyncio.CancelledError
            ):
                await asyncio.wait_for(
                    _signal_end(), timeout=_END_SIGNAL_TIMEOUT_SECONDS
                )
        self._utterance_active = False
        self._utterance_context_id = None
        if session is not None and not self._session_ended_event.is_set():
            # end_session is valid only after canonical start. Pre-start,
            # half-negotiated, cancelled, and broken-transport sessions still
            # need HTTP lifecycle cleanup so worker shutdown and billing do not
            # depend on a dead websocket.
            cleanup_task = self._ensure_session_cleanup()
            if cleanup_task is not None:
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(
                        asyncio.shield(cleanup_task), timeout=_SESSION_CLEANUP_WAIT_SECONDS
                    )

        logger.info("FaceMode shutdown: cancelling background tasks")

        current = asyncio.current_task()
        tasks = [
            self._keepalive_task,
            self._receiver_task,
            self._audio_drain_task,
            *self._track_tasks.values(),
        ]
        self._keepalive_task = None
        self._receiver_task = None
        self._audio_drain_task = None
        self._track_tasks.clear()
        self._track_kinds.clear()
        pending = [
            task for task in tasks if task is not None and task is not current
        ]
        for task in pending:
            if not task.done():
                task.cancel()
        abandoned: set[asyncio.Task[Any]] = set()
        if pending:
            # A task blocked in a LiveKit FFI read or a wedged stream close can
            # ignore cancellation; bound the join so it cannot hold EndFrame.
            try:
                done, abandoned = await asyncio.wait(
                    pending, timeout=_TASK_JOIN_TIMEOUT_SECONDS
                )
            except asyncio.CancelledError:
                done, abandoned = set(), set(pending)
            for finished in done:
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    finished.exception()
            if abandoned:
                logger.warning(
                    "FaceMode shutdown abandoned %s unfinished task(s) after %.1fs",
                    len(abandoned),
                    _TASK_JOIN_TIMEOUT_SECONDS,
                )

        logger.info("FaceMode shutdown: closing track streams")
        for stream in list(self._track_streams.values()):
            await _close_async_resource(stream)
        self._track_streams.clear()

        self.websocket = None
        if websocket is not None:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await asyncio.wait_for(websocket.close(), timeout=_WS_CLOSE_TIMEOUT)

        room = self.room
        self.room = None
        daily_client = self._daily_client
        self._daily_client = None
        logger.info("FaceMode shutdown: disconnecting room")
        await _disconnect_room(room)
        if daily_client is not None:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await asyncio.wait_for(
                    daily_client.leave(), timeout=_ROOM_DISCONNECT_TIMEOUT_SECONDS
                )

        if abandoned:
            # Room disconnect and stream closes usually unblock tasks that were
            # stuck in LiveKit reads; give them one last short window so the
            # event loop can shut down without stragglers.
            try:
                drained, still_pending = await asyncio.wait(
                    list(abandoned), timeout=_TASK_JOIN_TIMEOUT_SECONDS
                )
            except asyncio.CancelledError:
                drained, still_pending = set(), abandoned
            for finished in drained:
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    finished.exception()
            if still_pending:
                logger.warning(
                    "FaceMode shutdown leaving %s task(s) pending after teardown",
                    len(still_pending),
                )

        self.session = None
        self._session_log_marker = None
        self._session_cleanup_task = None
        self._protocol_started = False
        self._protocol_start_sent = False
        self._protocol_error = None
        self._protocol_started_event.set()
        self._avatar_ready_event.clear()
        self._started = False
        self._stopping = False

    def _set_protocol_error(self, error: FaceModeProtocolError) -> None:
        self._protocol_error = error
        self._protocol_started_event.set()

    def _next_sequence(self) -> int:
        sequence = self._sequence
        self._sequence += 1
        return sequence


# Short aliases are useful for applications that do not use the video-specific name.
FaceModeService = FaceModeVideoService
FaceModeProcessor = FaceModeVideoService


def _is_audio_track_kind(kind: Any) -> bool:
    track_kind = getattr(rtc, "TrackKind", None)
    return kind == getattr(track_kind, "KIND_AUDIO", object()) or str(kind).lower() in {
        "audio",
        "kind_audio",
    }


def _is_video_track_kind(kind: Any) -> bool:
    track_kind = getattr(rtc, "TrackKind", None)
    return kind == getattr(track_kind, "KIND_VIDEO", object()) or str(kind).lower() in {
        "video",
        "kind_video",
    }


def _make_video_stream(track: Any) -> Any:
    video_buffer_type = getattr(rtc, "VideoBufferType", None)
    rgb24 = getattr(video_buffer_type, "RGB24", None) if video_buffer_type else None
    try:
        if rgb24 is not None:
            return rtc.VideoStream(track, format=rgb24, capacity=1)
        return rtc.VideoStream(track, capacity=1)
    except TypeError:
        return rtc.VideoStream(track)


def _video_frame_to_pipecat(video_frame: Any) -> Frame | None:
    width = _optional_int(getattr(video_frame, "width", None)) or 0
    height = _optional_int(getattr(video_frame, "height", None)) or 0
    if width <= 0 or height <= 0:
        return None

    data = getattr(video_frame, "data", b"")
    try:
        pixels = np.frombuffer(data, dtype=np.uint8)
    except (TypeError, ValueError):
        pixels = np.asarray(data, dtype=np.uint8)
    expected_pixels = width * height
    if pixels.size >= expected_pixels * 4:
        channels = 4
        pixel_format = "RGBA"
    elif pixels.size >= expected_pixels * 3:
        channels = 3
        pixel_format = "RGB"
    else:
        return None
    image = pixels[: expected_pixels * channels].reshape((height, width, channels)).tobytes()
    return _make_output_video_frame(image, (width, height), pixel_format)


def _make_output_video_frame(
    image: bytes,
    size: tuple[int, int],
    pixel_format: str,
) -> Frame:
    constructors = []
    if OutputVideoRawFrame is not None:
        constructors.append(OutputVideoRawFrame)
    if OutputImageRawFrame is not None:
        constructors.append(OutputImageRawFrame)
    constructors.append(ImageRawFrame)

    for constructor in constructors:
        try:
            return constructor(image=image, size=size, format=pixel_format)
        except TypeError:
            with contextlib.suppress(TypeError):
                return constructor(image, size, pixel_format)
    raise FaceModeNotReadyError("Installed Pipecat version cannot construct a video output frame")


async def _disconnect_room(room: Any) -> None:
    if room is None:
        return
    disconnect = getattr(room, "disconnect", None)
    if disconnect is None:
        return
    try:
        result = disconnect()
    except Exception:
        return
    if hasattr(result, "__await__"):
        # Bound the wait: rtc.Room.disconnect() is an FFI call that can stall
        # teardown if it never resolves.
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await asyncio.wait_for(
                result, timeout=_ROOM_DISCONNECT_TIMEOUT_SECONDS
            )


async def _close_async_resource(resource: Any) -> None:
    if resource is None:
        return
    close = getattr(resource, "aclose", None)
    if close is None:
        close = getattr(resource, "close", None)
    if close is None:
        return
    try:
        result = close()
    except Exception:
        return
    if hasattr(result, "__await__"):
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await asyncio.wait_for(
                result, timeout=_STREAM_CLOSE_TIMEOUT_SECONDS
            )


def _frame_types(*candidates: Any) -> tuple[type, ...]:
    return tuple(candidate for candidate in candidates if isinstance(candidate, type))


def _max_binary_chunk_bytes(sample_rate: int, channels: int) -> int:
    """Bytes per protocol-bound audio message for the negotiated format."""
    return max(1, int(sample_rate * 2 * channels * _MAX_BINARY_CHUNK_SECONDS))


def _optional_int(value: Any) -> int | None:
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def _safe_text(value: Any, fallback: str) -> str:
    text = str(value) if value is not None else ""
    return text[:300] or fallback


def _sanitize_session_marker(session_id: str) -> str:
    return "".join(
        char if char.isascii() and (char.isalnum() or char in "_-") else "_"
        for char in session_id
    )[:96]


def _websocket_close_details(value: Any) -> str:
    received = getattr(value, "rcvd", None)
    code = getattr(value, "close_code", None) or getattr(value, "code", None)
    reason = getattr(value, "close_reason", None) or getattr(value, "reason", None)
    if received is not None:
        code = code or getattr(received, "code", None)
        reason = reason or getattr(received, "reason", None)
    reason_text = str(reason or "").strip()[:160]
    suffix = f", reason={reason_text}" if reason_text else ""
    return f" (code={code if code is not None else 'unknown'}{suffix})"


def _safe_error(error: BaseException, *secrets: str | None) -> str:
    """Return an exception string without common credential-shaped values."""
    text = str(error)
    for secret in secrets:
        if secret:
            text = text.replace(secret, "<redacted>")
    for marker in ("Bearer ", "aivatar.", "facemode."):
        cursor = 0
        while True:
            found = text.find(marker, cursor)
            if found < 0:
                break
            start = found + len(marker)
            end = text.find(" ", start)
            if end < 0:
                end = len(text)
            text = f"{text[:start]}<redacted>{text[end:]}"
            cursor = start + len("<redacted>")
    return text[:300] or error.__class__.__name__
