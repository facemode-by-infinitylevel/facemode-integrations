"""FaceMode AvatarSession for LiveKit Agents."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import logging
import time
from collections.abc import Mapping
from typing import Any

import aiohttp
import websockets
from livekit import rtc

from .exceptions import (
    FaceModeAPIError,
    FaceModeError,
    FaceModeNotReadyError,
    FaceModeProtocolError,
)
from .models import (
    SUPPORTED_INPUT_PROVIDERS,
    IngestionDetails,
    LiveKitRoom,
    SessionDetails,
    SessionRequest,
)

try:
    from livekit.agents.voice.avatar import AvatarSession as BaseAvatarSession
except ImportError:
    from livekit.agents.voice import AvatarSession as BaseAvatarSession

try:
    from livekit.agents.voice.io import AudioOutput, AudioOutputCapabilities
except ImportError:
    AudioOutput = None
    AudioOutputCapabilities = None

logger = logging.getLogger("livekit_plugins_facemode")

_MIN_INPUT_SAMPLE_RATE = 8_000
_MAX_INPUT_SAMPLE_RATE = 48_000
_INGESTION_READY_TIMEOUT_SECONDS = 240.0
_INGESTION_INITIAL_RETRY_SECONDS = 0.25
_INGESTION_MAX_RETRY_SECONDS = 2.0
_WS_OPEN_TIMEOUT_SECONDS = 240.0
_PROTOCOL_RESPONSE_TIMEOUT_SECONDS = 15.0
_APPLICATION_KEEPALIVE_SECONDS = 15.0
_APPLICATION_PONG_TIMEOUT_SECONDS = 2 * _APPLICATION_KEEPALIVE_SECONDS
_RECONNECT_MAX_ATTEMPTS = 2
_RECONNECT_BACKOFF_SECONDS = 0.5
_SESSION_CLEANUP_WAIT_SECONDS = 3.0
_PREFERRED_SAMPLE_RATES = frozenset(
    {8_000, 11_025, 12_000, 16_000, 22_050, 24_000, 32_000, 44_100, 48_000}
)


class _FaceModeAudioOutput(AudioOutput):
    """Audio sink forwarding TTS audio to the FaceMode ingestion socket.

    Playback completion is reported only when the server confirms it through
    ``utterance_ended``: TTS audio is forwarded faster than realtime, so the
    framework's speech handle must stay interruptible while the server-side
    queue is still draining. The pending-report ledger lives on the owner so
    reconnects and session teardown can settle interrupted segments.
    """

    def __init__(self, owner: "AvatarSession"):
        super().__init__(
            label="FaceModeAudioOutput",
            next_in_chain=None,
            sample_rate=None,
            capabilities=AudioOutputCapabilities(pause=False),
        )
        self.owner = owner
        self._utterance_started = False
        self._segment_duration = 0.0
        self._segment_started_at: float | None = None
        self._end_task: asyncio.Task | None = None

    async def capture_frame(self, frame: rtc.AudioFrame) -> None:
        await self.owner._drain_control_tasks()
        await super().capture_frame(frame)
        try:
            if not self._utterance_started:
                await self.owner._ensure_protocol_started(frame.sample_rate, frame.num_channels)
                await self.owner._send_start_utterance()
                self._utterance_started = True
                self._segment_duration = 0.0
                self._segment_started_at = time.monotonic()
                self.on_playback_started(created_at=time.time())
            self._segment_duration += _frame_duration_seconds(frame)
            await self.owner._send_tts_audio(frame)
        except Exception:
            playback_position = self._interrupted_position() if self._utterance_started else 0.0
            self._utterance_started = False
            self._end_task = None
            super().flush()
            self.on_playback_finished(playback_position=playback_position, interrupted=True)
            raise

    def flush(self) -> None:
        super().flush()
        if not self._utterance_started:
            return
        sequence = self.owner._next_sequence()
        self.owner._register_pending_playback(
            sequence,
            playback_position=self._segment_duration,
            started_at=self._segment_started_at,
        )
        self._end_task = self.owner._schedule_control(
            self._end_utterance(sequence), "facemode-end-utterance"
        )
        self._utterance_started = False

    def clear_buffer(self) -> None:
        # Close the framework capture segment even when the caller interrupts
        # without a separate flush. When a flush already happened this is a
        # no-op because the utterance flag has already been cleared.
        self.flush()
        # The framework flushes before clearing, so an interrupted utterance
        # usually already sent end_utterance. The server-side queue is still
        # draining at that point and must be told to discard it; the cancel is
        # chained after the end send so the wire order stays end-then-cancel.
        streaming = self._utterance_started
        has_unconfirmed_end = bool(self.owner._pending_playback)
        if streaming or has_unconfirmed_end:
            sequence = self.owner._next_sequence()
            self.owner._schedule_control(
                self._cancel_utterance(
                    sequence, streaming, self._interrupted_position(), self._end_task
                ),
                "facemode-cancel-utterance",
            )
        self._utterance_started = False
        self._end_task = None

    def interrupt_open_segment(self) -> None:
        super().flush()
        if not self._utterance_started:
            return
        playback_position = self._interrupted_position()
        self._utterance_started = False
        self._end_task = None
        self.on_playback_finished(playback_position=playback_position, interrupted=True)

    def _interrupted_position(self) -> float:
        if self._segment_started_at is None:
            return 0.0
        elapsed = time.monotonic() - self._segment_started_at
        return max(0.0, min(self._segment_duration, elapsed))

    async def _end_utterance(self, sequence: int) -> None:
        sent = False
        try:
            sent = await self.owner._send_end_utterance(sequence)
        finally:
            if not sent:
                # The end never reached the server, so no confirmation can ever
                # arrive; the segment is abandoned rather than completed. This
                # must also run when a latched protocol error makes the send raise.
                self.owner._drop_pending_playback(sequence)

    async def _cancel_utterance(
        self,
        sequence: int,
        streaming: bool,
        playback_position: float,
        end_task: asyncio.Task | None,
    ) -> None:
        if end_task is not None and end_task is not asyncio.current_task():
            with contextlib.suppress(Exception):
                await end_task
        # A server-side cancel wipes every queued speech/end marker, so each
        # unconfirmed end settles here as interrupted; its own utterance_ended
        # can never arrive. The cancel control frame itself is not a captured
        # segment and gets no ledger entry - its confirmation is ignored.
        self.owner._settle_unconfirmed_playback()
        if streaming:
            self.on_playback_finished(playback_position=playback_position, interrupted=True)
        await self.owner._send_cancel_utterance(sequence)


class AvatarSession(BaseAvatarSession):
    def __init__(
        self,
        *,
        api_key: str,
        avatar_id: str = "",
        api_url: str = "https://api.facemode.io/api",
        avatar_participant_identity: str = "facemode-avatar",
        avatar_participant_name: str = "FaceMode Avatar",
        input_provider: str | None = None,
    ):
        super().__init__()
        if not api_key:
            raise ValueError("api_key is required")
        if (
            input_provider is not None
            and input_provider not in SUPPORTED_INPUT_PROVIDERS
        ):
            raise ValueError(
                "input_provider must be one of: "
                + ", ".join(sorted(SUPPORTED_INPUT_PROVIDERS))
            )
        self.api_key = api_key
        self.avatar_id = avatar_id
        self.api_url = api_url.rstrip("/")
        self.input_provider = input_provider
        self.avatar_participant_identity = avatar_participant_identity
        self.avatar_participant_name = avatar_participant_name
        self.session: SessionDetails | None = None
        self._room: rtc.Room | None = None
        self._agent_session = None
        self._websocket = None
        self._receiver_task: asyncio.Task | None = None
        self._keepalive_task: asyncio.Task | None = None
        self._join_task: asyncio.Task | None = None
        self._control_tasks: set[asyncio.Task] = set()
        self._protocol_started = asyncio.Event()
        self._protocol_response = asyncio.Event()
        self._avatar_ready = asyncio.Event()
        self._session_ended = asyncio.Event()
        self._protocol_error: FaceModeError | None = None
        self._reconnect_task: asyncio.Task | None = None
        self._protocol_lock = asyncio.Lock()
        self._send_lock = asyncio.Lock()
        self._audio_sample_rate: int | None = None
        self._audio_channels: int | None = None
        self._session_log_marker: str | None = None
        self._audio_output: _FaceModeAudioOutput | None = None
        self._pending_playback: dict[int, dict[str, Any]] = {}
        self._pending_cancel_sequence: int | None = None
        self._session_cleanup_task: asyncio.Task | None = None
        self._last_pong_at: float | None = None
        self._sequence = 0
        self._started_once = False
        self._stopped = False

    @property
    def avatar_identity(self) -> str:
        return self.avatar_participant_identity

    @property
    def provider(self) -> str:
        return "facemode"

    @property
    def session_id(self) -> str | None:
        return self.session.session_id if self.session else None

    async def start(
        self,
        agent_session,
        livekit_room: rtc.Room | None = None,
        *,
        room: LiveKitRoom | Mapping[str, Any] | rtc.Room | None = None,
        room_config: LiveKitRoom | Mapping[str, Any] | None = None,
    ) -> None:
        """Start the avatar with a typed customer LiveKit room configuration.

        ``livekit_room`` is the already-connected AgentSession room used for
        media. ``room`` carries the server-side room credentials sent to
        FaceMode. ``room_config`` is an explicit alias for callers that prefer
        to avoid the two meanings of the word room.
        """
        if self._started_once:
            raise RuntimeError("AvatarSession.start() may only be called once per instance")
        if isinstance(room, rtc.Room):
            if livekit_room is not None:
                raise ValueError("livekit_room was provided more than once")
            livekit_room = room
            room = None
        if room is not None and room_config is not None:
            raise ValueError("pass either room or room_config, not both")
        room_value = room_config if room_config is not None else room
        if livekit_room is None:
            raise ValueError("livekit_room is required")
        if room_value is None:
            raise ValueError("room is required")
        try:
            livekit_config = LiveKitRoom.from_value(room_value)
        except ValueError as error:
            raise ValueError(str(error)) from error
        room_name = (
            livekit_config.name
            or str(getattr(livekit_room, "name", "") or "")
            or _token_room_hint(livekit_config.token)
        )
        if not room_name:
            raise ValueError("the exact LiveKit room name is required")

        if self.avatar_participant_identity == "facemode-avatar":
            token_identity = _token_identity_hint(livekit_config.token)
            if token_identity:
                self.avatar_participant_identity = token_identity
        self._started_once = True
        self._stopped = False
        await super().start(agent_session, livekit_room)
        self._room = livekit_room
        self._agent_session = agent_session
        try:
            self.session = await self._create_session(livekit_config, room_name)
            self.session = await self._wait_for_ingestion(self.session)
            self._session_log_marker = _sanitize_session_marker(self.session.session_id)
            if (
                self.avatar_participant_identity == "facemode-avatar"
                and self.session.avatar_participant_identity
            ):
                self.avatar_participant_identity = self.session.avatar_participant_identity
            self._websocket = await self._connect_websocket()
            self._receiver_task = asyncio.create_task(
                self._receive_events(), name="facemode-ws-events"
            )
            self._keepalive_task = asyncio.create_task(
                self._keepalive_loop(), name="facemode-ws-keepalive"
            )
            tts = getattr(agent_session, "tts", None)
            if tts is not None:
                await self._ensure_protocol_started(
                    int(tts.sample_rate), int(tts.num_channels)
                )
            if getattr(agent_session, "output", None) is None:
                raise FaceModeAPIError("LiveKit AgentSession output is not initialized")
            self._audio_output = _FaceModeAudioOutput(self)
            agent_session.output.replace_audio_tail(self._audio_output)
            self._join_task = asyncio.create_task(
                self._wait_for_video_track(), name="facemode-avatar-join"
            )
            logger.info("FaceMode avatar session started session=%s", self._session_log_marker)
        except asyncio.CancelledError:
            with contextlib.suppress(Exception):
                await self.stop()
            raise
        except Exception as error:
            with contextlib.suppress(Exception):
                await self.stop()
            if isinstance(error, (FaceModeAPIError, FaceModeProtocolError)):
                raise
            raise FaceModeAPIError(
                f"Unable to start FaceMode avatar session: {error.__class__.__name__}"
            ) from error

    async def wait_for_join(self, *, timeout: float | None = 30.0) -> None:
        if self._join_task is None:
            return
        try:
            if timeout is None:
                await self._join_task
            else:
                await asyncio.wait_for(asyncio.shield(self._join_task), timeout=timeout)
        except asyncio.TimeoutError as error:
            raise FaceModeNotReadyError("Timed out waiting for FaceMode avatar video track") from error

    async def stop(self) -> None:
        if self._stopped:
            return
        self._stopped = True
        if self._audio_output is not None:
            self._audio_output.interrupt_open_segment()
        self._fail_pending_playback()
        await self._cancel_task(self._keepalive_task)
        self._keepalive_task = None
        await self._cancel_task(self._reconnect_task)
        self._reconnect_task = None
        self._protocol_response.set()
        with contextlib.suppress(Exception):
            await self._drain_control_tasks()

        session = self.session
        websocket = self._websocket
        if websocket is not None:
            if self._protocol_started.is_set():
                with contextlib.suppress(Exception):
                    await self._send_control("end_session", self._next_sequence())
                    await asyncio.wait_for(self._session_ended.wait(), timeout=3.0)
            with contextlib.suppress(Exception):
                await websocket.close()

        if session is not None and not self._session_ended.is_set():
            # end_session is valid only after canonical start. Pre-start,
            # half-negotiated, and broken-transport sessions still need HTTP
            # lifecycle cleanup so worker shutdown and billing do not depend on
            # a dead websocket.
            cleanup_task = self._ensure_session_cleanup()
            if cleanup_task is not None:
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(
                        asyncio.shield(cleanup_task), timeout=_SESSION_CLEANUP_WAIT_SECONDS
                    )

        await self._cancel_task(self._receiver_task)
        self._receiver_task = None
        await self._cancel_task(self._join_task)
        self._join_task = None
        for task in tuple(self._control_tasks):
            task.cancel()
        if self._control_tasks:
            await asyncio.gather(*tuple(self._control_tasks), return_exceptions=True)
        self._control_tasks.clear()
        self._websocket = None
        with contextlib.suppress(Exception):
            await super().aclose()

    async def aclose(self) -> None:
        await self.stop()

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

    def _ensure_session_cleanup(self) -> asyncio.Task | None:
        session = self.session
        if session is None or self._session_ended.is_set():
            return None
        if self._session_cleanup_task is None:
            self._session_cleanup_task = asyncio.create_task(
                self._delete_session(session.session_id),
                name="facemode-session-cleanup",
            )
        return self._session_cleanup_task

    async def _create_session(self, room: LiveKitRoom, room_name: str) -> SessionDetails:
        payload = SessionRequest(
            avatar_id=self.avatar_id,
            room=room,
            room_name=room_name,
            input_provider=self.input_provider,
        ).to_payload()
        headers = {"Authorization": f"Bearer {self.api_key}", "Content-Type": "application/json"}
        try:
            timeout = aiohttp.ClientTimeout(total=30)
            async with aiohttp.ClientSession(timeout=timeout) as client:
                async with client.post(f"{self.api_url}/sessions", json=payload, headers=headers) as response:
                    body = await response.text()
                    if response.status >= 400:
                        raise FaceModeAPIError(
                            f"FaceMode session creation failed ({response.status})"
                        )
                    try:
                        data = json.loads(body)
                    except json.JSONDecodeError as error:
                        raise FaceModeAPIError("FaceMode session response was not JSON") from error
            if not isinstance(data, Mapping):
                raise FaceModeAPIError("FaceMode session response was not an object")
            try:
                return SessionDetails.from_api(data)
            except ValueError as error:
                raise FaceModeAPIError("FaceMode session response was incomplete") from error
        except FaceModeAPIError:
            raise
        except Exception as error:
            raise FaceModeAPIError(
                f"FaceMode session request failed: {error.__class__.__name__}"
            ) from error

    async def _wait_for_ingestion(self, initial_session: SessionDetails) -> SessionDetails:
        """Poll the public session resource until its ingestion connection is usable.

        The create-session response usually arrives already ready, in which case
        no HTTP session is opened at all. Terminal worker states short-circuit
        before any polling or retry delay.
        """
        session = initial_session
        self._raise_terminal_worker_state(session)
        if not session.ingestion.ready:
            deadline = asyncio.get_running_loop().time() + _INGESTION_READY_TIMEOUT_SECONDS
            delay = _INGESTION_INITIAL_RETRY_SECONDS
            timeout = aiohttp.ClientTimeout(total=30)
            headers = {"Authorization": f"Bearer {self.api_key}"}

            async with aiohttp.ClientSession(timeout=timeout) as client:
                while not session.ingestion.ready:
                    if asyncio.get_running_loop().time() >= deadline:
                        raise FaceModeAPIError("Timed out waiting for FaceMode ingestion assignment")
                    await asyncio.sleep(delay)
                    delay = min(delay * 1.5, _INGESTION_MAX_RETRY_SECONDS)
                    try:
                        async with client.get(
                            f"{self.api_url}/sessions/{session.session_id}", headers=headers
                        ) as response:
                            body = await response.text()
                            if response.status >= 400:
                                raise FaceModeAPIError(
                                    f"FaceMode ingestion status failed ({response.status})"
                                )
                            data = json.loads(body)
                    except FaceModeAPIError:
                        raise
                    except json.JSONDecodeError as error:
                        raise FaceModeAPIError(
                            "FaceMode ingestion status response was not JSON"
                        ) from error
                    except Exception as error:
                        raise FaceModeAPIError(
                            f"FaceMode ingestion status request failed: {error.__class__.__name__}"
                        ) from error

                    if not isinstance(data, Mapping):
                        raise FaceModeAPIError("FaceMode ingestion status response was not an object")
                    try:
                        session = SessionDetails.from_api(data, fallback=session)
                    except ValueError as error:
                        raise FaceModeAPIError(
                            "FaceMode ingestion status response was incomplete"
                        ) from error
                    self._raise_terminal_worker_state(session)

        if not session.ingestion.url or not session.ingestion.ws_token:
            raise FaceModeAPIError(
                "FaceMode ingestion assignment is missing WebSocket credentials"
            )
        return session

    @staticmethod
    def _raise_terminal_worker_state(session: SessionDetails) -> None:
        if session.worker_status in {"FAILED", "ENDED"}:
            raise FaceModeAPIError(
                f"FaceMode ingestion worker entered {session.worker_status.lower()} state"
            )

    async def _connect_websocket(self):
        """Open the canonical ingestion socket with backend-issued headers intact."""
        if self.session is None:
            raise FaceModeProtocolError("FaceMode session is not initialized")
        ingestion = self.session.ingestion
        if not ingestion.ready or not ingestion.url or not ingestion.ws_token:
            raise FaceModeProtocolError("FaceMode ingestion assignment is not ready")
        return await websockets.connect(
            ingestion.url,
            subprotocols=[f"facemode.{ingestion.ws_token}"],
            additional_headers=dict(ingestion.headers),
            max_size=2**20,
            ping_interval=None,
            compression=None,
            open_timeout=_WS_OPEN_TIMEOUT_SECONDS,
        )

    async def _request_reconnect_session(self) -> SessionDetails:
        """POST the session reconnect endpoint for a fresh one-time wsToken.

        The body intentionally carries only the LiveKit room object; no prior
        WebSocket credential or extra secret is replayed.
        """
        if self.session is None:
            raise FaceModeAPIError("FaceMode session is not initialized")
        url = f"{self.api_url}/sessions/{self.session.session_id}/reconnect"
        payload = {"room": self.session.room.to_payload()}
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }
        try:
            timeout = aiohttp.ClientTimeout(total=30)
            async with aiohttp.ClientSession(timeout=timeout) as client:
                async with client.post(url, json=payload, headers=headers) as response:
                    body = await response.text()
                    if response.status >= 400:
                        raise FaceModeAPIError(
                            f"FaceMode session reconnect failed ({response.status})"
                        )
                    try:
                        data = json.loads(body)
                    except json.JSONDecodeError as error:
                        raise FaceModeAPIError(
                            "FaceMode reconnect response was not JSON"
                        ) from error
            if not isinstance(data, Mapping):
                raise FaceModeAPIError("FaceMode reconnect response was not an object")
            merged = dict(data)
            merged.setdefault("sessionId", self.session.session_id)
            try:
                refreshed = SessionDetails.from_api(merged, fallback=self.session)
            except ValueError as error:
                raise FaceModeAPIError(
                    "FaceMode reconnect response was incomplete"
                ) from error
        except FaceModeAPIError:
            raise
        except Exception as error:
            raise FaceModeAPIError(
                f"FaceMode reconnect request failed: {error.__class__.__name__}"
            ) from error
        if (
            not refreshed.ingestion.ready
            or not refreshed.ingestion.url
            or not refreshed.ingestion.ws_token
        ):
            raise FaceModeAPIError(
                "FaceMode reconnect response is missing WebSocket credentials"
            )
        return refreshed

    def _reconnecting(self) -> bool:
        task = self._reconnect_task
        return task is not None and not task.done()

    def _start_reconnect(self) -> asyncio.Task | None:
        """Single-flight starter shared by every transport-loss signal.

        Returns the in-flight task when one is already running, a fresh task
        when reconnect is allowed, or ``None`` when the session is stopped,
        ended, already in a fatal error state, or never negotiated the
        protocol in the first place.
        """
        task = self._reconnect_task
        if task is not None and not task.done():
            return task
        if (
            self._stopped
            or self._session_ended.is_set()
            or self._protocol_error is not None
            or not self._protocol_started.is_set()
        ):
            return None
        self._protocol_started.clear()
        self._protocol_response.clear()
        self._avatar_ready.clear()
        self._last_pong_at = None
        if self._fail_pending_playback() and self._pending_cancel_sequence is None:
            self._pending_cancel_sequence = self._next_sequence()
        task = asyncio.create_task(self._reconnect(), name="facemode-ws-reconnect")
        self._reconnect_task = task
        return task

    async def _reconnect(self) -> None:
        """Open a fresh ingestion socket and renegotiate the canonical start.

        Bounded to ``_RECONNECT_MAX_ATTEMPTS`` attempts with linear backoff.
        Every attempt requests a new one-time wsToken; a consumed token is
        never replayed. Exhaustion is recorded as a typed FaceMode error on
        ``_protocol_error`` rather than raised through the receiver task.
        """
        last_error: FaceModeError | None = None
        self._protocol_started.clear()
        self._protocol_response.clear()
        for attempt in range(1, _RECONNECT_MAX_ATTEMPTS + 1):
            if self._stopped or self._session_ended.is_set():
                return
            pending = None
            adopted = False
            try:
                # A failed attempt records the error through _set_protocol_error,
                # which also sets _protocol_response. Both must be re-armed
                # together: clearing only the error leaves the event set, and
                # _wait_for_send_ready would spin without ever yielding.
                self._protocol_error = None
                self._protocol_response.clear()
                self._protocol_started.clear()
                refreshed = await self._request_reconnect_session()
                self.session = refreshed
                pending = await self._connect_websocket()
                self._websocket = pending
                async with self._send_lock:
                    await pending.send(self._start_message())
                    await self._await_reconnect_started(pending)
                    if self._pending_cancel_sequence is not None:
                        await pending.send(json.dumps(
                            {"type": "cancel_utterance", "seq": self._pending_cancel_sequence},
                            separators=(",", ":"),
                        ))
                        self._pending_cancel_sequence = None
                adopted = True
                output = self._audio_output
                if output is not None:
                    # The fresh socket has no utterance state. Clearing the flag
                    # makes the next captured frame re-declare start_utterance
                    # through the normal path, keeping the wire order correct.
                    output._utterance_started = False
                logger.info(
                    "FaceMode WebSocket reconnected session=%s attempt=%s",
                    self._session_log_marker,
                    attempt,
                )
                return
            except asyncio.CancelledError:
                raise
            except FaceModeError as error:
                last_error = error
            except Exception as error:
                last_error = FaceModeNotReadyError(
                    f"FaceMode reconnect failed: {error.__class__.__name__}"
                )
            finally:
                if not adopted:
                    self._protocol_started.clear()
                    self._protocol_response.clear()
                if pending is not None and not adopted:
                    try:
                        await pending.close()
                    finally:
                        if self._websocket is pending:
                            self._websocket = None
            if self._session_cleanup_task is not None:
                self._protocol_error = last_error or FaceModeNotReadyError(
                    "FaceMode reconnect stopped after a fatal protocol error"
                )
                self._protocol_response.set()
                return
            if attempt < _RECONNECT_MAX_ATTEMPTS:
                await asyncio.sleep(_RECONNECT_BACKOFF_SECONDS * attempt)
        self._ensure_session_cleanup()
        self._protocol_error = last_error or FaceModeNotReadyError(
            "FaceMode reconnect attempts exhausted"
        )
        self._protocol_response.set()
        logger.warning("FaceMode reconnect exhausted: %s", self._protocol_error)

    async def _await_reconnect_started(self, websocket) -> None:
        """Read the fresh socket until the canonical ``started`` message lands."""
        iterator = websocket.__aiter__()
        while not self._protocol_started.is_set():
            self._raise_protocol_error()
            if self._stopped or self._session_ended.is_set():
                raise FaceModeNotReadyError(
                    "FaceMode session ended while reconnecting"
                )
            try:
                raw = await asyncio.wait_for(
                    iterator.__anext__(),
                    timeout=_PROTOCOL_RESPONSE_TIMEOUT_SECONDS,
                )
            except StopAsyncIteration as error:
                raise FaceModeNotReadyError(
                    "FaceMode WebSocket closed during reconnect"
                ) from error
            except asyncio.TimeoutError as error:
                raise FaceModeNotReadyError(
                    "FaceMode did not acknowledge reconnect negotiation"
                ) from error
            self._dispatch_message(raw)

    async def _wait_for_send_ready(self) -> None:
        """Block outbound sends until renegotiation finishes or fails."""
        while not self._protocol_started.is_set():
            self._raise_protocol_error()
            if self._stopped:
                raise FaceModeProtocolError("FaceMode session is stopped")
            if self._session_ended.is_set():
                raise FaceModeProtocolError("FaceMode session has ended")
            await self._protocol_response.wait()

    async def _send_start_utterance(self) -> None:
        await self._send_control("start_utterance", self._next_sequence())
        self._pending_cancel_sequence = None

    async def _send_end_utterance(self, sequence: int) -> bool:
        if not self._protocol_started.is_set():
            return False
        await self._send_control("end_utterance", sequence)
        return True

    async def _send_cancel_utterance(self, sequence: int) -> bool:
        self._pending_cancel_sequence = sequence
        if not self._protocol_started.is_set():
            return False
        await self._send_control("cancel_utterance", sequence)
        return True

    async def _send_tts_audio(self, frame: rtc.AudioFrame) -> None:
        await self._ensure_protocol_started(frame.sample_rate, frame.num_channels)
        self._raise_protocol_error()
        if self._websocket is None:
            raise FaceModeProtocolError("FaceMode WebSocket is not connected")
        audio = frame.data.tobytes()
        alignment = 2 * frame.num_channels
        if len(audio) % alignment:
            raise FaceModeProtocolError("LiveKit TTS PCM payload is not channel aligned")
        async with self._send_lock:
            if not self._protocol_started.is_set():
                raise FaceModeProtocolError("FaceMode protocol is not ready")
            await self._websocket.send(audio)

    def _start_message(self) -> str:
        """Canonical ``start`` payload shared by negotiation and reconnect."""
        if (
            self.session is None
            or self._audio_sample_rate is None
            or self._audio_channels is None
        ):
            raise FaceModeProtocolError(
                "FaceMode session audio format is not initialized"
            )
        return json.dumps({
            "type": "start",
            "session_id": self.session.session_id,
            "audio_encoding": "pcm_s16le",
            "sample_rate": int(self._audio_sample_rate),
            "channels": int(self._audio_channels),
            "avatar_id": self.avatar_id,
            "metadata": {"source": "livekit-agents"},
        }, separators=(",", ":"))

    async def _ensure_protocol_started(self, sample_rate: int, channels: int) -> None:
        async with self._protocol_lock:
            self._raise_protocol_error()
            if not self._protocol_started.is_set() and self._reconnecting():
                await self._wait_for_send_ready()
            if self._protocol_started.is_set():
                if (
                    self._audio_sample_rate != sample_rate
                    or self._audio_channels != channels
                ):
                    raise FaceModeProtocolError(
                        "LiveKit TTS audio format changed during the FaceMode session"
                    )
                return
            if isinstance(sample_rate, bool) or not isinstance(sample_rate, int):
                raise FaceModeProtocolError("LiveKit TTS sample rate must be an integer")
            if not _MIN_INPUT_SAMPLE_RATE <= sample_rate <= _MAX_INPUT_SAMPLE_RATE:
                raise FaceModeProtocolError(
                    f"LiveKit TTS sample rate must be between {_MIN_INPUT_SAMPLE_RATE} "
                    f"and {_MAX_INPUT_SAMPLE_RATE}: {sample_rate}"
                )
            if sample_rate not in _PREFERRED_SAMPLE_RATES:
                logger.info("Using uncommon LiveKit TTS sample rate: %s", sample_rate)
            if channels not in (1, 2):
                raise FaceModeProtocolError(f"Unsupported LiveKit TTS channel count: {channels}")
            if self._websocket is None or self.session is None:
                raise FaceModeProtocolError("FaceMode WebSocket is not connected")
            self._audio_sample_rate = sample_rate
            self._audio_channels = channels
            async with self._send_lock:
                await self._websocket.send(self._start_message())
            try:
                await asyncio.wait_for(self._protocol_response.wait(), timeout=15)
            except asyncio.TimeoutError as error:
                raise FaceModeProtocolError("FaceMode did not acknowledge protocol negotiation") from error
            self._raise_protocol_error()
            if not self._protocol_started.is_set():
                raise FaceModeProtocolError("FaceMode protocol negotiation did not start")

    async def _send_control(self, message_type: str, sequence: int) -> None:
        self._raise_protocol_error()
        if not self._protocol_started.is_set() and self._reconnecting():
            await self._wait_for_send_ready()
        if self._websocket is None:
            if self._stopped:
                return
            raise FaceModeProtocolError("FaceMode WebSocket is not connected")
        async with self._send_lock:
            if not self._protocol_started.is_set():
                raise FaceModeProtocolError("FaceMode protocol is not ready")
            await self._websocket.send(json.dumps({"type": message_type, "seq": sequence}, separators=(",", ":")))

    async def _send_ping(self) -> None:
        self._raise_protocol_error()
        if not self._protocol_started.is_set() and self._reconnecting():
            await self._wait_for_send_ready()
        if self._websocket is None:
            raise FaceModeProtocolError("FaceMode WebSocket is not connected")
        async with self._send_lock:
            await self._websocket.send(json.dumps({
                "type": "ping",
                "ts": int(time.time() * 1000),
            }, separators=(",", ":")))

    def _pong_timed_out(self) -> bool:
        last_pong_at = self._last_pong_at
        return (
            last_pong_at is not None
            and time.monotonic() - last_pong_at > _APPLICATION_PONG_TIMEOUT_SECONDS
        )

    @staticmethod
    def _abort_websocket_transport(websocket) -> None:
        transport = getattr(websocket, "transport", None)
        abort = getattr(transport, "abort", None)
        if callable(abort):
            abort()

    async def _keepalive_loop(self) -> None:
        try:
            await self._protocol_response.wait()
            if not self._protocol_started.is_set() or self._protocol_error is not None:
                return
            while not self._stopped:
                await asyncio.sleep(_APPLICATION_KEEPALIVE_SECONDS)
                websocket = self._websocket
                if websocket is None or self._stopped:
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
                        self._send_ping(), timeout=_APPLICATION_KEEPALIVE_SECONDS
                    )
                except asyncio.TimeoutError:
                    logger.warning("FaceMode keepalive write stalled; aborting WebSocket")
                    self._abort_websocket_transport(websocket)
                    continue
                except Exception as error:
                    if not self._stopped:
                        protocol_error = FaceModeProtocolError(
                            f"FaceMode keepalive failed: {error.__class__.__name__}"
                        )
                        self._set_protocol_error(protocol_error)
                        logger.warning("FaceMode keepalive failed", exc_info=protocol_error)
                    return
        except asyncio.CancelledError:
            raise

    async def _receive_events(self) -> None:
        """Read inbound messages, transparently re-attaching after drops.

        A transport loss after a successful ``start`` triggers the
        single-flight reconnect path instead of a protocol error. Intentional
        close, session ``ended``, fatal protocol errors, and drops before the
        first negotiation keep the original fail-fast behavior.
        """
        try:
            while True:
                websocket = self._websocket
                if websocket is None:
                    return
                transport_error: Exception | None = None
                try:
                    async for raw in websocket:
                        try:
                            fatal = self._dispatch_message(raw)
                        except FaceModeProtocolError as error:
                            self._set_protocol_error(error)
                            logger.warning("FaceMode protocol error", exc_info=error)
                            fatal = True
                        if fatal:
                            break
                except asyncio.CancelledError:
                    raise
                except Exception as error:
                    transport_error = error
                if self._stopped or self._session_ended.is_set():
                    return
                if self._protocol_error is not None:
                    return
                task = self._start_reconnect()
                if task is None:
                    if transport_error is not None:
                        protocol_error = FaceModeProtocolError(
                            "FaceMode WebSocket receiver stopped: "
                            f"{transport_error.__class__.__name__}"
                            f"{_websocket_close_details(transport_error)}"
                        )
                    else:
                        protocol_error = FaceModeProtocolError(
                            "FaceMode WebSocket closed unexpectedly"
                            f"{_websocket_close_details(websocket)}"
                        )
                    self._set_protocol_error(protocol_error)
                    logger.warning("FaceMode WebSocket receiver stopped", exc_info=protocol_error)
                    return
                await asyncio.wait({task})
                if (
                    self._stopped
                    or self._session_ended.is_set()
                    or self._protocol_error is not None
                    or self._websocket is websocket
                ):
                    return
        except asyncio.CancelledError:
            raise

    def _dispatch_message(self, raw) -> bool:
        """Handle one wire message; return True if the socket must be dropped."""
        if isinstance(raw, bytes):
            return False
        try:
            message = json.loads(raw)
        except json.JSONDecodeError as error:
            raise FaceModeProtocolError(
                "FaceMode WebSocket message was not JSON"
            ) from error
        if not isinstance(message, Mapping):
            raise FaceModeProtocolError("FaceMode WebSocket message was not an object")
        message_type = str(message.get("type", ""))
        if message_type == "started":
            self._handle_started(message)
        elif message_type == "audio_ready":
            self._avatar_ready.set()
        elif message_type == "utterance_ended":
            self._resolve_pending_playback(message)
            logger.debug(
                "FaceMode utterance ended seq=%s cycles=%s",
                message.get("seq"),
                message.get("cycles"),
            )
        elif message_type == "pong":
            self._last_pong_at = time.monotonic()
            logger.debug("FaceMode keepalive acknowledged")
        elif message_type == "session_ending":
            protocol_error = FaceModeProtocolError(
                f"FaceMode session is ending: {message.get('reason', 'unknown')}"
            )
            self._set_protocol_error(protocol_error)
            logger.warning("FaceMode session is ending", exc_info=protocol_error)
        elif message_type == "ended":
            self._session_ended.set()
            self._protocol_response.set()
            self._fail_pending_playback()
        elif message_type == "error":
            protocol_error = FaceModeProtocolError(
                f"{message.get('code', 'INTERNAL_ERROR')}: {message.get('message', 'FaceMode error')}"
            )
            self._set_protocol_error(protocol_error)
            logger.error("FaceMode protocol error", exc_info=protocol_error)
            if bool(message.get("fatal", False)):
                self._ensure_session_cleanup()
                return True
        else:
            logger.debug("FaceMode WebSocket unhandled message type: %s", message_type)
        return False

    def _handle_started(self, message: Mapping[str, Any]) -> None:
        if self.session is None:
            self._set_protocol_error(FaceModeProtocolError("FaceMode session is not initialized"))
            return
        if str(message.get("session_id", "")) != self.session.session_id:
            self._set_protocol_error(
                FaceModeProtocolError("FaceMode started response session ID did not match")
            )
            return
        if message.get("server_sample_rate") != 48_000 or message.get("server_channels") != 1:
            self._set_protocol_error(
                FaceModeProtocolError("FaceMode server reported an unsupported canonical audio format")
            )
            return
        self._last_pong_at = time.monotonic()
        self._protocol_started.set()
        self._protocol_response.set()
        logger.info("FaceMode protocol started session=%s", self._session_log_marker)

    async def _wait_for_video_track(self) -> None:
        room = self._room
        if room is None:
            raise FaceModeNotReadyError("LiveKit room is not available")
        if self._has_remote_video_track():
            return
        event = asyncio.Event()

        def on_track_subscribed(track, _publication, participant):
            if (
                track.kind == rtc.TrackKind.KIND_VIDEO
                and participant.identity == self.avatar_participant_identity
            ):
                event.set()

        room.on("track_subscribed", on_track_subscribed)
        try:
            if self._has_remote_video_track():
                return
            await event.wait()
        finally:
            room.off("track_subscribed", on_track_subscribed)

    def _has_remote_video_track(self) -> bool:
        if self._room is None:
            return False
        participant = self._room.remote_participants.get(self.avatar_participant_identity)
        if participant is None:
            return False
        return any(
            publication.track and publication.track.kind == rtc.TrackKind.KIND_VIDEO
            for publication in participant.track_publications.values()
        )

    def _schedule_control(self, coroutine, name: str) -> asyncio.Task:
        task = asyncio.create_task(coroutine, name=name)
        self._control_tasks.add(task)
        task.add_done_callback(self._control_task_done)
        return task

    def _control_task_done(self, task: asyncio.Task) -> None:
        self._control_tasks.discard(task)
        if task.cancelled():
            return
        error = task.exception()
        if error is None or self._stopped:
            return
        if self._reconnecting() or self._start_reconnect() is not None:
            logger.warning(
                "FaceMode control message failed during reconnect", exc_info=error
            )
            return
        protocol_error = (
            error
            if isinstance(error, FaceModeProtocolError)
            else FaceModeProtocolError(
                f"FaceMode control message failed: {error.__class__.__name__}"
            )
        )
        self._set_protocol_error(protocol_error)
        logger.warning("FaceMode control message failed", exc_info=protocol_error)

    async def _drain_control_tasks(self) -> None:
        tasks = tuple(self._control_tasks)
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._raise_protocol_error()

    async def _cancel_task(self, task: asyncio.Task | None) -> None:
        if task is None or task is asyncio.current_task():
            return
        if not task.done():
            task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await task

    def _set_protocol_error(self, error: FaceModeError) -> None:
        if self._protocol_error is None:
            self._protocol_error = error
            self._fail_pending_playback()
        self._protocol_response.set()

    def _register_pending_playback(
        self,
        sequence: int,
        *,
        playback_position: float,
        started_at: float | None = None,
    ) -> None:
        self._pending_playback[sequence] = {"position": playback_position, "started_at": started_at}

    def _report_playback_finished(self, entry: dict[str, Any], *, interrupted: bool) -> None:
        output = self._audio_output
        if output is None:
            return
        position = float(entry.get("position", 0.0))
        started_at = entry.get("started_at")
        if interrupted and isinstance(started_at, (int, float)):
            elapsed = time.monotonic() - float(started_at)
            position = max(0.0, min(position, elapsed))
        output.on_playback_finished(
            playback_position=position,
            interrupted=interrupted,
        )

    def _resolve_pending_playback(self, message: Mapping[str, Any]) -> None:
        """Match one server ``utterance_ended`` to its segment report.

        The echoed sequence is the protocol sequence of the end/cancel control
        frame the server consumed. Confirmations for entries already settled
        by a cancel, reconnect, or teardown are unmatched and ignored.
        """
        sequence = message.get("seq")
        entry = self._pending_playback.pop(sequence, None) if isinstance(sequence, int) else None
        if entry is None:
            return
        self._report_playback_finished(entry, interrupted=False)

    def _settle_unconfirmed_playback(self) -> None:
        """Report every end-confirmed-pending segment as interrupted.

        A server-side cancel wipes all queued speech/end markers, so ends
        that have not been confirmed yet will never produce their own
        ``utterance_ended``. Each captured segment owes the framework exactly
        one playback report, so they are settled here before the cancel goes
        out; the cancel's own confirmation resolves the final segment.
        """
        unconfirmed = list(self._pending_playback)
        for sequence in unconfirmed:
            entry = self._pending_playback.pop(sequence, None)
            if entry is not None:
                self._report_playback_finished(entry, interrupted=True)

    def _drop_pending_playback(self, sequence: int) -> None:
        """Settle one ledger entry as interrupted when its end never went out."""
        entry = self._pending_playback.pop(sequence, None)
        if entry is not None:
            self._report_playback_finished(entry, interrupted=True)

    def _fail_pending_playback(self) -> int:
        """Settle every pending segment as interrupted.

        Used when the transport drops or the session stops: the server
        discards in-flight utterances on disconnect, so no confirmation can
        ever arrive for them.
        """
        entries = list(self._pending_playback.values())
        self._pending_playback.clear()
        for entry in entries:
            self._report_playback_finished(entry, interrupted=True)
        return len(entries)

    def _raise_protocol_error(self) -> None:
        if self._protocol_error is not None:
            raise self._protocol_error

    def _next_sequence(self) -> int:
        sequence = self._sequence
        self._sequence += 1
        return sequence


def _frame_duration_seconds(frame: rtc.AudioFrame) -> float:
    duration = getattr(frame, "duration", None)
    if isinstance(duration, (int, float)) and duration > 0:
        return float(duration)
    channels = max(int(frame.num_channels), 1)
    rate = max(int(frame.sample_rate), 1)
    return len(frame.data) / (2.0 * channels * rate)


def _token_identity_hint(token: str) -> str | None:
    claims = _token_claims_hint(token)
    identity = claims.get("sub") if claims else None
    return identity if isinstance(identity, str) and identity else None


def _token_room_hint(token: str) -> str:
    claims = _token_claims_hint(token)
    video = claims.get("video") if claims else None
    room = video.get("room") if isinstance(video, Mapping) else None
    return room if isinstance(room, str) and room else ""


def _token_claims_hint(token: str) -> Mapping[str, Any] | None:
    try:
        payload = token.split(".")[1]
        padding = "=" * (-len(payload) % 4)
        claims = json.loads(base64.urlsafe_b64decode(payload + padding))
    except (IndexError, ValueError, TypeError, json.JSONDecodeError):
        return None
    return claims if isinstance(claims, Mapping) else None


def _sanitize_session_marker(session_id: str) -> str:
    return "".join(
        char if char.isascii() and (char.isalnum() or char in "_-") else "_"
        for char in session_id
    )[:96]


def _websocket_close_details(value: Any) -> str:
    if value is None:
        return " (code=unknown)"
    received = getattr(value, "rcvd", None)
    code = getattr(value, "close_code", None) or getattr(value, "code", None)
    reason = getattr(value, "close_reason", None) or getattr(value, "reason", None)
    if received is not None:
        code = code or getattr(received, "code", None)
        reason = reason or getattr(received, "reason", None)
    reason_text = str(reason or "").strip()[:160]
    suffix = f", reason={reason_text}" if reason_text else ""
    return f" (code={code if code is not None else 'unknown'}{suffix})"
