"""Daily room client bridging daily-python callbacks into asyncio queues.

The Pipecat service joins the customer-owned Daily room with a receive-only
``daily.CallClient``, registers video/audio renderers on the FaceMode avatar
participant, and funnels the SDK's native-thread renderer callbacks into
bounded asyncio queues that the service drains as Pipecat frames.

``daily-python`` is an optional dependency (``pip install pipecat-facemode[daily]``)
and is imported lazily so LiveKit-only installs never load the native wheel.
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib
import logging
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from .exceptions import FaceModeConfigurationError, FaceModeNotReadyError

logger = logging.getLogger("pipecat_facemode.daily")

_JOIN_TIMEOUT_SECONDS = 30.0
_LEAVE_TIMEOUT_SECONDS = 3.0
_VIDEO_QUEUE_CAPACITY = 1
_AUDIO_QUEUE_CAPACITY = 8
_AUDIO_SAMPLE_RATE = 48_000
_AUDIO_CALLBACK_INTERVAL_MS = 20
_DEFAULT_AVATAR_USER_NAME = "facemode-avatar"
_CLOSED = object()

_daily_module: Any = None
_daily_context_initialized = False


@dataclass(frozen=True, slots=True)
class DailyVideoFrame:
    """A single video frame delivered by a Daily renderer callback."""

    data: bytes
    width: int
    height: int


@dataclass(frozen=True, slots=True)
class DailyAudioChunk:
    """A PCM chunk delivered by a Daily renderer callback."""

    audio: bytes
    sample_rate: int
    num_channels: int


class DailyRoomClient:
    """Receive-only Daily ``CallClient`` wrapper for one FaceMode session.

    The client joins the room without camera or microphone inputs, tracks the
    remote participant whose ``userName`` matches the FaceMode worker identity
    (``facemode-avatar`` by default), and exposes bounded frame queues read by
    the service's consumer tasks.
    """

    def __init__(
        self,
        *,
        url: str,
        token: str,
        expected_user_name: str | None = None,
        audio_sample_rate: int = _AUDIO_SAMPLE_RATE,
    ) -> None:
        self._url = url
        self._token = token
        self._expected_user_name = expected_user_name or _DEFAULT_AVATAR_USER_NAME
        self._audio_sample_rate = audio_sample_rate
        self._video_queue: asyncio.Queue[Any] = asyncio.Queue(
            maxsize=_VIDEO_QUEUE_CAPACITY
        )
        self._audio_queue: asyncio.Queue[Any] = asyncio.Queue(
            maxsize=_AUDIO_QUEUE_CAPACITY
        )
        self._client: Any = None
        self._handler: Any = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._closed = True
        self._avatar_participant_id = ""
        self._local_participant_id = ""
        self._local_user_name = ""

    @property
    def connected(self) -> bool:
        """Return whether the Daily client is joined and not closed."""
        return self._client is not None and not self._closed

    @property
    def avatar_participant_id(self) -> str:
        """Return the matched avatar participant ID, if any."""
        return self._avatar_participant_id

    async def join(self, *, timeout: float = _JOIN_TIMEOUT_SECONDS) -> None:
        """Join the Daily room receive-only and scan current participants."""
        module = _load_daily_module()
        _initialize_daily(module)
        self._loop = asyncio.get_running_loop()
        self._closed = False
        self._handler = _build_event_handler(module, self)
        call_client_type = getattr(module, "CallClient", None)
        if call_client_type is None:
            raise FaceModeConfigurationError(
                "daily-python does not expose CallClient"
            )
        try:
            try:
                client = call_client_type(event_handler=self._handler)
            except TypeError:
                client = call_client_type(self._handler)
            self._client = client
            await _join_call_client(
                client,
                self._url,
                self._token,
                _receive_only_client_settings(),
                timeout=timeout,
            )
        except Exception:
            self._release_client()
            self._mark_closed()
            raise
        self._remember_local_participant()
        self._scan_participants()

    async def leave(self, *, timeout: float = _LEAVE_TIMEOUT_SECONDS) -> None:
        """Unregister renderers, leave the call, and release the client."""
        self._mark_closed()
        self._unregister_renderers()
        client = self._client
        self._client = None
        self._handler = None
        if client is None:
            return
        await _leave_call_client(client, timeout=timeout)
        release = getattr(client, "release", None)
        if release is not None:
            with contextlib.suppress(Exception):
                release()

    def set_expected_identity(self, user_name: str | None) -> None:
        """Update the avatar user-name filter and re-scan participants."""
        if user_name:
            self._expected_user_name = user_name
        self._scan_participants()

    async def next_video_frame(self) -> DailyVideoFrame | None:
        """Return the next video frame, or None after the client closed."""
        item = await self._video_queue.get()
        return None if item is _CLOSED else item

    async def next_audio_chunk(self) -> DailyAudioChunk | None:
        """Return the next audio chunk, or None after the client closed."""
        item = await self._audio_queue.get()
        return None if item is _CLOSED else item

    # -- EventHandler entry points (called on daily-python native threads) --

    def _event_participant_joined(self, participant: Any) -> None:
        self._post("_handle_participant_available", participant)

    def _event_participant_updated(self, participant: Any) -> None:
        self._post("_handle_participant_available", participant)

    def _event_participant_left(self, participant: Any, _reason: Any = "") -> None:
        self._post("_handle_participant_left", participant)

    def _event_call_state_updated(self, state: Any) -> None:
        self._post("_handle_call_state", state)

    def _event_error(self, message: Any) -> None:
        self._post("_handle_sdk_error", message)

    def _post(self, method_name: str, *args: Any) -> None:
        loop = self._loop
        if loop is None or self._closed:
            return
        try:
            loop.call_soon_threadsafe(getattr(self, method_name), *args)
        except RuntimeError:
            pass  # the event loop closed during teardown

    # -- Renderer callbacks (called on daily-python native threads) --

    def _event_video_frame(
        self,
        participant_id: Any,
        frame: Any,
        _video_source: Any = "camera",
    ) -> None:
        loop = self._loop
        if loop is None or self._closed:
            return
        if str(participant_id) != self._avatar_participant_id:
            return
        buffer_value = getattr(frame, "buffer", None)
        if buffer_value is None:
            buffer_value = getattr(frame, "data", None)
        if buffer_value is None and isinstance(
            frame, (bytes, bytearray, memoryview)
        ):
            buffer_value = frame
        try:
            data = bytes(buffer_value or b"")
        except Exception:
            return
        width = _optional_int(getattr(frame, "width", None))
        height = _optional_int(getattr(frame, "height", None))
        if not data or not width or not height:
            return
        record = DailyVideoFrame(data=data, width=width, height=height)
        try:
            loop.call_soon_threadsafe(self._offer, self._video_queue, record)
        except RuntimeError:
            pass

    def _event_audio_chunk(
        self,
        participant_id: Any,
        audio_data: Any,
        _audio_source: Any = "microphone",
    ) -> None:
        loop = self._loop
        if loop is None or self._closed:
            return
        if str(participant_id) != self._avatar_participant_id:
            return
        frames = getattr(audio_data, "audio_frames", None)
        if frames is None:
            frames = getattr(audio_data, "data", None)
        if frames is None and isinstance(
            audio_data, (bytes, bytearray, memoryview)
        ):
            frames = audio_data
        try:
            audio = bytes(frames or b"")
        except Exception:
            return
        if not audio:
            return
        record = DailyAudioChunk(
            audio=audio,
            sample_rate=(
                _optional_int(getattr(audio_data, "sample_rate", None))
                or self._audio_sample_rate
            ),
            num_channels=_optional_int(
                getattr(audio_data, "num_channels", None)
            )
            or 1,
        )
        try:
            loop.call_soon_threadsafe(self._offer, self._audio_queue, record)
        except RuntimeError:
            pass

    # -- asyncio-thread handlers --

    def _handle_participant_available(self, participant: Any) -> None:
        if self._closed:
            return
        if self._matches_avatar(participant):
            self._register_renderers(participant)

    def _handle_participant_left(self, participant: Any) -> None:
        participant_id = _participant_id(participant)
        if participant_id and participant_id == self._avatar_participant_id:
            logger.info("Daily avatar participant %s left", participant_id[:8])
            self._avatar_participant_id = ""

    def _handle_call_state(self, state: Any) -> None:
        if str(state).strip().lower() == "left":
            logger.warning("Daily call state changed to 'left'; closing client")
            self._mark_closed()

    def _handle_sdk_error(self, message: Any) -> None:
        logger.warning("Daily client error: %s", _safe_text(message))

    def _offer(self, queue: asyncio.Queue, item: Any) -> None:
        if queue.full():
            with contextlib.suppress(asyncio.QueueEmpty):
                queue.get_nowait()
        with contextlib.suppress(asyncio.QueueFull):
            queue.put_nowait(item)

    # -- participant discovery and renderer registration --

    def _remember_local_participant(self) -> None:
        local = self._participants_snapshot().get("local")
        if local is None:
            return
        self._local_participant_id = _participant_id(local)
        self._local_user_name = _participant_user_name(local)

    def _scan_participants(self) -> None:
        if self._closed or self._avatar_participant_id:
            return
        for key, participant in self._participants_snapshot().items():
            if key == "local":
                continue
            if self._matches_avatar(participant):
                self._register_renderers(participant)
                break

    def _matches_avatar(self, participant: Any) -> bool:
        participant_id = _participant_id(participant)
        user_name = _participant_user_name(participant)
        if participant_id and participant_id == self._local_participant_id:
            return False
        if not user_name or user_name == self._local_user_name:
            return False
        return user_name == self._expected_user_name

    def _register_renderers(self, participant: Any) -> None:
        participant_id = _participant_id(participant)
        if not participant_id or self._avatar_participant_id == participant_id:
            return
        client = self._client
        if client is None:
            return
        self._avatar_participant_id = participant_id
        self._attach_video_renderer(client, participant_id)
        self._attach_audio_renderer(client, participant_id)
        logger.info(
            "Daily avatar participant %s renderers registered",
            participant_id[:8],
        )

    def _attach_video_renderer(self, client: Any, participant_id: str) -> None:
        setter = getattr(client, "set_video_renderer", None)
        if setter is None:
            logger.warning(
                "daily-python CallClient does not expose set_video_renderer"
            )
            return
        for color_format in ("RGB", "RGBA"):
            try:
                setter(
                    participant_id,
                    self._event_video_frame,
                    video_source="camera",
                    color_format=color_format,
                )
                return
            except (TypeError, ValueError):
                continue
            except Exception as error:
                logger.warning(
                    "Daily video renderer attach failed: %s", _safe_error(error)
                )
                return
        try:
            setter(participant_id, self._event_video_frame)
        except Exception as error:
            logger.warning(
                "Daily video renderer attach failed: %s", _safe_error(error)
            )

    def _attach_audio_renderer(self, client: Any, participant_id: str) -> None:
        setter = getattr(client, "set_audio_renderer", None)
        if setter is None:
            logger.warning(
                "daily-python CallClient does not expose set_audio_renderer"
            )
            return
        try:
            setter(
                participant_id,
                self._event_audio_chunk,
                audio_source="microphone",
                sample_rate=self._audio_sample_rate,
                callback_interval_ms=_AUDIO_CALLBACK_INTERVAL_MS,
            )
        except TypeError:
            try:
                setter(participant_id, self._event_audio_chunk)
            except Exception as error:
                logger.warning(
                    "Daily audio renderer attach failed: %s",
                    _safe_error(error),
                )
        except Exception as error:
            logger.warning(
                "Daily audio renderer attach failed: %s", _safe_error(error)
            )

    def _unregister_renderers(self) -> None:
        client = self._client
        participant_id = self._avatar_participant_id
        self._avatar_participant_id = ""
        if client is None or not participant_id:
            return
        for method_name in ("set_video_renderer", "set_audio_renderer"):
            method = getattr(client, method_name, None)
            if method is None:
                continue
            with contextlib.suppress(Exception):
                method(participant_id, None)

    def _participants_snapshot(self) -> Mapping[str, Any]:
        client = self._client
        if client is None or self._closed:
            return {}
        getter = getattr(client, "participants", None)
        if getter is None:
            return {}
        try:
            participants = getter()
        except Exception:
            return {}
        return participants if isinstance(participants, Mapping) else {}

    def _mark_closed(self) -> None:
        self._closed = True
        self._offer(self._video_queue, _CLOSED)
        self._offer(self._audio_queue, _CLOSED)

    def _release_client(self) -> None:
        client = self._client
        self._client = None
        if client is None:
            return
        release = getattr(client, "release", None)
        if release is not None:
            with contextlib.suppress(Exception):
                release()


def _build_event_handler(module: Any, owner: DailyRoomClient) -> Any:
    """Build a ``daily.EventHandler`` subclass bound to the client.

    The handler class is created lazily against the imported module so this
    file stays importable without daily-python installed.
    """

    base = getattr(module, "EventHandler", object)

    class _Handler(base):  # type: ignore[misc]
        def on_participant_joined(self, participant: Any) -> None:
            owner._event_participant_joined(participant)

        def on_participant_updated(self, participant: Any) -> None:
            owner._event_participant_updated(participant)

        def on_participant_left(self, participant: Any, reason: Any = "") -> None:
            owner._event_participant_left(participant, reason)

        def on_call_state_updated(self, state: Any) -> None:
            owner._event_call_state_updated(state)

        def on_error(self, message: Any) -> None:
            owner._event_error(message)

    return _Handler()


def _receive_only_client_settings() -> dict[str, Any]:
    """Join settings that disable camera/microphone input and publishing."""
    return {
        "inputs": {
            "camera": {"isEnabled": False},
            "microphone": {"isEnabled": False},
        },
        "publishing": {
            "camera": {"isPublishing": False},
            "microphone": {"isPublishing": False},
        },
    }


async def _join_call_client(
    client: Any,
    url: str,
    token: str,
    settings: dict[str, Any],
    *,
    timeout: float,
) -> None:
    """Bridge ``CallClient.join``'s completion callback into an awaitable."""
    loop = asyncio.get_running_loop()
    completion = loop.create_future()

    def done(_result: Any = None, error: Any = None) -> None:
        if completion.done():
            return
        if error:
            loop.call_soon_threadsafe(
                completion.set_exception,
                FaceModeNotReadyError(
                    "Unable to join the Daily room: "
                    f"{_safe_error(error, token)}"
                ),
            )
        else:
            loop.call_soon_threadsafe(completion.set_result, _result)

    join = getattr(client, "join", None)
    if join is None:
        raise FaceModeConfigurationError(
            "daily-python CallClient does not expose join"
        )
    try:
        result = join(url, token, client_settings=settings, completion=done)
    except TypeError:
        result = join(url, token, settings)
        if asyncio.iscoroutine(result):
            await result
        return
    except Exception as error:
        raise FaceModeNotReadyError(
            f"Unable to join the Daily room: {_safe_error(error, token)}"
        ) from error
    if asyncio.iscoroutine(result):
        await result
    if not completion.done():
        try:
            await asyncio.wait_for(completion, timeout=timeout)
        except asyncio.TimeoutError as error:
            raise FaceModeNotReadyError(
                "Timed out joining the Daily room"
            ) from error


async def _leave_call_client(client: Any, *, timeout: float) -> None:
    """Best-effort bounded ``CallClient.leave`` bridge."""
    leave = getattr(client, "leave", None)
    if leave is None:
        return
    loop = asyncio.get_running_loop()
    completion = loop.create_future()

    def done(_error: Any = None) -> None:
        if not completion.done():
            loop.call_soon_threadsafe(completion.set_result, None)

    try:
        result = leave(completion=done)
    except TypeError:
        result = leave()
    except Exception:
        return
    if asyncio.iscoroutine(result):
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await asyncio.wait_for(result, timeout=timeout)
        return
    if not completion.done():
        with contextlib.suppress(
            asyncio.CancelledError, asyncio.TimeoutError, Exception
        ):
            await asyncio.wait_for(completion, timeout=timeout)


def _load_daily_module() -> Any:
    """Import daily-python lazily with an actionable configuration error."""
    global _daily_module
    if _daily_module is None:
        try:
            _daily_module = importlib.import_module("daily")
        except ImportError as error:
            raise FaceModeConfigurationError(
                "Daily rooms require the daily-python package; install it "
                "with: pip install pipecat-facemode[daily]"
            ) from error
    return _daily_module


def _pipecat_daily_transport_client() -> Any:
    """Return pipecat's ``DailyTransportClient`` class when importable."""
    try:
        transport_module = importlib.import_module(
            "pipecat.transports.daily.transport"
        )
    except Exception:
        return None
    return getattr(transport_module, "DailyTransportClient", None)


def _initialize_daily(module: Any) -> None:
    """Run the SDK's one-time init, tolerating prior initialization.

    daily-python allows a single global execution context per process and a
    second ``Daily.init()`` panics in the Rust layer rather than raising, so
    init is claimed through flags before the call: this module's own flag and,
    when pipecat's daily transport is importable, the ``_daily_initialized``
    flag ``DailyTransportClient`` checks before initializing itself.
    """
    global _daily_context_initialized
    if _daily_context_initialized:
        return
    pipecat_client = _pipecat_daily_transport_client()
    if pipecat_client is not None and getattr(
        pipecat_client, "_daily_initialized", False
    ):
        _daily_context_initialized = True
        return
    daily_class = getattr(module, "Daily", None)
    initializer = (
        getattr(daily_class, "init", None)
        or getattr(daily_class, "initialize", None)
        or getattr(module, "init", None)
        or getattr(module, "initialize", None)
    )
    if initializer is None:
        return
    _daily_context_initialized = True
    if pipecat_client is not None:
        try:
            pipecat_client._daily_initialized = True
        except Exception:
            pass
    try:
        initializer()
    except Exception as error:
        if isinstance(error, RuntimeError) and "already" in str(error).lower():
            return
        _daily_context_initialized = False
        if pipecat_client is not None:
            try:
                pipecat_client._daily_initialized = False
            except Exception:
                pass
        raise


def _participant_id(participant: Any) -> str:
    if isinstance(participant, Mapping):
        return str(
            participant.get("id") or participant.get("participant_id") or ""
        )
    return str(
        getattr(participant, "id", "")
        or getattr(participant, "participant_id", "")
        or ""
    )


def _participant_user_name(participant: Any) -> str:
    if isinstance(participant, Mapping):
        info = participant.get("info")
        if isinstance(info, Mapping):
            name = info.get("userName") or info.get("user_name")
            if name:
                return str(name)
        return str(
            participant.get("userName")
            or participant.get("user_name")
            or ""
        )
    info = getattr(participant, "info", None)
    if info is not None:
        name = getattr(info, "userName", None) or getattr(
            info, "user_name", None
        )
        if name:
            return str(name)
    return str(
        getattr(participant, "userName", "")
        or getattr(participant, "user_name", "")
        or ""
    )


def _optional_int(value: Any) -> int | None:
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def _safe_text(value: Any) -> str:
    return str(value)[:300]


def _safe_error(error: BaseException, *secrets: str | None) -> str:
    """Return an exception string without credential-shaped values."""
    text = str(error)
    for secret in secrets:
        if secret:
            text = text.replace(secret, "<redacted>")
    for marker in ("Bearer ", "facemode.", "aivatar."):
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
