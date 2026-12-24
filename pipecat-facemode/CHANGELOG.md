# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.3.3] - 2026-12-24

### Fixed

- The package now installs on Python 3.11 and 3.12. The published metadata incorrectly required Python 3.13 or later even though `pipecat-ai` itself supports Python 3.11 and later, so `pip install` failed with no matching distribution on older interpreters. The floor is now `>=3.11` (Python 3.10 is impossible because `pipecat-ai` itself requires 3.11), verified with the full test suite passing on Python 3.11 and 3.12 against `pipecat-ai` 1.19.0.
- Exception objects are no longer interpolated into log message text in the WebSocket receiver error path; it now logs a static message with `exc_info`, matching the redaction-safe logging pattern already used elsewhere in the package.
- Fixed a timing-sensitive reconnect watchdog test that could fail because of machine scheduling rather than code behavior. Windows asyncio sleeps quantize to roughly 15.6 ms ticks, so the test's compressed 20/40 ms keepalive windows made the outcome timing-dependent; the compressed pong timeout is now 120 ms. Test-only change with no runtime effect.

### Changed

- README corrections: `input_provider` now carries an explicit warning that the `deepgram` and `gemini` values switch the worker to provider-native wire parsing, which is incompatible with the canonical protocol this service speaks. Most users should omit `input_provider`.

### Security

- Known audit status: `pip-audit` reports CVE-2026-137940 in `pillow` 13.0.0, a transitive dependency of `pipecat-ai` (this service never calls pillow directly). The issue is a crash-only denial of service in pillow's ImageMath divide/modulo operators when fed crafted TIFF images; pipecat does not evaluate ImageMath expressions on untrusted images in any path this service uses. pillow 13.0.0 is the latest published release, so no fixed version exists yet; fresh installs already receive the newest pillow allowed by `pipecat-ai` (`>=11.1.0,<14`) automatically.

## [0.3.2] - 2026-11-30

### Fixed

- Added an application-level pong watchdog that detects silent WebSocket transports, aborts the dead socket, and uses the existing bounded reconnect path. Native WebSocket pong remains insufficient because it cannot prove worker liveness through the production relay.
- Control sends now fail loudly if the WebSocket disappears after transport readiness is observed but before the locked write. `start_utterance` no longer clears pending cancel state as if the frame was sent.
- Keepalive writes are bounded. A ping stuck behind a wedged transport or send lock now aborts the socket so recovery can proceed.
- Terminal sessions now schedule best-effort HTTP cleanup for authoritative fatal server errors and reconnect exhaustion, while shutdown reuses the same cleanup operation.
- Fallback session deletion is now one short bounded request so teardown is not delayed beyond pipeline or job shutdown deadlines.

## [0.3.1] - 2026-11-29

### Fixed

- Fixed a critical bug where the avatar stayed permanently muted for the rest
  of the session after the first user interruption: the interruption flag was
  never reset because Start/StopInterruptionFrame do not exist in supported
  pipecat versions; interruption state now resets on the new-turn
  TTSStartedFrame/BotStartedSpeakingFrame signals.
- `cancel_utterance` is now sent on interruption even when the idle-timeout
  utterance end is mid-flush or was already sent, so the server discards queued
  audio instead of playing over the user.
- Fixed races where a stale `end_utterance` could be sent after an interruption.
- Fixed the idle utterance-end timer escaping cancellation.

## [0.3.0] - 2026-11-26

### Added

- Daily room support (`room.type: "daily"`). `FaceModeVideoService` now accepts a
  `DailyRoom` model or a `{"type": "daily", "url", "token"}` mapping next to the
  existing LiveKit room, sends the Daily room object to `POST /api/sessions`,
  joins the customer Daily room with a receive-only `daily-python` `CallClient`,
  matches the FaceMode worker participant by its `userName`
  (`avatar_participant_identity`, default `facemode-avatar`), and converts the
  worker's camera and microphone renderer callbacks into the same Pipecat
  `OutputAudioRawFrame` and image output frames used on the LiveKit path.
- `pipecat_facemode.daily_client.DailyRoomClient`: bridges the callback-based
  Daily `join`/`leave` API into awaitables, marshals native-thread renderer and
  event callbacks into the asyncio loop, keeps bounded video (1) and audio (8)
  frame queues with drop-oldest backpressure, and tears down through a bounded
  `leave()`/`release()` pair.
- `subscriber_token` service argument as the transport-neutral subscriber
  credential for either room type; `livekit_subscriber_token` remains as a
  LiveKit-only alias.
- New public exports: `DailyRoom`, `Room`, `parse_room`.
- Optional dependency extra `pipecat-facemode[daily]` (`daily-python>=0.31,<1`),
  imported lazily so LiveKit-only installs never load the native Daily wheel.
  Configuring a Daily room without it raises `FaceModeConfigurationError` with
  install instructions.
- `examples/daily_pipeline.py` showing a Pipecat `DailyTransport` pipeline and
  the two meeting tokens (worker versus subscriber) involved.
- `test/test_daily.py` covering room models, the fake-SDK client lifecycle,
  participant matching, renderer callback marshalling, bounded queues,
  teardown, and the session/reconnect payload contract for Daily rooms.

### Changed

- `SessionRequest` no longer sends `livekit_room_id` for Daily rooms; a room
  name passed for a Daily session folds into the room object's `name` field.
- `room_name` remains required only for LiveKit sessions; Daily rooms are
  identified by their URL and default to a backend-generated session name.

### Fixed

- TTS audio is no longer forwarded as one WebSocket binary per `TTSAudioRawFrame`.
  Burst-shaped providers (for example Pipecat 1.12's `ElevenLabsTTSService`,
  which emits a whole multi-second utterance in a single frame) exceeded the
  FaceMode worker's per-message audio bound (~500ms of PCM), and the session
  was killed with `INVALID_FORMAT`. Outbound PCM is now sliced into <=100ms
  chunks and paced near realtime by a background drain task; `process_frame`
  only enqueues, so interruptions stay responsive mid-burst. `end_utterance`
  flushes the queue (10s cap) so the end marker cannot overtake queued audio,
  and interruption, cancel, and shutdown purge it.
- Daily double-initialization crash: when Pipecat's own `DailyTransport` is in
  use, the plugin called `Daily.init()` a second time, which aborts the process
  with a native Rust panic (`Execution context already exists!`) in
  daily-python 0.38 instead of raising a catchable error. The plugin now shares
  Pipecat's `DailyTransportClient._daily_initialized` flag plus its own module
  flag, rolls both back when initialization fails, and tolerates the "already
  initialized" `RuntimeError` raised by older SDK versions.
- `POST /api/sessions` returning HTTP 429 (the account's concurrent-session
  slot still draining from a previous session) is now retried within a 30
  second budget (2s initial backoff, x1.5, capped at 8s) instead of failing
  the pipeline instantly.

## [0.2.1] - 2026-10-13

### Fixed

- Bounded teardown: every wait inside shutdown is now time-limited so an `EndFrame` or `CancelFrame` can never stall the pipeline forever. `end_utterance`/`end_session` still go out first (5s bound), then background-task joins (3s), track-stream closes (2s each), the WebSocket close (2s), and `room.disconnect()` (3s). Straggler tasks are logged and abandoned, with one last 3s drain window after the room disconnects. The lifecycle lock acquire is also bounded (10s) and the stop flags are set before acquiring it.
- Added stage-level teardown logging (`signaling end session`, `cancelling background tasks`, `closing track streams`, `disconnecting room`, `teardown complete`) so hangs are visible in logs.
- `examples/basic_pipeline.py`: `PipelineWorker(start_timeout_secs=300)` so the StartFrame watchdog does not kill the pipeline while a cold FaceMode worker is still starting.

### Notes

- Pipelines that queue `EndFrame` on participant disconnect with a TTS adapter that enables `pause_frame_processing` (Pipecat's ElevenLabs and Deepgram services default it on; Cartesia does not) should call `tts.resume_processing_frames()` before queueing the frame. The latched pause waits for a `BotStoppedSpeakingFrame` that may never arrive after the subscriber leaves, which would trap the `EndFrame` upstream of `FaceModeVideoService`. This is upstream Pipecat behavior, not something this plugin can change.

## [0.2.0] - 2026-09-28

### Changed

- Package metadata for public release: `authors`, `keywords`, `classifiers`, and `[project.urls]` (Homepage, Repository).
- `LICENSE` now contains the full Apache-2.0 text.
- No functional code changes since 0.1.0 (auto-reconnect already shipped in the published 0.1.0 wheel).

## [0.1.0] - 2026-09-09

### Added

- Initial public release.
- FaceMode avatar integration for Pipecat pipelines (FaceModeVideoService FrameProcessor).
- Canonical WebSocket PCM ingestion protocol.
- BYOLR (Bring Your Own LiveKit Room) support.
- Automatic worker WebSocket reconnect with fresh one-time tokens.
- Apache-2.0 license.