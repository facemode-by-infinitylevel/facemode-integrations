# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.3.3] - 2026-12-24

### Fixed

- The package now installs on Python 3.10 through 3.12. The published metadata incorrectly required Python 3.13 or later even though `livekit-agents` itself supports Python 3.10 and later, so `pip install` failed with no matching distribution on older interpreters. The floor is now `>=3.10`, verified with the full test suite passing on Python 3.10, 3.11, and 3.12 against `livekit-agents` 1.9.7.
- Exception objects are no longer interpolated into log message text. Error paths now log a static message with `exc_info`, keeping server-supplied detail out of the primary log line and routing traceback formatting through the standard logging channel, matching upstream LiveKit PII-redaction logging conventions.

### Changed

- README corrections: the one-time `wsToken` lifetime is documented as about 6 minutes rather than 15, and `input_provider` now carries an explicit warning that the `deepgram` and `gemini` values switch the worker to provider-native wire parsing, which is incompatible with the canonical protocol this plugin speaks. Most users should omit `input_provider`.

## [0.3.2] - 2026-11-30

### Fixed

- Added an application-level pong watchdog that detects silent WebSocket transports, aborts the dead socket, and uses the existing bounded reconnect path. Native WebSocket pong remains insufficient because it cannot prove worker liveness through the production relay.
- Capture failures after the framework counted a playback segment now settle that segment as interrupted before re-raising, so `wait_for_playout` and later speech accounting cannot remain permanently blocked.
- Keepalive writes are bounded. A ping stuck behind a wedged transport or send lock now aborts the socket so recovery can proceed.
- Reconnect renegotiation now clears readiness for every failed attempt, waits for the fresh socket's own `started` acknowledgement, and holds the send lock through start acknowledgement and cancel replay so new speech cannot overtake the replayed cancel.
- A failed reconnect attempt now clears both readiness wakeup events, preventing a send-readiness busy loop during retry backoff.
- Fatal server errors during reconnect are terminal for the session instead of being cleared and retried while deletion is already running.
- Playback ledger entries registered by `end_utterance` are dropped when the send either fails cleanly or raises after a latched protocol error.
- Terminal sessions now schedule best-effort HTTP cleanup for authoritative fatal errors and reconnect exhaustion, while shutdown reuses the same cleanup operation.
- Fallback session deletion is now one short bounded request so local teardown is not delayed beyond job shutdown deadlines and no retry outlives the job HTTP client.

## [0.3.1] - 2026-11-29

### Fixed

- Playback completion is now reported to the framework when the server confirms the utterance drain (`utterance_ended`) instead of never being reported, so speech handles no longer hang in `wait_for_playout` and turn/interruption bookkeeping completes correctly.
- Interruptions now send `cancel_utterance` even when the framework flushes before clearing the buffer (end-then-cancel wire order), so the server discards queued audio instead of the avatar talking over the user.
- Fixed a reconnect retry loop that could busy-spin and freeze the asyncio event loop after a failed renegotiation attempt.
- After a successful reconnect, utterance state is re-declared on the fresh socket so subsequent audio stays inside the server utterance lifecycle.

## [0.3.0] - 2026-11-26

### Changed

- Version bump only - no functional changes since 0.2.1. Released in lockstep with `pipecat-facemode` 0.3.0 (shared protocol family), which adds Daily room support. LiveKit room integrations are unaffected.

## [0.2.1] - 2026-10-13

### Changed

- Version bump only - no functional changes since 0.2.0. Released in lockstep with `pipecat-facemode` 0.2.1 (shared protocol family).

## [0.2.0] - 2026-09-28

### Changed

- Package metadata for public release: `authors`, `keywords`, `classifiers`, `readme`, and `[project.urls]` (Homepage, Repository).
- `LICENSE` now contains the full Apache-2.0 text.
- No functional code changes since 0.1.0 (auto-reconnect already shipped in the published 0.1.0 wheel).

## [0.1.0] - 2026-09-09

### Added

- Initial public release.
- FaceMode avatar integration for LiveKit Agents (Python).
- Canonical WebSocket PCM ingestion protocol.
- BYOLR (Bring Your Own LiveKit Room) support.
- Automatic worker WebSocket reconnect with fresh one-time tokens.
- Apache-2.0 license.
