# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.3.3] - 2026-12-24

### Fixed

- Updated the direct `ws` dependency from 8.22.0 to 8.23.4, resolving the high-severity advisory GHSA-37g9-w4hg-h9qr (memory exhaustion via unbounded automatic pong responses). `ws` is the runtime WebSocket client this plugin uses for the FaceMode ingestion connection.

### Changed

- README/example corrections: the one-time `wsToken` lifetime is documented as about 6 minutes rather than 15, and `inputProvider` documentation now warns that the `deepgram` and `gemini` values switch the worker to provider-native wire parsing, which is incompatible with the canonical protocol this plugin speaks. The basic-agent example no longer sets `inputProvider`. No other functional or runtime changes; released in lockstep with `livekit-plugins-facemode` 0.3.3 and `pipecat-facemode` 0.3.3 (shared protocol family), which fix incorrect Python version floors that blocked installation on Python 3.10-3.12.

### Security

- Known audit status: `npm audit` reports 2 moderate-severity findings in `glob`/`minimatch`, transitive dependencies of `@livekit/agents` reached only through the throws-transformer build-time tooling rather than runtime session or media handling. They cannot be fixed without a breaking change to the `@livekit/agents` dependency chain, so they are documented rather than fixed in this patch release.

## [0.3.2] - 2026-11-30

### Fixed

- Added an application-level pong watchdog that detects silent WebSocket transports, aborts the dead socket, and uses the existing bounded reconnect path. Native WebSocket pong remains insufficient because it cannot prove worker liveness through the production relay.
- Pre-negotiation sockets that stay silent before the first audio format is known are now expired conservatively and replaced on first speech instead of becoming permanently unusable.
- Startup cancellation now closes half-started sessions reliably, keeps the created session id available for rollback deletion, handles aborted WebSocket handshakes without unhandled errors, and no longer treats a close before the first start as final cleanup.
- Session creation is no longer aborted in a way that can lose the returned id after the server has already created a billable worker. Cancellation is handled after the bounded creation response so rollback can delete the session.
- Audio frames and control frames are now tied to the WebSocket generation that accepted them. Reconnect negotiation, utterance redeclaration, cancel replay, and retry acknowledgement handling are ordered so undeclared or stale audio is not sent on a replacement socket.
- Interrupted in-flight captures now observe `clearBuffer` even when the interruption happens while the capture is waiting in negotiation or reconnect. The framework segment is settled exactly once and audio from the interrupted reply is not sent late.
- Failed capture or end sends now settle their framework playback segments instead of leaving `waitForPlayout` blocked.
- Interrupted playback reports elapsed playback time bounded by the submitted duration, while confirmed `utterance_ended` completion still reports full duration.
- Terminal session cleanup is tracked as a promise and awaited by shutdown or rollback instead of being fire-and-forget.
- Avatar video readiness now requires the configured or server-provided avatar participant identity, so another participant's camera cannot satisfy worker readiness.
- Room name and avatar identity fallbacks now work before the LiveKit room is connected, including nested room metadata returned by the API.

### Security

- Known audit status: `npm audit` reports 4 moderate-severity findings in `glob`/`minimatch`, transitive dependencies of `@livekit/agents`. The vulnerable code is reached through the throws-transformer build-time tooling rather than runtime session or media handling, and the only automated fix requires a breaking major downgrade of `@livekit/agents`, so the findings are documented rather than fixed in this patch release.

## [0.3.1] - 2026-11-29

### Fixed

- Playback completion is now reported when the server confirms the utterance drain instead of immediately at flush time with a zero playback position, so speech handles stay interruptible while server-side audio plays out.
- Interruptions now send `cancel_utterance` in end-then-cancel wire order even when the framework flushes before clearing the buffer, so the server discards queued audio instead of the avatar talking over the user.
- Interrupted playback is now settled exactly once across cancel, reconnect, session end, and stop paths.
- After a successful reconnect, utterance state is re-declared on the fresh socket so subsequent audio stays inside the server utterance lifecycle.
- Known audit status: `npm audit` reports 4 moderate-severity findings in `glob`/`minimatch`, transitive dependencies of the `@livekit/agents` development dependency. They are not part of the plugin runtime path, and the only automated fix requires a breaking major upgrade of `@livekit/agents`, so they are documented rather than fixed in this patch release.

## [0.3.0] - 2026-11-26

### Changed

- Version bump only - no functional changes since 0.2.1. Released in lockstep with `pipecat-facemode` 0.3.0 (shared protocol family), which adds Daily room support. LiveKit room integrations are unaffected.

### Security

- `npm audit fix` applied: `zod` resolved to 4.6.7, fixing the high-severity memory-exhaustion advisory (GHSA-mrhx-c7xc-m3w5).
- Known remaining findings: 4 moderate advisories in the transitive `@livekit/agents` -> `@livekit/throws-transformer` -> `glob`/`minimatch` chain (GHSA-3g3m-2fjr-6pw4, GHSA-g3hv-75wg-m249). No fixed upstream release exists: `@livekit/throws-transformer` 0.1.8 caps `glob` at `^13` and every `glob` 9.0.0-14.0.1 release is affected, including the latest `@livekit/agents` 1.11.0 chain. The vulnerable code is only reached through the throws-transformer build-time CLI with attacker-controlled glob patterns, not runtime session or media handling. `npm audit fix --force` is rejected because it downgrades `@livekit/agents` to 1.2.0 (breaking).

## [0.2.1] - 2026-10-13

### Changed

- `@livekit/agents` 1.9.1 -> 1.9.2, `@types/node` 26.6.3 -> 26.6.5, `@types/ws` 8.18.1 -> 8.18.2. No functional plugin changes since 0.2.0. Released in lockstep with `pipecat-facemode` 0.2.1 (shared protocol family).

### Security

- `npm audit fix` applied: resolved `brace-expansion` (high) and `fast-copy` (moderate) advisories in the dependency tree.
- `sharp` pinned to 0.35.5 via an npm `overrides` entry on `@livekit/agents`, resolving the `sharp <0.35.5` librsvg advisory (GHSA-wq5f-xc86-pv6w) without downgrading `@livekit/agents`. `npm audit` now reports 0 vulnerabilities.

## [0.2.0] - 2026-09-28

### Added

- Automatic worker WebSocket reconnect: on transport drop after `started`, the plugin fetches a fresh one-time `wsToken`, opens a new socket, re-sends `start`, and resumes (max 2 attempts, single-flight, sends during the gap delivered once on the new socket).

### Changed

- Package metadata for public release: `license`, `repository`, `homepage`, `keywords`, `author`, `publishConfig.access: public`.
- `LICENSE` now contains the full Apache-2.0 text.

## [0.1.0] - 2026-09-09

### Added

- Initial public release.
- FaceMode avatar integration for LiveKit Agents (JavaScript).
- Canonical WebSocket PCM ingestion protocol.
- BYOLR (Bring Your Own LiveKit Room) support.
- Automatic worker WebSocket reconnect with fresh one-time tokens.
- Apache-2.0 license.
