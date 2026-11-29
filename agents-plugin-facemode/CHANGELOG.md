# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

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
