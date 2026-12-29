# facemode-integrations

[![CI](https://github.com/facemode-by-infinitylevel/facemode-integrations/actions/workflows/ci.yml/badge.svg)](https://github.com/facemode-by-infinitylevel/facemode-integrations/actions/workflows/ci.yml)
[![Framework Betas](https://github.com/facemode-by-infinitylevel/facemode-integrations/actions/workflows/framework-betas.yml/badge.svg)](https://github.com/facemode-by-infinitylevel/facemode-integrations/actions/workflows/framework-betas.yml)

Official integration plugins for [FaceMode](https://facemode.io) - real-time AI avatar video for voice agents.

## Packages

| Package | Registry | Install | Description |
| ------- | -------- | ------- | ----------- |
| `@facemode/agents-plugin-facemode` | npm | `npm install @facemode/agents-plugin-facemode` | FaceMode avatar output for LiveKit Agents JavaScript apps. |
| `livekit-plugins-facemode` | PyPI | `pip install livekit-plugins-facemode` | FaceMode avatar output for LiveKit Agents Python apps. |
| `pipecat-facemode` | PyPI | `pip install pipecat-facemode` | FaceMode avatar output as a Pipecat `FrameProcessor` (`FaceModeVideoService`). LiveKit and Daily rooms. |

## How it works

- The plugin creates a FaceMode session via `POST /api/sessions` with a server-side LiveKit or Daily room object.
- It connects to the FaceMode worker over WebSocket using a one-time `facemode.<wsToken>` subprotocol.
- Your app streams canonical 16-bit PCM TTS audio to the worker.
- The worker publishes avatar audio/video into your room (bring your own LiveKit or Daily room). Daily rooms are currently supported by `pipecat-facemode` only; the LiveKit Agents plugins are LiveKit-native.
- WebSocket reconnects are handled automatically.

## Documentation

- [agents-plugin-facemode](agents-plugin-facemode/README.md)
- [livekit-plugins-facemode](livekit-plugins-facemode/README.md)
- [pipecat-facemode](pipecat-facemode/README.md)
- [facemode.io](https://facemode.io)

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

Apache-2.0 - see [LICENSE](LICENSE).
