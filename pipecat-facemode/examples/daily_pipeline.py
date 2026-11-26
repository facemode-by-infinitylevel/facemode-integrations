"""Minimal Pipecat pipeline using FaceMode as the avatar output stage on Daily.

This example uses Pipecat's Daily transport for input and output. The FaceMode
worker and this service use the customer Daily room configured by the
environment variables below. Keep all Daily tokens server-side.

Two Daily meeting tokens are involved:

- ``DAILY_WORKER_TOKEN`` is sent to FaceMode in ``room.token`` and identifies
  the worker participant. Mint it with the room name and a ``user_name`` that
  matches ``FACEMODE_AVATAR_PARTICIPANT_IDENTITY`` (default ``facemode-avatar``).
- ``DAILY_SUBSCRIBER_TOKEN`` is used by this Pipecat process to join the same
  room receive-only and read the avatar's audio/video renderers. Give it a
  different ``user_name`` (for example ``pipecat-facemode-subscriber``).

Required environment variables:
    FACEMODE_API_KEY
    FACEMODE_AVATAR_ID (optional)
    DAILY_ROOM_URL (https://<domain>.daily.co/<room>)
    DAILY_WORKER_TOKEN
    DAILY_SUBSCRIBER_TOKEN
    FACEMODE_AVATAR_PARTICIPANT_IDENTITY (optional, defaults to facemode-avatar)
    DAILY_TRANSPORT_TOKEN
    CARTESIA_API_KEY
    FACEMODE_INPUT_PROVIDER (optional: deepgram, gemini, gnani, elevenlabs,
        openai, cartesia, sarvam, or custom)

Install the optional Pipecat Daily transport, the Cartesia service, and the
Daily extras before running:

    pip install "pipecat-ai[daily,cartesia]" "pipecat-facemode[daily]"
"""

from __future__ import annotations

import asyncio
import logging
import os

from pipecat.frames.frames import EndFrame, TTSSpeakFrame
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.services.cartesia.tts import CartesiaTTSService
from pipecat.transports.daily.transport import DailyParams, DailyTransport
from pipecat.workers.runner import WorkerRunner

from pipecat_facemode import FaceModeVideoService

logging.basicConfig(level=logging.INFO)


def required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


async def main() -> None:
    transport = DailyTransport(
        room_url=required("DAILY_ROOM_URL"),
        token=required("DAILY_TRANSPORT_TOKEN"),
        bot_name="Pipecat Bot",
        params=DailyParams(
            audio_in_enabled=True,
            audio_out_enabled=False,
            video_out_enabled=False,
        ),
    )

    tts = CartesiaTTSService(
        api_key=required("CARTESIA_API_KEY"),
        settings=CartesiaTTSService.Settings(
            voice="71a7ad14-091c-4e8e-a314-022ece01c121",
        ),
    )

    facemode = FaceModeVideoService(
        api_key=required("FACEMODE_API_KEY"),
        avatar_id=os.environ.get("FACEMODE_AVATAR_ID", ""),
        api_url=os.environ.get("FACEMODE_API_URL", "https://api.facemode.io/api"),
        room={
            "type": "daily",
            "url": required("DAILY_ROOM_URL"),
            "token": required("DAILY_WORKER_TOKEN"),
        },
        subscriber_token=required("DAILY_SUBSCRIBER_TOKEN"),
        avatar_participant_identity=os.environ.get(
            "FACEMODE_AVATAR_PARTICIPANT_IDENTITY", "facemode-avatar"
        ),
        input_provider=os.environ.get("FACEMODE_INPUT_PROVIDER") or None,
    )
    # If the FaceMode WebSocket drops after startup, the service automatically
    # fetches a fresh one-time credential via the session reconnect endpoint,
    # renegotiates start/started on the new socket, and resumes without a
    # pipeline-visible failure. Intentional shutdowns never reconnect.

    # FaceMode consumes TTSAudioRawFrame and emits OutputAudioRawFrame plus an
    # output video frame. Do not put another audio output before this service or
    # the source TTS and avatar audio will both be played.
    pipeline = Pipeline(
        [
            transport.input(),
            tts,
            facemode,
            transport.output(),
        ]
    )
    worker = PipelineWorker(
        pipeline,
        params=PipelineParams(audio_out_sample_rate=24_000),
        # FaceMode session creation waits on the remote avatar worker, whose
        # cold start can exceed the default 20s start watchdog.
        start_timeout_secs=300,
    )

    @transport.event_handler("on_first_participant_joined")
    async def on_first_participant_joined(_transport, _participant) -> None:
        await worker.queue_frames(
            [TTSSpeakFrame("Hello from a Pipecat Daily pipeline connected to FaceMode.")]
        )

    @transport.event_handler("on_participant_left")
    async def on_participant_left(_transport, _participant, _reason) -> None:
        await worker.queue_frame(EndFrame())

    await WorkerRunner().run(worker)


if __name__ == "__main__":
    asyncio.run(main())
