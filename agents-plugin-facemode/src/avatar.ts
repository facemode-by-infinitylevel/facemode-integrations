import { log, voice } from '@livekit/agents';
import { RoomEvent, TrackKind } from '@livekit/rtc-node';
import type { AudioFrame, RemoteParticipant, RemoteTrack, RemoteTrackPublication, Room } from '@livekit/rtc-node';
import { performance } from 'node:perf_hooks';
import WebSocket from 'ws';
import { FaceModeApiError, FaceModeProtocolError } from './exceptions.js';
import {
  parseSessionDetails,
  type LiveKitRoom,
  type SessionDetails,
  type SessionInputProvider,
  type SessionRequest,
} from './models.js';

export type StartOptions = {
  room: LiveKitRoom;
};

const MIN_INPUT_SAMPLE_RATE = 8000;
const MAX_INPUT_SAMPLE_RATE = 48000;
export const INGESTION_READY_TIMEOUT_MS = 240000;
export const WS_HANDSHAKE_TIMEOUT_MS = 240000;
const RECONNECT_WS_HANDSHAKE_TIMEOUT_MS = 15000;
const API_REQUEST_TIMEOUT_MS = 30000;
const INGESTION_INITIAL_RETRY_MS = 250;
const INGESTION_MAX_RETRY_MS = 2000;
const APPLICATION_KEEPALIVE_MS = 15000;
const APPLICATION_PONG_TIMEOUT_MS = 2 * APPLICATION_KEEPALIVE_MS;
const END_ACK_TIMEOUT_MS = 3000;
const PROTOCOL_RESPONSE_TIMEOUT_MS = 15000;
const RECONNECT_MAX_ATTEMPTS = 2;
const RECONNECT_BACKOFF_MS = 500;
const PREFERRED_SAMPLE_RATES = new Set([
  8000, 11025, 12000, 16000, 22050, 24000, 32000, 44100, 48000,
]);
const SUPPORTED_INPUT_PROVIDERS = new Set<SessionInputProvider>([
  'deepgram', 'gemini', 'gnani', 'elevenlabs', 'openai', 'cartesia', 'sarvam', 'custom',
]);

function safeErrorType(error: unknown): string {
  return error instanceof Error && ['AbortError', 'TimeoutError', 'TypeError'].includes(error.name)
    ? error.name
    : 'Error';
}

type ProtocolStarted = {
  resolve: () => void;
  reject: (error: Error) => void;
  promise: Promise<void>;
  sent?: boolean;
  socket?: WebSocket;
};

type ReconnectAttempt = {
  socket: WebSocket;
  closed: ProtocolStarted;
  closeCode?: number;
};

type InputFormat = {
  sampleRate: number;
  channels: number;
};

type AudioOutputSlot = {
  audio: voice.AudioOutput | null;
};

function deferred(): ProtocolStarted {
  let resolvePromise!: () => void;
  let rejectPromise!: (error: Error) => void;
  const promise = new Promise<void>((resolve, reject) => {
    resolvePromise = resolve;
    rejectPromise = reject;
  });
  promise.catch(() => undefined);
  return { resolve: resolvePromise, reject: rejectPromise, promise };
}

class FaceModeAudioOutput extends voice.AudioOutput {
  private readonly owner: AvatarSession;
  utteranceStarted = false;

  get _playbackStartIsEstimated(): boolean {
    return true;
  }
  private utteranceGeneration: number | null = null;
  private segmentDuration = 0;
  private segmentStartedAt: number | null = null;
  private endPromise: Promise<void> | null = null;
  private interruptionEpoch = 0;
  private captureFinishReported = false;

  constructor(owner: AvatarSession) {
    super(undefined, undefined, { pause: false });
    this.owner = owner;
  }

  override async captureFrame(frame: AudioFrame): Promise<void> {
    const captureEpoch = this.interruptionEpoch;
    const segmentsBefore = this.capturedPlayoutSegments;
    await super.captureFrame(frame);
    if (this.capturedPlayoutSegments !== segmentsBefore) this.captureFinishReported = false;
    const settleInterruptedCapture = (): void => {
      const position = this.utteranceStarted ? this.interruptedPosition() : 0;
      const cancelSequence = this.owner.nextSequence();
      this.utteranceStarted = false;
      this.utteranceGeneration = null;
      this.endPromise = null;
      this.finishInterruptedCapture(position);
      void this.owner.sendCancelUtterance(cancelSequence).catch(() => undefined);
    };
    try {
      let durationAccounted = false;
      for (let attempt = 0; attempt < 3; attempt++) {
        await this.owner.ensureProtocolStarted(frame.sampleRate, frame.channels);
        if (this.interruptionEpoch !== captureEpoch) {
          settleInterruptedCapture();
          return;
        }
        const generation = this.owner.getSocketGeneration();
        if (!this.utteranceStarted || this.utteranceGeneration !== generation) {
          if (!this.utteranceStarted && this.endPromise) {
            const previousEnd = this.endPromise;
            this.endPromise = null;
            await previousEnd.catch(() => undefined);
          }
          const startGeneration = await this.owner.sendControl(
            'start_utterance',
            this.owner.nextSequence(),
            generation,
          );
          if (startGeneration === null) continue;
          if (!this.utteranceStarted) {
            this.segmentDuration = 0;
            this.segmentStartedAt = performance.now();
            this.onPlaybackStarted(Date.now());
          }
          this.utteranceStarted = true;
          this.utteranceGeneration = startGeneration;
        }
        if (this.interruptionEpoch !== captureEpoch) {
          settleInterruptedCapture();
          return;
        }
        if (!durationAccounted) {
          this.segmentDuration += frameDurationSeconds(frame);
          durationAccounted = true;
        }
        const audioGeneration = await this.owner.sendAudioFrame(frame, this.utteranceGeneration ?? undefined);
        if (audioGeneration === null) continue;
        if (audioGeneration === this.utteranceGeneration) return;
      }
      throw new FaceModeProtocolError('FaceMode audio could not be sent on a stable WebSocket');
    } catch (error) {
      const wasStreaming = this.utteranceStarted;
      const position = wasStreaming ? this.interruptedPosition() : 0;
      const cancelSequence = wasStreaming ? this.owner.nextSequence() : null;
      this.utteranceStarted = false;
      this.utteranceGeneration = null;
      this.endPromise = null;
      // The framework counts the segment before this method can reject. Settle
      // that counted segment and explicitly abandon the open capture state so a
      // later frame starts a fresh segment instead of joining the rejected one.
      this.finishInterruptedCapture(position);
      if (typeof cancelSequence === 'number') {
        void this.owner.sendCancelUtterance(cancelSequence).catch(() => undefined);
      }
      throw error;
    }
  }

  override flush(): void {
    super.flush();
    if (!this.utteranceStarted) return;
    this.utteranceStarted = false;
    if (this.utteranceGeneration !== this.owner.getSocketGeneration()) {
      this.utteranceGeneration = null;
      this.finishInterruptedCapture(this.interruptedPosition());
      return;
    }
    const endGeneration = this.utteranceGeneration;
    this.utteranceGeneration = null;
    const sequence = this.owner.nextSequence();
    this.owner.registerPendingPlayback(sequence, this.segmentDuration, this.segmentStartedAt);
    // Playback is reported only when the server confirms the drain through
    // utterance_ended: audio is forwarded faster than realtime, so the speech
    // handle must stay interruptible while the server-side queue plays out.
    this.endPromise = this.owner.sendEndUtterance(sequence, endGeneration).then((sent) => {
      if (!sent) this.owner.dropPendingPlayback(sequence);
    }).catch(() => {
      this.owner.dropPendingPlayback(sequence);
    });
  }

  interruptOpenSegment(): void {
    super.flush();
    this.interruptionEpoch += 1;
    if (!this.utteranceStarted) return;
    const position = this.interruptedPosition();
    this.utteranceStarted = false;
    this.utteranceGeneration = null;
    this.endPromise = null;
    this.finishInterruptedCapture(position);
  }

  override clearBuffer(): void {
    super.flush();
    this.interruptionEpoch += 1;
    // The framework flushes before clearing, so an interrupted utterance
    // usually already sent end_utterance. The server-side queue is still
    // draining at that point and must be told to discard it; the cancel is
    // chained after the end send so the wire order stays end-then-cancel.
    const streaming = this.utteranceStarted;
    const hasUnconfirmedEnd = this.owner.hasPendingPlayback();
    const position = this.interruptedPosition();
    const endPromise = this.endPromise;
    this.utteranceStarted = false;
    this.utteranceGeneration = null;
    this.endPromise = null;
    if (!streaming && !hasUnconfirmedEnd) return;
    const sequence = this.owner.nextSequence();
    void (async () => {
      if (endPromise) await endPromise.catch(() => undefined);
      // A server-side cancel wipes every queued speech/end marker, so each
      // unconfirmed end settles here as interrupted; its own utterance_ended
      // can never arrive. The cancel control frame itself is not a captured
      // segment and gets no ledger entry - its confirmation is ignored.
      this.owner.settleUnconfirmedPlayback();
      if (streaming) {
        this.finishInterruptedCapture(position);
      }
      await this.owner.sendCancelUtterance(sequence);
    })().catch(() => undefined);
  }

  private finishInterruptedCapture(position: number): void {
    if (!this.captureFinishReported) {
      this.captureFinishReported = true;
      this.onPlaybackFinished({ playbackPosition: position, interrupted: true });
    }
    this.abandonOpenSegment();
  }

  private interruptedPosition(): number {
    if (this.segmentStartedAt === null) return 0;
    const elapsed = (performance.now() - this.segmentStartedAt) / 1000;
    return Math.max(0, Math.min(this.segmentDuration, elapsed));
  }
}

export class AvatarSession extends voice.AvatarSession {
  readonly avatarId: string;
  readonly apiKey: string;
  readonly apiUrl: string;
  readonly inputProvider: SessionInputProvider | undefined;
  avatarParticipantIdentity: string;
  readonly avatarParticipantName: string;
  private readonly avatarParticipantIdentityExplicit: boolean;

  private room: Room | null = null;
  private session: SessionDetails | null = null;
  private websocket: WebSocket | null = null;
  private protocolStarted: ProtocolStarted | null = null;
  private sessionEnded: ProtocolStarted | null = null;
  private protocolStartedAck = false;
  private protocolError: Error | null = null;
  private avatarVideoPromise: Promise<void> | null = null;
  private avatarVideoResolve: (() => void) | null = null;
  private roomVideoListener: ((track: RemoteTrack, publication: RemoteTrackPublication, participant: RemoteParticipant) => void) | null = null;
  private roomVideoEmitter: Room | null = null;
  private keepaliveTimer: NodeJS.Timeout | null = null;
  private protocolResponseTimeoutMs = PROTOCOL_RESPONSE_TIMEOUT_MS;
  private lastPongAt: number | null = null;
  private inputFormat: InputFormat | null = null;
  private outputSlot: AudioOutputSlot | null = null;
  private sessionLogMarker: string | null = null;
  private sequence = 0;
  private stopped = false;
  private sessionTerminated = false;
  private reconnectPromise: Promise<void> | null = null;
  private preNegotiationTimer: NodeJS.Timeout | null = null;
  private socketGeneration = 0;
  private startupAbortController: AbortController | null = null;
  private reconnectAttempt: ReconnectAttempt | null = null;
  private stopPromise: Promise<void> | null = null;
  private startedOnce = false;
  private pendingCancelSequence: number | null = null;
  private sessionCleanupPromise: Promise<void> | null = null;
  private pendingPlayback = new Map<number, { position: number; startedAt: number | null }>();
  private playbackOutput: FaceModeAudioOutput | null = null;

  constructor(options: {
    apiKey: string;
    avatarId?: string;
    apiUrl?: string;
    avatarParticipantIdentity?: string;
    avatarParticipantName?: string;
    inputProvider?: SessionInputProvider;
  }) {
    super();
    if (!options.apiKey) throw new Error('apiKey is required');
    if (options.inputProvider !== undefined && !SUPPORTED_INPUT_PROVIDERS.has(options.inputProvider)) {
      throw new Error('inputProvider must be one of: cartesia, custom, deepgram, elevenlabs, gemini, gnani, openai, sarvam');
    }
    this.apiKey = options.apiKey;
    this.avatarId = options.avatarId ?? '';
    this.apiUrl = (options.apiUrl ?? 'https://api.facemode.io/api').replace(/\/+$/, '');
    this.avatarParticipantIdentityExplicit = options.avatarParticipantIdentity !== undefined;
    this.avatarParticipantIdentity = options.avatarParticipantIdentity ?? 'facemode-avatar';
    this.avatarParticipantName = options.avatarParticipantName ?? 'FaceMode Avatar';
    this.inputProvider = options.inputProvider;
  }

  get avatarIdentity(): string {
    return this.avatarParticipantIdentity;
  }

  get provider(): string {
    return 'facemode';
  }

  get sessionId(): string | null {
    return this.session?.sessionId ?? null;
  }

  async start(agentSession: voice.AgentSession, room: Room, options?: StartOptions): Promise<void> {
    const roomConfig = normalizeLiveKitRoom(options?.room);
    const roomName = roomConfig.name || room.name || tokenRoomHint(roomConfig.token);
    if (!roomName) throw new FaceModeApiError('the exact LiveKit room name is required');
    if (this.startedOnce) throw new Error('AvatarSession.start() called twice; create a new AvatarSession.');
    this.startedOnce = true;
    if (!this.avatarParticipantIdentityExplicit) {
      const tokenIdentity = tokenIdentityHint(roomConfig.token);
      if (tokenIdentity) this.avatarParticipantIdentity = tokenIdentity;
    }

    const startupAbortController = new AbortController();
    this.startupAbortController = startupAbortController;
    const startupSignal = startupAbortController.signal;
    let startupSessionId: string | null = null;
    let baseStarted = false;
    try {
      await super.start(agentSession, room);
      baseStarted = true;
      this.room = room;
      this.stopped = false;
      this.sessionTerminated = false;
      this.sequence = 0;
      this.protocolStartedAck = false;
      this.protocolError = null;
      this.inputFormat = null;
      this.session = await this.createSession(roomConfig, roomName);
      startupSessionId = this.session.sessionId;
      this.throwIfStartupCancelled(startupSignal);
      this.session = await this.waitForIngestion(this.session, startupSignal);
      this.throwIfStartupCancelled(startupSignal);
      this.sessionLogMarker = sanitizeSessionMarker(this.session.sessionId);
      if (!this.avatarParticipantIdentityExplicit && this.session.avatarParticipantIdentity) {
        this.avatarParticipantIdentity = this.session.avatarParticipantIdentity;
      }
      this.protocolStarted = deferred();
      this.sessionEnded = deferred();
      this.websocket = await this.connectWebSocket(
        this.session.ingestion.url!,
        this.session.ingestion.wsToken!,
        this.session.ingestion.headers,
        startupSignal,
      );
      this.throwIfStartupCancelled(startupSignal);
      this.schedulePreNegotiationExpiry(this.websocket);
      if (this.protocolStarted) this.protocolStarted.socket = this.websocket;
      this.bindWebSocketEvents(this.websocket);
      await this.negotiateConfiguredTts(agentSession);
      this.throwIfStartupCancelled(startupSignal);

      const output = (agentSession as unknown as { output?: AudioOutputSlot }).output;
      if (!output) {
        throw new FaceModeProtocolError('LiveKit AgentSession does not expose an output');
      }
      this.outputSlot = output;
      this.playbackOutput = new FaceModeAudioOutput(this);
      output.audio = this.playbackOutput;
      this.avatarVideoPromise = new Promise<void>((resolve) => {
        this.avatarVideoResolve = resolve;
      });
      this.bindRoomVideoEvents(room);
      if (this.hasRemoteVideoTrack(room)) this.avatarVideoResolve?.();
      if (this.startupAbortController === startupAbortController) this.startupAbortController = null;
      log().info({ session: this.sessionLogMarker }, 'FaceMode avatar session started');
    } catch (error) {
      if (this.startupAbortController === startupAbortController) this.startupAbortController = null;
      await this.rollbackStart(baseStarted, startupSessionId);
      if (startupSignal.aborted) throw new FaceModeProtocolError('FaceMode avatar startup was cancelled');
      throw error;
    }
  }

  async waitForJoin({ timeout = 30000 }: { timeout?: number | null } = {}): Promise<void> {
    if (!this.avatarVideoPromise) return;
    if (timeout === null) {
      await this.avatarVideoPromise;
      return;
    }
    let timer: NodeJS.Timeout | undefined;
    try {
      await Promise.race([
        this.avatarVideoPromise,
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => reject(new FaceModeProtocolError('Timed out waiting for FaceMode avatar video track')), timeout);
        }),
      ]);
    } finally {
      if (timer) clearTimeout(timer);
    }
  }

  async stop(): Promise<void> {
    if (!this.startedOnce) return;
    if (!this.stopPromise) this.stopPromise = this.performStop();
    return this.stopPromise;
  }

  private async performStop(): Promise<void> {
    if (this.stopped) return;
    this.stopped = true;
    this.startupAbortController?.abort();
    this.playbackOutput?.interruptOpenSegment();
    this.settleUnconfirmedPlayback();
    this.stopApplicationKeepalive();
    const session = this.session;
    let gracefulEndAcknowledged = this.sessionTerminated;
    const socket = this.websocket;
    const ended = this.sessionEnded?.promise;
    if (socket?.readyState === WebSocket.OPEN && this.protocolStartedAck && session) {
      try {
        await this.sendControl('end_session', this.nextSequence());
        if (ended) {
          await waitWithTimeout(ended, END_ACK_TIMEOUT_MS, 'Timed out waiting for FaceMode session end acknowledgement');
          gracefulEndAcknowledged = true;
        }
      } catch (error) {
        log().warn(
          { session: this.sessionLogMarker, errorType: safeErrorType(error) },
          'FaceMode session shutdown acknowledgement was not received',
        );
      }
    }
    if (session && !gracefulEndAcknowledged) {
      await this.requestSessionCleanupOnce(session.sessionId);
    }
    if (socket) {
      this.teardownSocket(socket);
      if (this.websocket === socket) this.websocket = null;
    }
    const reconnectAttempt = this.reconnectAttempt;
    if (reconnectAttempt) {
      this.teardownSocket(reconnectAttempt.socket);
      reconnectAttempt.closed.resolve();
    }
    this.reconnectAttempt = null;
    this.resetRuntimeState();
    await super.aclose();
  }

  async aclose(): Promise<void> {
    await this.stop();
  }

  async ensureProtocolStarted(sampleRate: number, channels: number): Promise<void> {
    const pendingReconnect = this.reconnectPromise;
    if (pendingReconnect && !this.stopped && !this.sessionTerminated) {
      await pendingReconnect;
    }
    if (this.protocolError) throw this.protocolError;

    const inputFormat = validateInputFormat(sampleRate, channels);
    if (
      this.inputFormat
      && (this.inputFormat.sampleRate !== inputFormat.sampleRate || this.inputFormat.channels !== inputFormat.channels)
    ) {
      throw new FaceModeProtocolError(
        `LiveKit TTS audio format changed after negotiation: expected ${this.inputFormat.sampleRate}Hz/${this.inputFormat.channels}ch, received ${inputFormat.sampleRate}Hz/${inputFormat.channels}ch`,
      );
    }
    this.inputFormat ??= inputFormat;

    let socket = this.websocket;
    if (!socket || socket.readyState !== WebSocket.OPEN) {
      await this.reconnect();
      if (this.protocolError) throw this.protocolError;
      if (this.protocolStartedAck) return;
      socket = this.websocket;
    }
    if (!socket || socket.readyState !== WebSocket.OPEN || !this.session || !this.protocolStarted) {
      throw new FaceModeProtocolError('FaceMode WebSocket is not connected');
    }

    const pending = this.protocolStarted;
    if (pending.sent) {
      await pending.promise;
      if (this.protocolError) throw this.protocolError;
      return;
    }

    pending.sent = true;
    try {
      socket.send(this.buildStartMessage());
      await waitWithTimeout(pending.promise, this.protocolResponseTimeoutMs ?? PROTOCOL_RESPONSE_TIMEOUT_MS, 'FaceMode protocol negotiation timed out');
    } catch (error) {
      if (this.protocolError) throw this.protocolError;
      // A silent or dropped socket before started is a transport failure, not
      // a protocol failure. The reconnect path mints fresh credentials, starts
      // the replacement socket with the now-known format, and applies the
      // normal bounded retry policy.
      this.teardownSocket(socket);
      if (this.websocket === socket) this.websocket = null;
      await this.reconnect();
      if (this.protocolError) throw this.protocolError;
      if (this.protocolStartedAck) return;
      throw error instanceof Error ? error : new FaceModeProtocolError(String(error));
    }
    if (this.protocolError) throw this.protocolError;
    if (!this.protocolStartedAck) {
      throw new FaceModeProtocolError('FaceMode protocol negotiation did not start');
    }
  }

  async sendAudioFrame(frame: AudioFrame, expectedGeneration?: number): Promise<number | null> {
    if (!this.inputFormat) {
      throw new FaceModeProtocolError('FaceMode audio was sent before protocol negotiation');
    }
    if (
      frame.sampleRate !== this.inputFormat.sampleRate
      || frame.channels !== this.inputFormat.channels
    ) {
      throw new FaceModeProtocolError(
        `LiveKit TTS audio format changed after negotiation: expected ${this.inputFormat.sampleRate}Hz/${this.inputFormat.channels}ch, received ${frame.sampleRate}Hz/${frame.channels}ch`,
      );
    }
    const data = frame.data;
    const buffer = Buffer.from(data.buffer, data.byteOffset, data.byteLength);
    const bytesPerSampleFrame = Int16Array.BYTES_PER_ELEMENT * this.inputFormat.channels;
    if (buffer.byteLength % bytesPerSampleFrame !== 0) {
      throw new FaceModeProtocolError(
        `LiveKit PCM frame is not aligned to ${this.inputFormat.channels} channel 16-bit samples`,
      );
    }
    return await this.deliverPayload(buffer, expectedGeneration);
  }

  async sendEndUtterance(seq: number, expectedGeneration?: number): Promise<boolean> {
    if (!this.protocolStartedAck) return false;
    return (await this.sendControl('end_utterance', seq, expectedGeneration)) !== null;
  }

  async sendCancelUtterance(seq: number): Promise<boolean> {
    this.pendingCancelSequence = seq;
    if (!this.protocolStartedAck) return false;
    try {
      return (await this.sendControl('cancel_utterance', seq)) !== null;
    } catch {
      return false;
    }
  }

  registerPendingPlayback(sequence: number, position: number, startedAt: number | null = null): void {
    this.pendingPlayback.set(sequence, { position, startedAt });
  }

  hasPendingPlayback(): boolean {
    return this.pendingPlayback.size > 0;
  }

  private reportPlaybackFinished(
    entry: { position: number; startedAt: number | null },
    interrupted: boolean,
  ): void {
    const elapsed = entry.startedAt === null ? entry.position : (performance.now() - entry.startedAt) / 1000;
    const playbackPosition = interrupted
      ? Math.max(0, Math.min(entry.position, elapsed))
      : entry.position;
    this.playbackOutput?.onPlaybackFinished({ playbackPosition, interrupted });
  }

  dropPendingPlayback(sequence: number): void {
    const entry = this.pendingPlayback.get(sequence);
    if (!entry) return;
    this.pendingPlayback.delete(sequence);
    this.reportPlaybackFinished(entry, true);
  }

  settleUnconfirmedPlayback(): number {
    const entries = [...this.pendingPlayback.values()];
    this.pendingPlayback.clear();
    for (const entry of entries) {
      this.reportPlaybackFinished(entry, true);
    }
    return entries.length;
  }

  private resolvePendingPlayback(message: Record<string, unknown>): void {
    const sequence = typeof message.seq === 'number' ? message.seq : null;
    if (sequence === null) return;
    const entry = this.pendingPlayback.get(sequence);
    if (!entry) return;
    this.pendingPlayback.delete(sequence);
    this.reportPlaybackFinished(entry, false);
  }

  async sendControl(type: string, seq: number, expectedGeneration?: number): Promise<number | null> {
    const generation = await this.deliverPayload(JSON.stringify({ type, seq }), expectedGeneration);
    if (type === 'start_utterance' && generation !== null) this.pendingCancelSequence = null;
    return generation;
  }

  getSocketGeneration(): number {
    return this.socketGeneration;
  }

  nextSequence(): number {
    return this.sequence++;
  }

  reconnect(): Promise<void> {
    if (this.reconnectPromise) return this.reconnectPromise;
    if (this.stopped || this.sessionTerminated || !this.session || !this.inputFormat) {
      return Promise.resolve();
    }
    if (this.settleUnconfirmedPlayback() > 0 && this.pendingCancelSequence === null) {
      this.pendingCancelSequence = this.nextSequence();
    }
    const promise = (async () => {
      try {
        await this.performReconnect();
      } catch (error) {
        this.setProtocolError(error instanceof Error ? error : new Error(String(error)));
      } finally {
        this.reconnectPromise = null;
      }
    })();
    this.reconnectPromise = promise;
    return promise;
  }

  private async performReconnect(): Promise<void> {
    const session = this.session;
    const inputFormat = this.inputFormat;
    if (!session || !inputFormat) return;
    this.protocolStartedAck = false;
    this.lastPongAt = null;
    let lastError: Error | null = null;
    for (let attempt = 1; attempt <= RECONNECT_MAX_ATTEMPTS; attempt += 1) {
      if (this.stopped || this.sessionTerminated || this.protocolError) return;
      if (attempt > 1) await sleep(RECONNECT_BACKOFF_MS);
      if (this.stopped || this.sessionTerminated || this.protocolError) return;
      let socket: WebSocket;
      try {
        const fresh = await this.requestReconnectCredentials(session);
        const url = fresh.ingestion.url;
        const wsToken = fresh.ingestion.wsToken;
        if (!fresh.ingestion.ready || !url || !wsToken) {
          throw new FaceModeApiError('FaceMode reconnect did not return usable WebSocket credentials');
        }
        if (fresh.workerStatus === 'FAILED' || fresh.workerStatus === 'ENDED') {
          throw new FaceModeApiError(`FaceMode session entered ${fresh.workerStatus.toLowerCase()} state`);
        }
        socket = await this.connectWebSocket(url, wsToken, fresh.ingestion.headers, undefined, RECONNECT_WS_HANDSHAKE_TIMEOUT_MS);
      } catch (error) {
        lastError = error instanceof Error ? error : new Error(String(error));
        continue;
      }
      if (this.stopped || this.sessionTerminated || this.protocolError) {
        this.teardownSocket(socket);
        return;
      }
      this.websocket = socket;
      const attemptState: ReconnectAttempt = { socket, closed: deferred() };
      this.reconnectAttempt = attemptState;
      const started = deferred();
      this.protocolStarted = started;
      started.socket = socket;
      started.sent = true;
      this.protocolStartedAck = false;
      this.bindWebSocketEvents(socket);
      try {
        socket.send(this.buildStartMessage());
      } catch (error) {
        lastError = error instanceof Error ? error : new Error(String(error));
        this.reconnectAttempt = null;
        this.teardownSocket(socket);
        if (this.websocket === socket) this.websocket = null;
        continue;
      }
      let timer: NodeJS.Timeout | undefined;
      const outcome = await Promise.race([
        started.promise.then(
          (): 'started' => 'started',
          (error: unknown): Error => (error instanceof Error ? error : new Error(String(error))),
        ),
        attemptState.closed.promise.then((): 'closed' => 'closed'),
        new Promise<'timeout'>((resolve) => {
          timer = setTimeout(
            () => resolve('timeout'),
            this.protocolResponseTimeoutMs ?? PROTOCOL_RESPONSE_TIMEOUT_MS,
          );
        }),
      ]).finally(() => {
        if (timer) clearTimeout(timer);
      });
      if (this.reconnectAttempt === attemptState) this.reconnectAttempt = null;
      if (outcome === 'started' && socket.readyState === WebSocket.OPEN && this.websocket === socket) {
        this.socketGeneration += 1;
        log().info({ session: this.sessionLogMarker }, 'FaceMode WebSocket reconnected');
        return;
      }
      this.teardownSocket(socket);
      if (this.websocket === socket) this.websocket = null;
      this.protocolStartedAck = false;
      if (this.protocolError) return;
      lastError = outcome instanceof Error
        ? outcome
        : new FaceModeProtocolError(
            outcome === 'timeout'
              ? 'FaceMode reconnect timed out waiting for protocol start'
              : `FaceMode reconnect socket closed before protocol start${attemptState.closeCode !== undefined ? ` (code=${attemptState.closeCode})` : ''}`,
          );
    }
    this.setProtocolError(new FaceModeProtocolError(
      `FaceMode reconnect failed after ${RECONNECT_MAX_ATTEMPTS} attempts${lastError ? ` (${safeErrorType(lastError)})` : ''}`,
    ));
  }

  private async requestReconnectCredentials(session: SessionDetails): Promise<SessionDetails> {
    const response = await fetch(`${this.apiUrl}/sessions/${encodeURIComponent(session.sessionId)}/reconnect`, {
      method: 'POST',
      headers: this.apiHeaders(),
      body: JSON.stringify({ room: session.room }),
      signal: AbortSignal.timeout(API_REQUEST_TIMEOUT_MS),
    });
    const payload = await parseApiJson(response, 'FaceMode session reconnect');
    return parseSessionDetails(payload, {
      sessionId: session.sessionId,
      room: session.room,
      roomName: session.roomName,
    });
  }

  private buildStartMessage(): string {
    const session = this.session;
    const inputFormat = this.inputFormat;
    if (!session || !inputFormat) {
      throw new FaceModeProtocolError('FaceMode session is not ready to start');
    }
    return JSON.stringify({
      type: 'start',
      session_id: session.sessionId,
      audio_encoding: 'pcm_s16le',
      sample_rate: inputFormat.sampleRate,
      channels: inputFormat.channels,
      avatar_id: this.avatarId,
      metadata: { source: 'livekit-agents-js' },
    });
  }

  private async writableSocket(): Promise<WebSocket | null> {
    // Yield one microtask so a reconnect() triggered synchronously after the
    // caller invoked send* is observed before the socket is chosen.
    await Promise.resolve();
    const pending = this.reconnectPromise;
    if (pending && !this.stopped && !this.sessionTerminated) {
      await pending;
    }
    if (this.protocolError) throw this.protocolError;
    const current = this.websocket;
    if (current && current.readyState === WebSocket.OPEN) return current;
    if (this.stopped || this.sessionTerminated || !this.session || !this.inputFormat) {
      return null;
    }
    await this.reconnect();
    if (this.protocolError) throw this.protocolError;
    const next = this.websocket;
    return next && next.readyState === WebSocket.OPEN ? next : null;
  }

  private async deliverPayload(payload: string | Buffer, expectedGeneration?: number): Promise<number | null> {
    for (;;) {
      const socket = await this.writableSocket();
      if (!socket) {
        if (this.stopped || this.sessionTerminated) return null;
        throw this.protocolError ?? new FaceModeProtocolError('FaceMode WebSocket is not connected');
      }
      if (expectedGeneration !== undefined && this.socketGeneration !== expectedGeneration) {
        return null;
      }
      const sentGeneration = this.socketGeneration;
      try {
        socket.send(payload);
      } catch (error) {
        if (this.stopped) return null;
        if (socket.readyState === WebSocket.OPEN) {
          throw error instanceof Error ? error : new FaceModeProtocolError('FaceMode WebSocket send failed');
        }
        if (expectedGeneration !== undefined) return null;
        await this.reconnect();
        continue;
      }
      // Resolve only after the write has had at least one full event-loop
      // turn to reach the peer; send() returning does not mean delivery.
      await nextCheckPhase();
      await nextCheckPhase();
      return sentGeneration;
    }
  }

  private teardownSocket(socket: WebSocket): void {
    try {
      socket.removeAllListeners();
    } catch {
      // defensive cleanup only
    }
    try {
      socket.close();
    } catch {
      // the transport is already gone
    }
    try {
      socket.terminate();
    } catch {
      // not every socket test double implements terminate
    }
  }

  private async createSession(room: LiveKitRoom, roomName: string): Promise<SessionDetails> {
    const request: SessionRequest = {
      avatarId: this.avatarId,
      room,
      livekit_room_id: roomName,
      ...(this.inputProvider ? { inputProvider: this.inputProvider } : {}),
    };
    const response = await fetch(`${this.apiUrl}/sessions`, {
      method: 'POST',
      headers: this.apiHeaders(),
      body: JSON.stringify(request),
      signal: AbortSignal.timeout(API_REQUEST_TIMEOUT_MS),
    });
    const payload = await parseApiJson(response, 'FaceMode session creation');
    return parseSessionDetails(payload);
  }

  private async waitForIngestion(
    initialSession: SessionDetails,
    startupSignal?: AbortSignal,
  ): Promise<SessionDetails> {
    let session = initialSession;
    let delay = INGESTION_INITIAL_RETRY_MS;
    const deadline = Date.now() + INGESTION_READY_TIMEOUT_MS;
    while (!session.ingestion.ready) {
      if (startupSignal?.aborted) throw new FaceModeProtocolError('FaceMode avatar startup was cancelled');
      if (session.workerStatus === 'FAILED' || session.workerStatus === 'ENDED') {
        throw new FaceModeApiError(`FaceMode ingestion worker entered ${session.workerStatus.toLowerCase()} state`);
      }
      if (Date.now() >= deadline) {
        throw new FaceModeApiError('Timed out waiting for FaceMode ingestion assignment');
      }
      await sleep(delay);
      if (startupSignal?.aborted) throw new FaceModeProtocolError('FaceMode avatar startup was cancelled');
      delay = Math.min(Math.ceil(delay * 1.5), INGESTION_MAX_RETRY_MS);
      const response = await fetch(`${this.apiUrl}/sessions/${encodeURIComponent(session.sessionId)}`, {
        headers: this.apiHeaders(false),
        signal: startupSignal
          ? AbortSignal.any([startupSignal, AbortSignal.timeout(API_REQUEST_TIMEOUT_MS)])
          : AbortSignal.timeout(API_REQUEST_TIMEOUT_MS),
      });
      const payload = await parseApiJson(response, 'FaceMode ingestion status');
      session = parseSessionDetails(payload, session);
      if (session.workerStatus === 'FAILED' || session.workerStatus === 'ENDED') {
        throw new FaceModeApiError(`FaceMode ingestion worker entered ${session.workerStatus.toLowerCase()} state`);
      }
    }
    if (!session.ingestion.url || !session.ingestion.wsToken) {
      throw new FaceModeApiError('FaceMode ingestion assignment is missing WebSocket credentials');
    }
    return session;
  }

  private apiHeaders(withJson = true): Record<string, string> {
    return {
      Authorization: `Bearer ${this.apiKey}`,
      ...(withJson ? { 'Content-Type': 'application/json' } : {}),
    };
  }

  private connectWebSocket(
    url: string,
    token: string,
    headers?: Readonly<Record<string, string>>,
    startupSignal?: AbortSignal,
    handshakeTimeoutMs = WS_HANDSHAKE_TIMEOUT_MS,
  ): Promise<WebSocket> {
    return new Promise((resolve, reject) => {
      const socket = new WebSocket(url, [`facemode.${token}`], {
        handshakeTimeout: handshakeTimeoutMs,
        perMessageDeflate: false,
        ...(headers ? { headers: { ...headers } } : {}),
      });
      const cleanup = (): void => {
        socket.off('open', onOpen);
        socket.off('error', onError);
        socket.off('close', onClose);
        startupSignal?.removeEventListener('abort', onAbort);
      };
      const onOpen = (): void => {
        cleanup();
        resolve(socket);
      };
      const onError = (error: Error): void => {
        cleanup();
        reject(error);
      };
      const onClose = (): void => {
        cleanup();
        reject(new FaceModeProtocolError('FaceMode WebSocket closed before connecting'));
      };
      const onAbort = (): void => {
        cleanup();
        socket.on('error', () => undefined);
        socket.terminate();
        reject(new FaceModeProtocolError('FaceMode avatar startup was cancelled'));
      };
      socket.once('open', onOpen);
      socket.once('error', onError);
      socket.once('close', onClose);
      if (startupSignal?.aborted) onAbort();
      else startupSignal?.addEventListener('abort', onAbort, { once: true });
    });
  }


  private throwIfStartupCancelled(signal: AbortSignal): void {
    if (signal.aborted) throw new FaceModeProtocolError('FaceMode avatar startup was cancelled');
  }

  private bindWebSocketEvents(socket: WebSocket): void {
    socket.on('message', (data) => this.handleMessage(socket, data.toString()));
    socket.on('error', (error) => this.handleSocketError(socket, error));
    socket.on('close', (code) => this.handleSocketClosed(socket, code));
  }

  private handleSocketError(socket: WebSocket, error: unknown): void {
    const attempt = this.reconnectAttempt;
    if (attempt && attempt.socket === socket) {
      attempt.closed.resolve();
      return;
    }
    if (socket !== this.websocket) return;
    if (this.stopped || this.sessionTerminated) return;
    const protocolError = error instanceof Error ? error : new Error(String(error));
    if (!this.protocolStartedAck) {
      // Idle pre-negotiation sockets have no protocol state yet. Their errors
      // are recoverable because first speech can establish a replacement
      // connection after the audio format is known.
      if (!this.inputFormat) return;
      const pending = this.protocolStarted;
      if (pending && (!pending.socket || pending.socket === socket)) {
        pending.reject(protocolError);
      }
      return;
    }
    log().warn(
      { session: this.sessionLogMarker, errorType: safeErrorType(protocolError) },
      'FaceMode WebSocket reported an error',
    );
  }

  private handleSocketClosed(socket: WebSocket, code: number): void {
    const wasCurrent = this.websocket === socket;
    this.teardownSocket(socket);
    if (wasCurrent) this.websocket = null;
    const attempt = this.reconnectAttempt;
    if (attempt && attempt.socket === socket) {
      this.reconnectAttempt = null;
      attempt.closeCode = code;
      attempt.closed.resolve();
      return;
    }
    if (!wasCurrent) return;
    this.stopApplicationKeepalive();
    if (this.stopped || this.sessionTerminated) return;
    if (this.protocolError) return;
    if (!this.protocolStartedAck) {
      this.clearPreNegotiationExpiry();
      // An idle pre-negotiation socket has no protocol state to preserve. Leave
      // the session intact; first speech supplies the format and performs the
      // bounded reconnect before sending start.
      if (!this.inputFormat) return;
      const pending = this.protocolStarted;
      if (pending && (!pending.socket || pending.socket === socket)) {
        pending.reject(
          new FaceModeProtocolError(`FaceMode WebSocket closed unexpectedly (code=${code})`),
        );
      }
      return;
    }
    log().warn(
      { session: this.sessionLogMarker, code },
      'FaceMode WebSocket closed unexpectedly',
    );
    void this.reconnect();
  }

  private async negotiateConfiguredTts(agentSession: voice.AgentSession): Promise<void> {
    const tts = (agentSession as unknown as {
      tts?: { sampleRate?: unknown; numChannels?: unknown };
    }).tts;
    if (typeof tts?.sampleRate !== 'number' || typeof tts.numChannels !== 'number') return;
    await this.ensureProtocolStarted(tts.sampleRate, tts.numChannels);
  }

  private startApplicationKeepalive(): void {
    this.stopApplicationKeepalive();
    this.lastPongAt ??= performance.now();
    this.keepaliveTimer = setInterval(() => {
      const socket = this.websocket;
      if (!socket || socket.readyState !== WebSocket.OPEN) return;
      if (!this.protocolStartedAck) return;
      if (
        this.lastPongAt !== null
        && performance.now() - this.lastPongAt > APPLICATION_PONG_TIMEOUT_MS
      ) {
        log().warn(
          { session: this.sessionLogMarker, timeoutMs: APPLICATION_PONG_TIMEOUT_MS },
          'FaceMode keepalive timed out without pong; terminating WebSocket',
        );
        socket.terminate();
        return;
      }
      try {
        socket.send(JSON.stringify({ type: 'ping', ts: Date.now() }));
      } catch (error) {
        this.setProtocolError(error instanceof Error ? error : new Error(String(error)));
      }
    }, APPLICATION_KEEPALIVE_MS);
  }

  private schedulePreNegotiationExpiry(socket: WebSocket): void {
    this.clearPreNegotiationExpiry();
    this.preNegotiationTimer = setTimeout(() => {
      if (
        this.websocket === socket
        && !this.protocolStartedAck
        && !this.inputFormat
        && !this.stopped
        && !this.sessionTerminated
      ) {
        socket.terminate();
      }
    }, APPLICATION_PONG_TIMEOUT_MS);
  }

  private clearPreNegotiationExpiry(): void {
    if (!this.preNegotiationTimer) return;
    clearTimeout(this.preNegotiationTimer);
    this.preNegotiationTimer = null;
  }

  private stopApplicationKeepalive(): void {
    if (!this.keepaliveTimer) return;
    clearInterval(this.keepaliveTimer);
    this.keepaliveTimer = null;
  }

  private setProtocolError(error: Error): void {
    const isNew = !this.protocolError;
    const terminal = this.protocolError ?? error;
    this.protocolError = terminal;
    if (isNew) {
      this.settleUnconfirmedPlayback();
      const sessionId = this.session?.sessionId;
      if (sessionId) void this.requestSessionCleanupOnce(sessionId);
    }
    const started = this.protocolStarted;
    if (started) {
      started.promise.catch(() => undefined);
      started.reject(terminal);
    }
  }

  private async rollbackStart(baseStarted: boolean, rollbackSessionId?: string | null): Promise<void> {
    const sessionId = rollbackSessionId ?? this.session?.sessionId;
    this.stopped = true;
    this.stopApplicationKeepalive();
    if (this.websocket) {
      this.websocket.close();
      this.websocket = null;
    }
    if (sessionId) {
      await this.requestSessionCleanupOnce(sessionId);
    }
    this.resetRuntimeState();
    if (baseStarted) await super.aclose();
  }

  private async requestSessionCleanupOnce(sessionId: string): Promise<void> {
    this.sessionCleanupPromise ??= this.requestSessionDeletion(sessionId);
    await this.sessionCleanupPromise;
  }

  private async requestSessionDeletion(sessionId: string): Promise<void> {
    try {
      const response = await fetch(`${this.apiUrl}/sessions/${encodeURIComponent(sessionId)}`, {
        method: 'DELETE',
        headers: this.apiHeaders(false),
        signal: AbortSignal.timeout(API_REQUEST_TIMEOUT_MS),
      });
      if (!response.ok && response.status !== 404) {
        log().warn({ session: sanitizeSessionMarker(sessionId), status: response.status }, 'FaceMode startup rollback cleanup was not accepted');
      }
    } catch (error) {
      log().warn(
        { session: sanitizeSessionMarker(sessionId), errorType: safeErrorType(error) },
        'FaceMode startup rollback cleanup request failed',
      );
    }
  }

  private resetRuntimeState(): void {
    this.unbindRoomVideoEvents();
    this.stopApplicationKeepalive();
    this.clearPreNegotiationExpiry();
    if (this.outputSlot?.audio === this.playbackOutput) this.outputSlot.audio = null;
    this.outputSlot = null;
    this.room = null;
    this.session = null;
    this.protocolStarted = null;
    this.sessionEnded = null;
    this.protocolStartedAck = false;
    this.protocolError = null;
    this.avatarVideoPromise = null;
    this.avatarVideoResolve = null;
    this.inputFormat = null;
    this.sessionLogMarker = null;
    this.sessionTerminated = false;
    this.lastPongAt = null;
    this.pendingCancelSequence = null;
    this.pendingPlayback.clear();
    this.playbackOutput = null;
  }

  private handleMessage(socket: WebSocket, raw: string): void {
    if (socket !== this.websocket && socket !== this.reconnectAttempt?.socket) return;
    let message: Record<string, unknown>;
    try {
      const value = JSON.parse(raw) as unknown;
      if (!isRecord(value)) return;
      message = value;
    } catch {
      return;
    }
    if (message.type === 'started') {
      let error: FaceModeProtocolError | null = null;
      if (!this.session || String(message.session_id ?? '') !== this.session.sessionId) {
        error = new FaceModeProtocolError('FaceMode started response session ID did not match');
      } else if (message.server_sample_rate !== 48000 || message.server_channels !== 1) {
        error = new FaceModeProtocolError('FaceMode server reported an unsupported canonical audio format');
      }
      if (error) {
        this.setProtocolError(error);
        try {
          socket.terminate();
        } catch {
          // defensive cleanup only
        }
        return;
      }
      const cancelSequence = this.pendingCancelSequence;
      if (typeof cancelSequence === 'number') {
        try {
          socket.send(JSON.stringify({ type: 'cancel_utterance', seq: cancelSequence }));
          this.pendingCancelSequence = null;
        } catch (error) {
          this.protocolStarted?.reject(error instanceof Error ? error : new FaceModeProtocolError('FaceMode cancel replay failed'));
          try { socket.terminate(); } catch {}
          return;
        }
      }
      this.protocolStartedAck = true;
      this.clearPreNegotiationExpiry();
      this.lastPongAt = performance.now();
      this.startApplicationKeepalive();
      this.protocolStarted?.resolve();
      log().info({ session: this.sessionLogMarker }, 'FaceMode protocol started');
    } else if (message.type === 'error') {
      const error = new FaceModeProtocolError(`${String(message.code ?? 'INTERNAL_ERROR')}: ${String(message.message ?? 'FaceMode error')}`);
      if (message.fatal || !this.protocolStartedAck) {
        this.setProtocolError(error);
        try {
          socket.terminate();
        } catch {
          // defensive cleanup only
        }
      }
    } else if (message.type === 'session_ending') {
      this.setProtocolError(new FaceModeProtocolError(`FaceMode session is ending: ${String(message.reason ?? 'unknown')}`));
      try {
        socket.terminate();
      } catch {
        // defensive cleanup only
      }
    } else if (message.type === 'utterance_ended') {
      this.resolvePendingPlayback(message);
    } else if (message.type === 'ended') {
      this.sessionTerminated = true;
      this.sessionEnded?.resolve();
      this.settleUnconfirmedPlayback();
      this.stopApplicationKeepalive();
      this.teardownSocket(socket);
      if (this.websocket === socket) this.websocket = null;
    } else if (message.type === 'pong') {
      this.lastPongAt = performance.now();
    } else if (message.type === 'audio_ready') {
      this.avatarVideoResolve?.();
    }
  }

  private bindRoomVideoEvents(room: Room): void {
    this.unbindRoomVideoEvents();
    const listener = (track: RemoteTrack, _publication: RemoteTrackPublication, participant: RemoteParticipant): void => {
      if (isVideoKind(track.kind) && participant.identity === this.avatarParticipantIdentity) {
        this.avatarVideoResolve?.();
      }
    };
    this.roomVideoListener = listener;
    this.roomVideoEmitter = room;
    room.on(RoomEvent.TrackSubscribed, listener);
  }

  private unbindRoomVideoEvents(): void {
    if (this.roomVideoEmitter && this.roomVideoListener) {
      this.roomVideoEmitter.off(RoomEvent.TrackSubscribed, this.roomVideoListener);
    }
    this.roomVideoEmitter = null;
    this.roomVideoListener = null;
  }

  private hasRemoteVideoTrack(room: Room): boolean {
    const avatarParticipant = [...room.remoteParticipants.values()].find(
      (participant) => participant.identity === this.avatarParticipantIdentity,
    );
    if (!avatarParticipant) return false;
    return [...avatarParticipant.trackPublications.values()].some(
      (publication) => publication.track && isVideoKind(publication.track.kind),
    );
  }
}

function isVideoKind(kind: unknown): boolean {
  return kind === TrackKind.KIND_VIDEO || kind === 'video';
}

function frameDurationSeconds(frame: AudioFrame): number {
  const channels = Math.max(frame.channels, 1);
  const rate = Math.max(frame.sampleRate, 1);
  return frame.data.byteLength / (2 * channels * rate);
}

function validateInputFormat(sampleRate: number, channels: number): InputFormat {
  if (!Number.isInteger(sampleRate)) {
    throw new FaceModeProtocolError('LiveKit TTS sample rate must be an integer');
  }
  if (sampleRate < MIN_INPUT_SAMPLE_RATE || sampleRate > MAX_INPUT_SAMPLE_RATE) {
    throw new FaceModeProtocolError(
      `LiveKit TTS sample rate must be between ${MIN_INPUT_SAMPLE_RATE} and ${MAX_INPUT_SAMPLE_RATE}: ${sampleRate}`,
    );
  }
  if (!PREFERRED_SAMPLE_RATES.has(sampleRate)) {
    log().info({ sampleRate }, 'using uncommon LiveKit TTS sample rate');
  }
  if (![1, 2].includes(channels)) {
    throw new FaceModeProtocolError(`Unsupported LiveKit TTS channel count: ${channels}`);
  }
  return { sampleRate, channels };
}

async function parseApiJson(response: Response, operation: string): Promise<Record<string, unknown>> {
  const body = await response.text();
  if (!response.ok) {
    throw new FaceModeApiError(`${operation} failed (${response.status})`);
  }
  try {
    const payload = JSON.parse(body) as unknown;
    if (!payload || typeof payload !== 'object') throw new Error('not an object');
    return payload as Record<string, unknown>;
  } catch {
    throw new FaceModeApiError(`${operation} response was not JSON`);
  }
}

function waitWithTimeout(promise: Promise<void>, timeout: number, message: string): Promise<void> {
  let timer: NodeJS.Timeout | undefined;
  return Promise.race([
    promise,
    new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new FaceModeProtocolError(message)), timeout);
    }),
  ]).finally(() => {
    if (timer) clearTimeout(timer);
  });
}

function sleep(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

function nextCheckPhase(): Promise<void> {
  return new Promise((resolve) => setImmediate(resolve));
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function sanitizeSessionMarker(sessionId: string): string {
  return sessionId.replace(/[^A-Za-z0-9_-]/g, '_').slice(0, 96);
}

function normalizeLiveKitRoom(value: LiveKitRoom | undefined): LiveKitRoom {
  if (!value || value.type !== 'livekit') {
    throw new Error("room.type must be 'livekit'");
  }
  if (typeof value.url !== 'string' || !value.url) {
    throw new Error('room.url is required');
  }
  if (typeof value.token !== 'string' || !value.token) {
    throw new Error('room.token is required');
  }
  const name = typeof value.name === 'string' && value.name ? value.name : undefined;
  return {
    type: 'livekit',
    url: value.url,
    token: value.token,
    ...(name ? { name } : {}),
  };
}

function tokenIdentityHint(token: string): string | undefined {
  const payload = tokenClaimsHint(token);
  return typeof payload?.sub === 'string' && payload.sub ? payload.sub : undefined;
}

function tokenRoomHint(token: string): string | undefined {
  const payload = tokenClaimsHint(token);
  const video = payload?.video;
  if (!video || typeof video !== 'object') return undefined;
  const room = (video as Record<string, unknown>).room;
  return typeof room === 'string' && room ? room : undefined;
}

function tokenClaimsHint(token: string): Record<string, unknown> | undefined {
  try {
    const part = token.split('.')[1];
    const payload = JSON.parse(Buffer.from(part, 'base64url').toString('utf8')) as unknown;
    return payload && typeof payload === 'object' ? payload as Record<string, unknown> : undefined;
  } catch {
    return undefined;
  }
}
