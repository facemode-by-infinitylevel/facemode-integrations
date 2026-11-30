import assert from 'node:assert/strict';
import test from 'node:test';
import { WebSocketServer } from 'ws';

import { AvatarSession } from '../dist/avatar.js';
import { parseSessionDetails } from '../dist/models.js';

const loggerKey = Symbol.for('@livekit/agents:logger');
if (!globalThis[loggerKey]) {
  globalThis[loggerKey] = { debug() {}, info() {}, warn() {}, error() {} };
}

const ROOM = {
  type: 'livekit',
  url: 'wss://livekit.example.test',
  token: 'room-token',
  name: 'room-123',
};

async function waitForListening(server) {
  if (server.address()) return;
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.once('listening', () => {
      server.off('error', reject);
      resolve();
    });
  });
}

async function closeServer(server) {
  await new Promise((resolve, reject) => {
    server.close((error) => (error ? reject(error) : resolve()));
  });
}

function testDeferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { resolve, reject, promise };
}

async function waitFor(condition, timeoutMs = 8000) {
  const deadline = Date.now() + timeoutMs;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error('waitFor condition timed out');
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

function makeSessionDetails(url) {
  return parseSessionDetails({
    sessionId: 'session-123',
    room: ROOM,
    workerStatus: 'ACTIVE',
    ingestion: { ready: true, url, wsToken: 'token-1' },
  });
}

function makeAvatar(overrides = {}) {
  const avatar = Object.create(AvatarSession.prototype);
  avatar.apiKey = 'api-key';
  avatar.apiUrl = 'https://api.example.test/api';
  avatar.avatarId = 'avatar-1';
  avatar.session = null;
  avatar.inputFormat = { sampleRate: 24000, channels: 2 };
  avatar.sequence = 0;
  avatar.stopped = false;
  avatar.sessionTerminated = false;
  avatar.reconnectPromise = null;
  avatar.socketGeneration = 0;
  avatar.protocolError = null;
  avatar.protocolStartedAck = false;
  avatar.protocolStarted = null;
  avatar.sessionEnded = null;
  avatar.keepaliveTimer = null;
  avatar.websocket = null;
  avatar.sessionLogMarker = 'session-123';
  avatar.avatarVideoResolve = null;
  avatar.outputSlot = null;
  avatar.pendingPlayback = new Map();
  avatar.playbackOutput = null;
  Object.assign(avatar, overrides);
  return avatar;
}

function recordingOutput(avatar) {
  const finished = [];
  avatar.playbackOutput = {
    onPlaybackFinished(event) {
      finished.push(event);
    },
  };
  return finished;
}

class FakeWorker {
  constructor() {
    this.textMessages = [];
    this.sockets = new Set();
    this.server = null;
    this.url = '';
  }

  async listen() {
    this.server = new WebSocketServer({ host: '127.0.0.1', port: 0, perMessageDeflate: false });
    this.server.on('connection', (socket) => {
      this.sockets.add(socket);
      socket.on('message', (data, isBinary) => {
        if (isBinary) return;
        const text = data.toString();
        this.textMessages.push(text);
        let message = null;
        try {
          message = JSON.parse(text);
        } catch {
          message = null;
        }
        if (message && message.type === 'start') {
          socket.send(JSON.stringify({
            type: 'started',
            session_id: message.session_id,
            server_sample_rate: 48000,
            server_channels: 1,
          }));
        }
      });
      socket.on('close', () => this.sockets.delete(socket));
    });
    await waitForListening(this.server);
    const address = this.server.address();
    this.url = `ws://127.0.0.1:${address.port}/ws/session-123`;
  }

  push(payload) {
    for (const socket of this.sockets) {
      socket.send(JSON.stringify(payload));
    }
  }

  parsed(type) {
    return this.textMessages.map((raw) => JSON.parse(raw)).filter((m) => m.type === type);
  }

  terminateAll() {
    for (const socket of this.sockets) {
      try {
        socket.terminate();
      } catch {
        // best-effort teardown
      }
    }
  }

  async close() {
    this.terminateAll();
    if (this.server) await closeServer(this.server);
  }
}

async function connectAndStart(avatar, worker) {
  const socket = await avatar.connectWebSocket(worker.url, 'token-1');
  avatar.websocket = socket;
  avatar.bindWebSocketEvents(socket);
  avatar.protocolStarted = testDeferred();
  avatar.sessionEnded = testDeferred();
  await avatar.ensureProtocolStarted(24000, 2);
  return socket;
}

function cleanup(avatar) {
  avatar.stopped = true;
  try {
    avatar.stopApplicationKeepalive();
  } catch {
    // defensive
  }
  if (avatar.websocket) {
    const socket = avatar.websocket;
    avatar.websocket = null;
    try {
      socket.removeAllListeners();
      socket.terminate();
    } catch {
      // defensive
    }
  }
}

test('playback resolution matches utterance_ended by sequence', async () => {
  const worker = new FakeWorker();
  await worker.listen();
  const avatar = makeAvatar({ session: makeSessionDetails(worker.url) });
  const finished = recordingOutput(avatar);
  try {
    await connectAndStart(avatar, worker);
    const seq = avatar.nextSequence();
    avatar.registerPendingPlayback(seq, 1.5);
    assert.equal(finished.length, 0);

    worker.push({ type: 'utterance_ended', seq, cycles: 2 });
    await waitFor(() => finished.length === 1);
    assert.equal(finished[0].interrupted, false);
    assert.equal(finished[0].playbackPosition, 1.5);
    assert.equal(avatar.pendingPlayback.size, 0);

    // unmatched confirmations are ignored without extra reports
    worker.push({ type: 'utterance_ended', seq: 999, cycles: 0 });
    await new Promise((resolve) => setTimeout(resolve, 100));
    assert.equal(finished.length, 1);
  } finally {
    cleanup(avatar);
    await worker.close();
  }
});

test('sendEndUtterance returns false while the protocol is down', async () => {
  const avatar = makeAvatar();
  avatar.protocolStartedAck = false;
  const sent = await avatar.sendEndUtterance(0);
  assert.equal(sent, false);
});

test('settleUnconfirmedPlayback reports every entry as interrupted once', async () => {
  const avatar = makeAvatar();
  const finished = recordingOutput(avatar);
  avatar.registerPendingPlayback(3, 1.0);
  avatar.registerPendingPlayback(4, 2.0);
  avatar.settleUnconfirmedPlayback();
  assert.equal(finished.length, 2);
  assert.deepEqual(finished.map((ev) => ev.interrupted), [true, true]);
  assert.deepEqual(finished.map((ev) => ev.playbackPosition), [1.0, 2.0]);
  assert.equal(avatar.pendingPlayback.size, 0);
  // a late confirmation for either sequence resolves nothing further
  avatar.resolvePendingPlayback({ type: 'utterance_ended', seq: 3 });
  avatar.resolvePendingPlayback({ type: 'utterance_ended', seq: 4 });
  assert.equal(finished.length, 2);
});

test('dropPendingPlayback settles exactly one entry', async () => {
  const avatar = makeAvatar();
  const finished = recordingOutput(avatar);
  avatar.registerPendingPlayback(3, 1.0);
  avatar.registerPendingPlayback(4, 2.0);
  avatar.dropPendingPlayback(3);
  assert.equal(finished.length, 1);
  assert.equal(finished[0].playbackPosition, 1.0);
  assert.equal(avatar.pendingPlayback.size, 1);
});

test('session ended message settles pending playback', async () => {
  const worker = new FakeWorker();
  await worker.listen();
  const avatar = makeAvatar({ session: makeSessionDetails(worker.url) });
  const finished = recordingOutput(avatar);
  try {
    await connectAndStart(avatar, worker);
    avatar.registerPendingPlayback(avatar.nextSequence(), 0.5);
    worker.push({ type: 'ended', session_id: 'session-123' });
    await waitFor(() => finished.length === 1);
    assert.equal(finished[0].interrupted, true);
    assert.equal(avatar.pendingPlayback.size, 0);
  } finally {
    cleanup(avatar);
    await worker.close();
  }
});

test('reconnect settles pending playback as interrupted', async () => {
  const worker = new FakeWorker();
  await worker.listen();
  const avatar = makeAvatar({ session: makeSessionDetails(worker.url) });
  const finished = recordingOutput(avatar);
  try {
    await connectAndStart(avatar, worker);
    avatar.registerPendingPlayback(avatar.nextSequence(), 0.5);
    assert.equal(finished.length, 0);
    // reconnect() settles immediately, before any new negotiation
    const pending = avatar.reconnect();
    assert.equal(finished.length, 1);
    assert.equal(finished[0].interrupted, true);
    avatar.stopped = true;
    await pending.catch(() => undefined);
  } finally {
    cleanup(avatar);
    await worker.close();
  }
});

test('end then cancel wire order is preserved through the output chaining', async () => {
  const worker = new FakeWorker();
  await worker.listen();
  const avatar = makeAvatar({ session: makeSessionDetails(worker.url) });
  recordingOutput(avatar);
  try {
    await connectAndStart(avatar, worker);
    const endSeq = avatar.nextSequence();
    avatar.registerPendingPlayback(endSeq, 1.0);
    const sent = await avatar.sendEndUtterance(endSeq);
    assert.equal(sent, true);
    const cancelSeq = avatar.nextSequence();
    await avatar.sendCancelUtterance(cancelSeq);
    const types = worker.textMessages.map((raw) => JSON.parse(raw).type);
    const endIndex = types.indexOf('end_utterance');
    const cancelIndex = types.indexOf('cancel_utterance');
    assert.ok(endIndex !== -1 && cancelIndex !== -1);
    assert.ok(endIndex < cancelIndex);
  } finally {
    cleanup(avatar);
    await worker.close();
  }
});
