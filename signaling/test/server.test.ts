import jwt from 'jsonwebtoken';
import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocket, type RawData } from 'ws';

const __dirname = dirname(fileURLToPath(import.meta.url));
const serverEntry = resolve(__dirname, '../dist/server.js');

async function waitForHealth(port: number): Promise<void> {
  const deadline = Date.now() + 5000;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`http://127.0.0.1:${port}/health`);
      if (res.ok && (await res.text()) === 'ok') {
        return;
      }
    } catch {
      await new Promise((r) => setTimeout(r, 50));
    }
  }
  throw new Error('Signaling server did not become healthy in time');
}

function nextJsonMessage(ws: WebSocket): Promise<Record<string, unknown>> {
  return new Promise((resolveMsg, rejectMsg) => {
    const timer = setTimeout(() => rejectMsg(new Error('Timed out waiting for WS message')), 3000);
    ws.once('message', (raw) => {
      clearTimeout(timer);
      resolveMsg(JSON.parse(raw.toString()) as Record<string, unknown>);
    });
  });
}

async function waitForOpen(ws: WebSocket): Promise<void> {
  await new Promise<void>((resolveOpen) => ws.once('open', () => resolveOpen()));
}

test('signaling server health, origin allowlist, room/signal relay, peer-left, and max peers', async () => {
  const port = 20000 + Math.floor(Math.random() * 10000);
  const child = spawn(process.execPath, [serverEntry], {
    env: {
      ...process.env,
      PORT: String(port),
      MAX_PEERS_PER_ROOM: '2',
      ALLOWED_ORIGINS: 'http://allowed.test',
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });

  try {
    await waitForHealth(port);

    const evilClosed = await new Promise<number>((resolveClose) => {
      const ws = new WebSocket(`ws://127.0.0.1:${port}`, { headers: { Origin: 'http://evil.test' } });
      ws.on('close', (code) => resolveClose(code));
    });
    assert.equal(evilClosed, 1008);

    const wsA = new WebSocket(`ws://127.0.0.1:${port}`, { headers: { Origin: 'http://allowed.test' } });
    await new Promise<void>((r) => wsA.once('open', () => r()));
    const msgA1 = nextJsonMessage(wsA);
    wsA.send(JSON.stringify({ type: 'join-room', roomId: 'room-1', peerId: 'peer-a' }));
    assert.deepEqual(await msgA1, { type: 'room-peers', roomId: 'room-1', peers: [] });

    const wsB = new WebSocket(`ws://127.0.0.1:${port}`, { headers: { Origin: 'http://allowed.test' } });
    await new Promise<void>((r) => wsB.once('open', () => r()));
    const msgAJoined = nextJsonMessage(wsA);
    const msgBPeers = nextJsonMessage(wsB);
    wsB.send(JSON.stringify({ type: 'join-room', roomId: 'room-1', peerId: 'peer-b' }));
    assert.deepEqual(await msgBPeers, { type: 'room-peers', roomId: 'room-1', peers: ['peer-a'] });
    assert.deepEqual(await msgAJoined, { type: 'peer-joined', roomId: 'room-1', peerId: 'peer-b' });

    const msgBSignal = nextJsonMessage(wsB);
    wsA.send(JSON.stringify({ type: 'signal', to: 'peer-b', from: 'peer-a', data: { sdp: { type: 'offer', sdp: 'v=0' } } }));
    const sig = await msgBSignal;
    assert.equal(sig.type, 'signal');
    assert.equal(sig.from, 'peer-a');

    const wsC = new WebSocket(`ws://127.0.0.1:${port}`, { headers: { Origin: 'http://allowed.test' } });
    await new Promise<void>((r) => wsC.once('open', () => r()));
    const cClosed = new Promise<number>((resolveClose) => wsC.once('close', (code) => resolveClose(code)));
    wsC.send(JSON.stringify({ type: 'join-room', roomId: 'room-1', peerId: 'peer-c' }));
    assert.equal(await cClosed, 1013);

    const msgALeft = nextJsonMessage(wsA);
    wsB.close();
    assert.deepEqual(await msgALeft, { type: 'peer-left', roomId: 'room-1', peerId: 'peer-b' });

    wsA.close();
  } finally {
    child.kill('SIGTERM');
  }
});

test('GET /metrics reports room membership and counts only relayed signals', async () => {
  const port = 20000 + Math.floor(Math.random() * 10000);
  const child = spawn(process.execPath, [serverEntry], {
    env: { ...process.env, PORT: String(port) },
  });

  async function checkMetrics(rooms: number, peers: number, relayed: number) {
    const res = await fetch(`http://127.0.0.1:${port}/metrics`);
    assert.equal(res.status, 200);
    assert.equal(res.headers.get('content-type'), 'text/plain; version=0.0.4; charset=utf-8');
    const body = await res.text();
    assert.ok(body.endsWith('\n'));
    assert.deepEqual(body.trimEnd().split('\n').filter(line => !line.startsWith('# HELP ')), [
      '# TYPE zorv_signaling_active_rooms gauge',
      `zorv_signaling_active_rooms ${rooms}`,
      '# TYPE zorv_signaling_connected_peers gauge',
      `zorv_signaling_connected_peers ${peers}`,
      '# TYPE zorv_signaling_relayed_messages_total counter',
      `zorv_signaling_relayed_messages_total ${relayed}`,
    ]);
  }

  async function join(ws: WebSocket, roomId: string, peerId: string) {
    const reply = nextJsonMessage(ws);
    ws.send(JSON.stringify({ type: 'join-room', roomId, peerId }));
    assert.equal((await reply).type, 'room-peers');
  }

  try {
    await waitForHealth(port);
    await checkMetrics(0, 0, 0);
    const a = new WebSocket(`ws://127.0.0.1:${port}`);
    const b = new WebSocket(`ws://127.0.0.1:${port}`);
    await Promise.all([waitForOpen(a), waitForOpen(b)]);
    await join(a, 'one', 'alice');
    await join(b, 'two', 'bob');
    await checkMetrics(2, 2, 0);

    await join(b, 'one', 'bob');
    const signal = nextJsonMessage(b);
    a.send(JSON.stringify({ type: 'signal', to: 'missing', data: {} }));
    a.send(JSON.stringify({ type: 'signal', to: 'bob', data: {} }));
    assert.equal((await signal).type, 'signal');
    await checkMetrics(1, 2, 1);

    const left = nextJsonMessage(a);
    b.close();
    assert.equal((await left).type, 'peer-left');
    await checkMetrics(1, 1, 1);
    a.close();
  } finally {
    child.kill('SIGTERM');
  }
});

test('signaling server handles malformed JSON and keeps the connection open', async () => {
  const port = 20000 + Math.floor(Math.random() * 10000);
  const child = spawn(process.execPath, [serverEntry], {
    env: {
      ...process.env,
      PORT: String(port),
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });

  try {
    await waitForHealth(port);

    const ws = new WebSocket(`ws://127.0.0.1:${port}`);
    await waitForOpen(ws);

    ws.send('{not valid json');
    assert.equal(ws.readyState, WebSocket.OPEN);

    const roomPeers = nextJsonMessage(ws);
    ws.send(JSON.stringify({ type: 'join-room', roomId: 'room-1', peerId: 'peer-a' }));
    assert.deepEqual(await roomPeers, { type: 'room-peers', roomId: 'room-1', peers: [] });

    ws.close();
  } finally {
    child.kill('SIGTERM');
  }
});

test('signaling server ignores unknown message types', async () => {
  const port = 20000 + Math.floor(Math.random() * 10000);
  const child = spawn(process.execPath, [serverEntry], {
    env: {
      ...process.env,
      PORT: String(port),
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });

  try {
    await waitForHealth(port);

    const ws = new WebSocket(`ws://127.0.0.1:${port}`);
    await waitForOpen(ws);

    const roomPeers = nextJsonMessage(ws);
    ws.send(JSON.stringify({ type: 'join-room', roomId: 'room-1', peerId: 'peer-a' }));
    assert.deepEqual(await roomPeers, { type: 'room-peers', roomId: 'room-1', peers: [] });

    ws.send(JSON.stringify({ type: 'unknown-event', payload: 'test' }));
    assert.equal(ws.readyState, WebSocket.OPEN);

    // If the server had replied to the unknown event, that reply would arrive first.
    const roomPeers2 = nextJsonMessage(ws);
    ws.send(JSON.stringify({ type: 'join-room', roomId: 'room-2', peerId: 'peer-a' }));
    assert.deepEqual(await roomPeers2, { type: 'room-peers', roomId: 'room-2', peers: [] });

    ws.close();
  } finally {
    child.kill('SIGTERM');
  }
});

test('signaling server manages room join, peer leave, and membership consistency', async () => {
  const port = 20000 + Math.floor(Math.random() * 10000);
  const child = spawn(process.execPath, [serverEntry], {
    env: {
      ...process.env,
      PORT: String(port),
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });

  try {
    await waitForHealth(port);

    const wsA = new WebSocket(`ws://127.0.0.1:${port}`);
    await waitForOpen(wsA);
    const aPeers = nextJsonMessage(wsA);
    wsA.send(JSON.stringify({ type: 'join-room', roomId: 'room-1', peerId: 'peer-a' }));
    assert.deepEqual(await aPeers, { type: 'room-peers', roomId: 'room-1', peers: [] });

    const wsB = new WebSocket(`ws://127.0.0.1:${port}`);
    await waitForOpen(wsB);
    const aJoined = nextJsonMessage(wsA);
    const bPeers = nextJsonMessage(wsB);
    wsB.send(JSON.stringify({ type: 'join-room', roomId: 'room-1', peerId: 'peer-b' }));
    assert.deepEqual(await bPeers, { type: 'room-peers', roomId: 'room-1', peers: ['peer-a'] });
    assert.deepEqual(await aJoined, { type: 'peer-joined', roomId: 'room-1', peerId: 'peer-b' });

    const bLeft = nextJsonMessage(wsB);
    wsA.close();
    assert.deepEqual(await bLeft, { type: 'peer-left', roomId: 'room-1', peerId: 'peer-a' });

    const wsC = new WebSocket(`ws://127.0.0.1:${port}`);
    await waitForOpen(wsC);
    const cPeers = nextJsonMessage(wsC);
    wsC.send(JSON.stringify({ type: 'join-room', roomId: 'room-1', peerId: 'peer-c' }));
    assert.deepEqual(await cPeers, { type: 'room-peers', roomId: 'room-1', peers: ['peer-b'] });

    wsB.close();
    wsC.close();
  } finally {
    child.kill('SIGTERM');
  }
});


async function startStressServer(env: Record<string, string> = {}) {
  const port = 20000 + Math.floor(Math.random() * 10000);
  const child = spawn(process.execPath, [serverEntry], {
    env: {
      ...process.env,
      PORT: String(port),
      RATE_LIMIT_MAX_MSGS: '1000',
      RATE_LIMIT_IP_MAX_MSGS: '5000',
      MAX_CONNS_PER_IP: '100',
      ...env,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  try {
    await waitForHealth(port);
  } catch (error) {
    await stopStressServer(child);
    throw error;
  }
  return { port, child };
}

async function stopStressServer(
  child: ReturnType<typeof spawn>,
  sockets: WebSocket[] = [],
): Promise<void> {
  for (const socket of sockets) {
    socket.terminate();
  }
  child.kill('SIGTERM');
  await new Promise<void>((resolveExit) => {
    const timer = setTimeout(() => {
      child.kill('SIGKILL');
      resolveExit();
    }, 2000);
    child.once('exit', () => {
      clearTimeout(timer);
      resolveExit();
    });
  });
}

function waitForClose(ws: WebSocket): Promise<number> {
  return new Promise((resolveClose, rejectClose) => {
    const timer = setTimeout(
      () => rejectClose(new Error('Timed out waiting for WS close')),
      3000,
    );
    ws.once('close', (code) => {
      clearTimeout(timer);
      resolveClose(code);
    });
  });
}

async function joinStressRoom(port: number, roomId: string, peerId: string) {
  const ws = new WebSocket(`ws://127.0.0.1:${port}`);
  await waitForOpen(ws);
  const joinedPromise = nextJsonMessage(ws);
  ws.send(JSON.stringify({ type: 'join-room', roomId, peerId }));
  const joined = await joinedPromise;
  assert.equal(joined.type, 'room-peers');
  assert.equal(joined.roomId, roomId);
  assert.ok(Array.isArray(joined.peers));
  return { ws, joined };
}

async function readMetrics(port: number) {
  const response = await fetch(`http://127.0.0.1:${port}/metrics`);
  assert.equal(response.ok, true);
  const text = await response.text();
  const rooms = text.match(/^zorv_signaling_active_rooms (\d+)$/m);
  const peers = text.match(/^zorv_signaling_connected_peers (\d+)$/m);
  assert.ok(rooms);
  assert.ok(peers);
  return { rooms: Number(rooms[1]), peers: Number(peers[1]) };
}

async function waitForMetrics(port: number, rooms: number, peers: number) {
  const deadline = Date.now() + 3000;
  let latest = await readMetrics(port);
  while ((latest.rooms !== rooms || latest.peers !== peers) && Date.now() < deadline) {
    await new Promise((resolveWait) => setTimeout(resolveWait, 25));
    latest = await readMetrics(port);
  }
  assert.deepEqual(latest, { rooms, peers });
}

test('stress: many rooms and peers join, relay, and clean up', async () => {
  const { port, child } = await startStressServer({
    MAX_ROOMS: '100',
    MAX_PEERS_PER_ROOM: '4',
  });
  const sockets: WebSocket[] = [];
  try {
    const roomCount = 12;
    const peersPerRoom = 3;
    const rooms: WebSocket[][] = [];
    for (let room = 0; room < roomCount; room += 1) {
      const peers: WebSocket[] = [];
      for (let peer = 0; peer < peersPerRoom; peer += 1) {
        const joined = await joinStressRoom(
          port,
          `stress-room-${room}`,
          `peer-${room}-${peer}`,
        );
        assert.equal((joined.joined.peers as unknown[]).length, peer);
        peers.push(joined.ws);
        sockets.push(joined.ws);
      }
      rooms.push(peers);
    }
    await waitForMetrics(port, roomCount, roomCount * peersPerRoom);
    for (let room = 0; room < roomCount; room += 1) {
      const received = nextJsonMessage(rooms[room][2]);
      rooms[room][0].send(
        JSON.stringify({
          type: 'signal',
          to: `peer-${room}-2`,
          from: `peer-${room}-0`,
          data: { room },
        }),
      );
      const signal = await received;
      assert.equal(signal.type, 'signal');
      assert.deepEqual(signal.data, { room });
    }
    sockets.forEach((socket, index) => {
      if (index % 2 === 0) socket.close();
      else socket.terminate();
    });
    await waitForMetrics(port, 0, 0);
    const rejoined = await joinStressRoom(port, 'stress-room-0', 'peer-after-cleanup');
    sockets.push(rejoined.ws);
    assert.deepEqual(rejoined.joined.peers, []);
    await waitForMetrics(port, 1, 1);
  } finally {
    await stopStressServer(child, sockets);
  }
});

test('abrupt disconnect removes the peer and deletes the empty room', async () => {
  const { port, child } = await startStressServer();
  const sockets: WebSocket[] = [];
  try {
    const first = await joinStressRoom(port, 'abrupt-room', 'peer-first');
    const second = await joinStressRoom(port, 'abrupt-room', 'peer-second');
    sockets.push(first.ws, second.ws);
    assert.deepEqual(second.joined.peers, ['peer-first']);
    const leftPromise = waitForMessageType(first.ws, 'peer-left');
    second.ws.terminate();
    const left = await leftPromise;
    assert.equal(left.type, 'peer-left');
    assert.equal(left.peerId, 'peer-second');
    await waitForMetrics(port, 1, 1);
    first.ws.terminate();
    await waitForMetrics(port, 0, 0);
    const rejoined = await joinStressRoom(port, 'abrupt-room', 'peer-rejoined');
    sockets.push(rejoined.ws);
    assert.deepEqual(rejoined.joined.peers, []);
  } finally {
    await stopStressServer(child, sockets);
  }
});

test('oversized payload closes only the offending socket', async () => {
  const { port, child } = await startStressServer();
  const sockets: WebSocket[] = [];
  try {
    const offender = await joinStressRoom(port, 'oversized-room', 'peer-offender');
    const survivor = await joinStressRoom(port, 'oversized-room', 'peer-survivor');
    sockets.push(offender.ws, survivor.ws);
    const closedPromise = waitForClose(offender.ws);
    const leftPromise = waitForMessageType(survivor.ws, 'peer-left');
    offender.ws.send('x'.repeat(70 * 1024));
    assert.equal(await closedPromise, 1009);
    const left = await leftPromise;
    assert.equal(left.type, 'peer-left');
    assert.equal(left.peerId, 'peer-offender');
    await waitForMetrics(port, 1, 1);
    const replacement = await joinStressRoom(
      port,
      'oversized-room',
      'peer-replacement',
    );
    sockets.push(replacement.ws);
    assert.deepEqual(replacement.joined.peers, ['peer-survivor']);
    await waitForHealth(port);
  } finally {
    await stopStressServer(child, sockets);
  }
});

test('rapid malformed payload burst keeps relay and cleanup working', async () => {
  const { port, child } = await startStressServer();
  const sockets: WebSocket[] = [];
  try {
    const sender = await joinStressRoom(port, 'malformed-room', 'peer-sender');
    const receiver = await joinStressRoom(port, 'malformed-room', 'peer-receiver');
    sockets.push(sender.ws, receiver.ws);
    const malformed = [
      'not json',
      '{"type":"unknown"}',
      '{"type":"signal"}',
      '{"type":"signal","to":123,"from":null}',
      '[]',
      'null',
      '123',
      '"signal"',
      '',
    ];
    for (let index = 0; index < 90; index += 1) {
      sender.ws.send(malformed[index % malformed.length]);
      sender.ws.send(Buffer.from([0xff, 0xfe, index % 256]));
    }
    const received = nextJsonMessage(receiver.ws);
    sender.ws.send(
      JSON.stringify({
        type: 'signal',
        to: 'peer-receiver',
        from: 'peer-sender',
        data: { afterBurst: true },
      }),
    );
    const signal = await received;
    assert.equal(signal.type, 'signal');
    assert.deepEqual(signal.data, { afterBurst: true });
    await waitForHealth(port);
    await waitForMetrics(port, 1, 2);
    sender.ws.terminate();
    receiver.ws.terminate();
    await waitForMetrics(port, 0, 0);
  } finally {
    await stopStressServer(child, sockets);
  }
});


function waitForMessageType(ws: WebSocket, type: string): Promise<Record<string, unknown>> {
  return new Promise((resolveMsg, rejectMsg) => {
    const timer = setTimeout(() => {
      ws.off('message', onMessage);
      rejectMsg(new Error('Timed out waiting for WS message type ' + type));
    }, 3000);
    function onMessage(raw: RawData) {
      const message = JSON.parse(raw.toString()) as Record<string, unknown>;
      if (message.type !== type) return;
      clearTimeout(timer);
      ws.off('message', onMessage);
      resolveMsg(message);
    }
    ws.on('message', onMessage);
  });
}

const TEST_AUTH_SECRET = 'signaling-test-secret';

const authCases = [
  { name: 'valid token', token: () => jwt.sign(
    { roomId: 'room-1' }, TEST_AUTH_SECRET, { expiresIn: '5m' }
  ), allowed: true },
  { name: 'missing token', token: () => undefined, allowed: false },
  { name: 'malformed token', token: () => 'invalid-token', allowed: false },
  { name: 'invalid signature', token: () => jwt.sign(
    { roomId: 'room-1' }, 'wrong-secret', { expiresIn: '5m' }
  ), allowed: false },
  { name: 'expired token', token: () => jwt.sign(
    { roomId: 'room-1' }, TEST_AUTH_SECRET, { expiresIn: -60 }
  ), allowed: false },
  { name: 'wrong room', token: () => jwt.sign(
    { roomId: 'room-2' }, TEST_AUTH_SECRET, { expiresIn: '5m' }
  ), allowed: false },
  { name: 'missing expiration', token: () => jwt.sign(
    { roomId: 'room-1' }, TEST_AUTH_SECRET
  ), allowed: false },
];

for (const authCase of authCases) {
  test(`room authentication: ${authCase.name}`, { timeout: 10000 }, async (t) => {
 
    const port = 20000 + Math.floor(Math.random() * 10000);
    const child = spawn(process.execPath, [serverEntry], {
      env: {
        ...process.env,
        PORT: String(port),
        ALLOWED_ORIGINS: '',
        AUTH_ENABLED: 'true',
        AUTH_SECRET: TEST_AUTH_SECRET,
      },
      stdio: ['ignore', 'pipe', 'pipe'],
    });

    let ws: WebSocket | undefined;
    t.after(() => {
      ws?.terminate();
      child.kill('SIGTERM');
    });


    try {
      await waitForHealth(port);
      ws = new WebSocket(`ws://127.0.0.1:${port}`);
      await waitForOpen(ws);

      const message = JSON.stringify({
        type: 'join-room',
        roomId: 'room-1',
        peerId: 'peer-a',
        token: authCase.token(),
      });

      if (authCase.allowed) {
        const reply = nextJsonMessage(ws);
        ws.send(message);

        assert.deepEqual(await reply, {
          type: 'room-peers',
          roomId: 'room-1',
          peers: [],
        });
      } else {
        const closed = new Promise<number>((resolveClose) => {
          ws!.once('close', (code) => resolveClose(code));
        });

        ws.send(message);
        assert.equal(await closed, 1008);
      }
    } finally {
      ws?.terminate();
      child.kill('SIGTERM');
    }
  });
}

test('authentication disabled allows joining without a token', { timeout: 10000 }, async () => {
  const port = 20000 + Math.floor(Math.random() * 10000);
  const child = spawn(process.execPath, [serverEntry], {
    env: {
      ...process.env,
      PORT: String(port),
      ALLOWED_ORIGINS: '',
      AUTH_ENABLED: 'false',
      AUTH_SECRET: '',
    },
  });

  let ws: WebSocket | undefined;

  try {
    await waitForHealth(port);
    ws = new WebSocket(`ws://127.0.0.1:${port}`);
    await waitForOpen(ws);

    const reply = nextJsonMessage(ws);
    ws.send(JSON.stringify({
      type: 'join-room',
      roomId: 'room-1',
      peerId: 'peer-a',
    }));

    assert.deepEqual(await reply, {
      type: 'room-peers',
      roomId: 'room-1',
      peers: [],
    });
  } finally {
    ws?.terminate();
    child.kill('SIGTERM');
  }
});

test('authentication enabled without a secret fails startup', { timeout: 5000 }, async (t) => {
  const child = spawn(process.execPath, [serverEntry], {
    env: {
      ...process.env,
      AUTH_ENABLED: 'true',
      AUTH_SECRET: '',
    },
    stdio: ['ignore', 'ignore', 'pipe'],
  });

  t.after(() => { child.kill('SIGTERM'); });

  let stderr = '';
  child.stderr.on('data', (data) => {
    stderr += data.toString();
  });

  try {
    const code = await new Promise<number | null>((resolve, reject) => {
      child.once('close', resolve);
      child.once('error', reject);
    });

    assert.equal(code, 1);
    assert.match(stderr, /AUTH_SECRET is required/);
  } finally {
    child.kill('SIGTERM');
  }
});

test('authenticated client cannot switch to an unauthorized room', { timeout: 10000 }, async (t) => {
  const port = 20000 + Math.floor(Math.random() * 10000);
  const child = spawn(process.execPath, [serverEntry], {
    env: {
      ...process.env,
      PORT: String(port),
      ALLOWED_ORIGINS: '',
      AUTH_ENABLED: 'true',
      AUTH_SECRET: TEST_AUTH_SECRET,
    },
  });

  let ws: WebSocket | undefined;
  t.after(() => {
    ws?.terminate();
    child.kill('SIGTERM');
  });


  try {
    await waitForHealth(port);
    ws = new WebSocket(`ws://127.0.0.1:${port}`);
    await waitForOpen(ws);

    const token = jwt.sign(
      { roomId: 'room-1' },
      TEST_AUTH_SECRET,
      { expiresIn: '5m' }
    );

    const reply = nextJsonMessage(ws);

    ws.send(JSON.stringify({
      type: 'join-room',
      roomId: 'room-1',
      peerId: 'peer-a',
      token,
    }));

    assert.deepEqual(await reply, {
      type: 'room-peers',
      roomId: 'room-1',
      peers: [],
    });

    const closed = new Promise<number>((resolveClose) => {
      ws!.once('close', (code) => resolveClose(code));
    });

    ws.send(JSON.stringify({
      type: 'join-room',
      roomId: 'room-2',
      peerId: 'peer-a',
      token,
    }));

    assert.equal(await closed, 1008);

    const response = await fetch(`http://127.0.0.1:${port}/metrics`);
    const metrics = await response.text();

    assert.match(metrics, /zorv_signaling_active_rooms 0\n/);
    assert.match(metrics, /zorv_signaling_connected_peers 0\n/);
  } finally {
    ws?.terminate();
    child.kill('SIGTERM');
  }
});

for (const signal of ['SIGTERM', 'SIGINT'] as const) {
  test(
    `signaling server shuts down cleanly on ${signal} and closes active WebSocket clients with 1001`,
    { skip: process.platform === 'win32' ? 'POSIX signals are not delivered on Windows' : false },
    async () => {
    const port = 20000 + Math.floor(Math.random() * 10000);
    const child = spawn(process.execPath, [serverEntry], {
      env: {
        ...process.env,
        PORT: String(port),
      },
      stdio: ['ignore', 'pipe', 'pipe'],
    });

   
 
    try {
      await waitForHealth(port);

      const ws = new WebSocket(`ws://127.0.0.1:${port}`);
      await waitForOpen(ws);

      const roomPeers = nextJsonMessage(ws);
      ws.send(JSON.stringify({ type: 'join-room', roomId: 'room-shutdown', peerId: 'peer-1' }));
      assert.deepEqual(await roomPeers, { type: 'room-peers', roomId: 'room-shutdown', peers: [] });

      const closed = new Promise<{ code: number; reason: string }>((resolveClose, rejectClose) => {
        const timer = setTimeout(() => rejectClose(new Error('Timed out waiting for WebSocket close')), 3000);
        ws.once('close', (code, reason) => {
          clearTimeout(timer);
          resolveClose({ code, reason: reason.toString() });
        });
      });

      const exited = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((resolveExit, rejectExit) => {
        const timer = setTimeout(() => rejectExit(new Error('Timed out waiting for server exit')), 3000);
        child.once('exit', (code, exitSignal) => {
          clearTimeout(timer);
          resolveExit({ code, signal: exitSignal });
        });
      });

      child.kill(signal);

      const closeResult = await closed;
      assert.equal(closeResult.code, 1001);
      assert.equal(closeResult.reason, 'Server shutting down');

      const exitResult = await exited;
      assert.equal(exitResult.code, 0);
      assert.equal(exitResult.signal, null);
    } finally {
      if (child.exitCode === null && child.signalCode === null) {
        child.kill('SIGKILL');
      }
    }
  });
}
