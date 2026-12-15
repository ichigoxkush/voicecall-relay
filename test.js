'use strict';

// Small end-to-end test for the relay server. Run with: npm test

const assert = require('assert');
const { WebSocket } = require('ws');
const { createRelayServer } = require('./server');

function open(url) {
  const ws = new WebSocket(url);
  const inbox = [];
  const waiters = [];

  ws.on('message', (data, isBinary) => {
    const item = isBinary
      ? { binary: Buffer.from(data) }
      : { json: JSON.parse(data.toString()) };
    const w = waiters.shift();
    if (w) w(item);
    else inbox.push(item);
  });
  ws.on('error', () => {});

  const api = {
    ws,
    opened: new Promise((resolve, reject) => {
      ws.on('open', resolve);
      ws.on('error', reject);
    }),
    next(timeout = 3000) {
      if (inbox.length) return Promise.resolve(inbox.shift());
      return new Promise((resolve, reject) => {
        const t = setTimeout(() => reject(new Error('timeout waiting for message')), timeout);
        waiters.push((item) => {
          clearTimeout(t);
          resolve(item);
        });
      });
    },
    async expectJson(type) {
      const item = await api.next();
      assert(item.json, 'expected JSON but got ' + JSON.stringify(item));
      assert.strictEqual(item.json.type, type, 'expected ' + type + ' but got ' + JSON.stringify(item.json));
      return item.json;
    },
    send(obj) {
      ws.send(JSON.stringify(obj));
    },
    sendBin(buf) {
      ws.send(buf, { binary: true });
    },
    close() {
      ws.close();
    },
  };
  return api;
}

async function main() {
  const { httpServer } = createRelayServer();
  await new Promise((resolve) => httpServer.listen(0, '127.0.0.1', resolve));
  const port = httpServer.address().port;
  const url = `ws://127.0.0.1:${port}/ws`;

  // 1. Create a room.
  const a = open(url);
  await a.opened;
  a.send({ type: 'create' });
  const joinedA = await a.expectJson('joined');
  assert.match(joinedA.code, /^[A-HJ-NP-Z]{4}$/);
  assert.strictEqual(joinedA.slot, 0);
  assert.deepStrictEqual(joinedA.peers, []);
  console.log('create room:', joinedA.code);

  // 2. Join with a wrong code.
  const b = open(url);
  await b.opened;
  b.send({ type: 'join', code: 'ZZZZ' });
  const err = await b.expectJson('error');
  assert.match(err.message, /not found/i);
  console.log('wrong code ->', err.message);

  // 3. Join with the right code (lower case is fine).
  b.send({ type: 'join', code: joinedA.code.toLowerCase() });
  const joinedB = await b.expectJson('joined');
  assert.strictEqual(joinedB.slot, 1);
  assert.deepStrictEqual(joinedB.peers, [0]);
  const peerJoin = await a.expectJson('peer-joined');
  assert.strictEqual(peerJoin.slot, 1);
  console.log('join ok, slots:', joinedA.slot, joinedB.slot);

  // 4. Audio from A reaches B, tagged with A's slot.
  const frameA = Buffer.alloc(640);
  for (let i = 0; i < frameA.length; i++) frameA[i] = i % 251;
  a.sendBin(frameA);
  const gotB = await b.next();
  assert(gotB.binary, 'expected binary audio');
  assert.strictEqual(gotB.binary.length, 641);
  assert.strictEqual(gotB.binary[0], 0, 'slot byte should be A (0)');
  assert(gotB.binary.subarray(1).equals(frameA), 'payload must match');

  // 5. Audio from B reaches A, tagged with B's slot.
  const frameB = Buffer.alloc(640, 7);
  b.sendBin(frameB);
  const gotA = await a.next();
  assert(gotA.binary, 'expected binary audio');
  assert.strictEqual(gotA.binary.length, 641);
  assert.strictEqual(gotA.binary[0], 1, 'slot byte should be B (1)');
  assert(gotA.binary.subarray(1).equals(frameB), 'payload must match');
  console.log('audio relay ok in both directions');

  // 6. A third caller joins and hears both sides.
  const c = open(url);
  await c.opened;
  c.send({ type: 'join', code: joinedA.code });
  const joinedC = await c.expectJson('joined');
  assert.strictEqual(joinedC.slot, 2);
  await a.expectJson('peer-joined');
  await b.expectJson('peer-joined');
  a.sendBin(frameA);
  const cGotA = await c.next();
  assert.strictEqual(cGotA.binary[0], 0);
  assert(cGotA.binary.subarray(1).equals(frameA));
  console.log('3-way room ok');

  // 7. Leaving announces peer-left to the rest.
  b.close();
  const left = await a.expectJson('peer-left');
  assert.strictEqual(left.slot, 1);
  await c.expectJson('peer-left');
  console.log('peer-left ok');

  // 8. Room is free again when everyone leaves.
  a.close();
  c.close();
  await new Promise((r) => setTimeout(r, 200));
  assert.strictEqual(a.ws.readyState, WebSocket.CLOSED);
  const d = open(url);
  await d.opened;
  d.send({ type: 'join', code: joinedA.code });
  const err2 = await d.expectJson('error');
  assert.match(err2.message, /not found/i);
  console.log('empty room removed ok');

  d.close();
  wssClose();

  function wssClose() {
    httpServer.closeAllConnections && httpServer.closeAllConnections();
    httpServer.close();
  }
  console.log('ALL SERVER TESTS PASSED');
}

main().catch((e) => {
  console.error('SERVER TEST FAILED:', e);
  process.exit(1);
});
