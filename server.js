'use strict';

// Relay server for the Voice Changer Call Android app.
// It does two jobs:
//   1. Lets people find each other in rooms (small JSON messages over WebSocket).
//   2. Forwards each caller's audio frames to the other people in the room.
// Audio frame from a caller: raw PCM, 16 kHz mono, 16-bit, 20 ms (640 bytes).
// Audio frame sent to others: [1 byte sender slot][same PCM bytes].

const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const APK_PATH = path.join(__dirname, 'voicecall.apk');
const MAX_PEERS = 4;
const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ'; // no I and O, so codes are easy to read aloud

const PAGE_HTML = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Voice Changer Call server</title>
<style>
  body{font-family:system-ui,-apple-system,sans-serif;background:#0f1420;color:#e8ecf8;max-width:640px;margin:40px auto;padding:0 20px;line-height:1.55}
  h1{color:#4fd1c5;margin-bottom:4px}
  a.btn{display:inline-block;background:#4fd1c5;color:#0f1420;font-weight:700;padding:14px 22px;border-radius:10px;text-decoration:none;margin:12px 0}
  code{background:#1c2438;padding:2px 6px;border-radius:4px}
  li{margin-bottom:6px}
  .dim{color:#9aa3bf;font-size:14px}
</style>
</head>
<body>
<h1>Voice Changer Call server</h1>
<p>This server is running. Install the app on your Android phone:</p>
<a class="btn" href="/voicecall.apk">Download voicecall.apk</a>
<h2>How to call</h2>
<ol>
  <li>Install the APK. Allow "install unknown apps" for your browser if asked.</li>
  <li>Open the app and allow the microphone.</li>
  <li>Tap <b>Create a room</b>. You get a 4-letter code.</li>
  <li>Your friend installs the same app, enters the code and taps <b>Join</b>.</li>
  <li>Talk. Change the voice from the "Voice" list at any time.</li>
</ol>
<p class="dim">The app talks to this server at <code id="wsurl"></code>. It is filled in by default, so most people do not need to change it.</p>
<script>document.getElementById('wsurl').textContent = (location.protocol === 'https:' ? 'wss://' : 'ws://') + location.host + '/ws';</script>
</body>
</html>`;

function createRelayServer() {
  const rooms = new Map(); // code -> { clients: Map(slot -> ws) }

  const httpServer = http.createServer((req, res) => {
    const url = (req.url || '/').split('?')[0];
    if (url === '/health') {
      res.writeHead(200, { 'Content-Type': 'text/plain' });
      res.end('ok');
      return;
    }
    if (url === '/voicecall.apk') {
      if (!fs.existsSync(APK_PATH)) {
        res.writeHead(404, { 'Content-Type': 'text/plain' });
        res.end('The APK is not on the server yet.');
        return;
      }
      const stat = fs.statSync(APK_PATH);
      res.writeHead(200, {
        'Content-Type': 'application/vnd.android.package-archive',
        'Content-Length': stat.size,
        'Content-Disposition': 'attachment; filename="voicecall.apk"',
      });
      fs.createReadStream(APK_PATH).pipe(res);
      return;
    }
    if (url === '/' || url === '/index.html') {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end(PAGE_HTML);
      return;
    }
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('Not found');
  });

  const wss = new WebSocketServer({ server: httpServer, path: '/ws', maxPayload: 16 * 1024 });

  function send(ws, obj) {
    if (ws.readyState === 1) ws.send(JSON.stringify(obj));
  }

  function newCode() {
    for (let attempt = 0; attempt < 200; attempt++) {
      let c = '';
      for (let i = 0; i < 4; i++) c += CODE_CHARS[Math.floor(Math.random() * CODE_CHARS.length)];
      if (!rooms.has(c)) return c;
    }
    return null;
  }

  wss.on('connection', (ws) => {
    ws.isAlive = true;
    ws.room = null;
    ws.slot = -1;
    ws.roomCode = '';

    ws.on('pong', () => { ws.isAlive = true; });

    ws.on('message', (data, isBinary) => {
      if (isBinary) {
        const room = ws.room;
        if (!room) return;
        const pcm = Buffer.isBuffer(data) ? data : Buffer.from(data);
        if (pcm.length === 0) return;
        const out = Buffer.allocUnsafe(1 + pcm.length);
        out[0] = ws.slot;
        pcm.copy(out, 1);
        for (const peer of room.clients.values()) {
          if (peer !== ws && peer.readyState === 1) peer.send(out, { binary: true });
        }
        return;
      }

      let msg;
      try {
        msg = JSON.parse(data.toString());
      } catch {
        return;
      }
      if (!msg || typeof msg.type !== 'string') return;
      if (ws.room) return; // already in a room

      if (msg.type === 'create') {
        const code = newCode();
        if (!code) {
          send(ws, { type: 'error', message: 'The server is full. Try again in a moment.' });
          return;
        }
        const room = { clients: new Map() };
        room.clients.set(0, ws);
        ws.room = room;
        ws.roomCode = code;
        ws.slot = 0;
        rooms.set(code, room);
        send(ws, { type: 'joined', code, slot: 0, peers: [] });
        return;
      }

      if (msg.type === 'join') {
        const code = String(msg.code || '').trim().toUpperCase();
        const room = rooms.get(code);
        if (!room) {
          send(ws, { type: 'error', message: 'Room not found. Check the 4-letter code.' });
          return;
        }
        if (room.clients.size >= MAX_PEERS) {
          send(ws, { type: 'error', message: 'This room is full.' });
          return;
        }
        let slot = 0;
        while (room.clients.has(slot)) slot++;
        const existing = [...room.clients.keys()];
        room.clients.set(slot, ws);
        ws.room = room;
        ws.roomCode = code;
        ws.slot = slot;
        send(ws, { type: 'joined', code, slot, peers: existing });
        for (const peer of room.clients.values()) {
          if (peer !== ws) send(peer, { type: 'peer-joined', slot });
        }
      }
    });

    ws.on('close', () => {
      const room = ws.room;
      if (!room) return;
      const slot = ws.slot;
      const code = ws.roomCode;
      room.clients.delete(slot);
      for (const peer of room.clients.values()) send(peer, { type: 'peer-left', slot });
      if (room.clients.size === 0) rooms.delete(code);
      ws.room = null;
      ws.slot = -1;
    });

    ws.on('error', () => {});
  });

  // Drop connections that stopped answering, so rooms do not fill with ghosts.
  const heartbeat = setInterval(() => {
    for (const ws of wss.clients) {
      if (!ws.isAlive) {
        ws.terminate();
        continue;
      }
      ws.isAlive = false;
      ws.ping();
    }
  }, 30000);
  heartbeat.unref();
  wss.on('close', () => clearInterval(heartbeat));

  return { httpServer, wss, rooms };
}

if (require.main === module) {
  const port = Number(process.env.PORT || 3000);
  const { httpServer } = createRelayServer();
  httpServer.listen(port, '0.0.0.0', () => {
    console.log(`Voice Changer Call relay listening on http://0.0.0.0:${port}`);
  });
}

module.exports = { createRelayServer };
