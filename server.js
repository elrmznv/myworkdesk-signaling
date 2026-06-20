// signaling-server/server.js
//
// Minimal WebSocket signaling relay for the WebRTC handshake only.
// No video/input data ever passes through this server -- it just relays
// small SDP offer/answer + ICE candidate JSON blobs between exactly two
// peers who share the same "token" (room code). 100% free to run:
//
//   - Render.com "Web Service" free tier (this file is ready for that)
//   - or any other free Node host (Railway, Fly.io, Cyclic, etc.)
//
// Deploy notes for Render free tier:
//   - Build command:  npm install
//   - Start command:  node server.js
//   - Free tier sleeps after 15 min idle -> first connection after sleep
//     takes ~30-50s to wake up. This only delays the initial handshake,
//     never the actual video stream (which is direct P2P).

const WebSocket = require('ws');

const PORT = process.env.PORT || 8080;
const wss = new WebSocket.Server({ port: PORT });

// token -> { host: ws|null, client: ws|null }
const rooms = new Map();

function getRoom(token) {
  if (!rooms.has(token)) rooms.set(token, { host: null, client: null });
  return rooms.get(token);
}

function cleanupRoom(token) {
  const room = rooms.get(token);
  if (room && !room.host && !room.client) rooms.delete(token);
}

wss.on('connection', (ws) => {
  ws.token = null;
  ws.role = null;
  ws.isAlive = true;

  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw);
    } catch {
      return; // ignore malformed input
    }

    // First message from any client must be a 'join'
    if (msg.type === 'join') {
      const { token, role } = msg; // role: 'host' | 'client'
      if (!token || (role !== 'host' && role !== 'client')) return;

      const room = getRoom(token);
      if (room[role]) {
        // Slot already taken -> reject
        ws.send(JSON.stringify({ type: 'error', message: 'Room slot already in use' }));
        return;
      }

      room[role] = ws;
      ws.token = token;
      ws.role = role;
      ws.send(JSON.stringify({ type: 'joined', role }));

      // Notify the other peer if already waiting
      const other = role === 'host' ? room.client : room.host;
      if (other) {
        other.send(JSON.stringify({ type: 'peer-ready' }));
        ws.send(JSON.stringify({ type: 'peer-ready' }));
      }
      return;
    }

    // All other messages (offer/answer/ice-candidate) are simply relayed
    // verbatim to the other peer in the same room.
    if (!ws.token || !ws.role) return;
    const room = rooms.get(ws.token);
    if (!room) return;
    const other = ws.role === 'host' ? room.client : room.host;
    if (other && other.readyState === WebSocket.OPEN) {
      other.send(JSON.stringify(msg));
    }
  });

  ws.on('close', () => {
    if (ws.token) {
      const room = rooms.get(ws.token);
      if (room) {
        if (room.host === ws) room.host = null;
        if (room.client === ws) room.client = null;
        const other = room.host || room.client;
        if (other) other.send(JSON.stringify({ type: 'peer-left' }));
        cleanupRoom(ws.token);
      }
    }
  });
});

// Keep-alive heartbeat: detect and drop dead sockets every 30s so a
// silently dropped connection doesn't leave a room permanently "occupied".
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

console.log(`[signaling] listening on port ${PORT}`);
