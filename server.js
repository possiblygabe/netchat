#!/usr/bin/env node
// netChat server — no dependencies, pure Node.js built-ins
const http = require('http');
const net = require('net');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

const PORT = process.env.PORT || 3000;

// ── In-memory state ──────────────────────────────────────────────────────────
const rooms = new Map();   // id → { id, name, creator, created, messages: [] }
const clients = new Map(); // ws → { name, roomId }

function makeId() {
  return crypto.randomBytes(4).toString('hex');
}

// ── Minimal WebSocket server (RFC 6455) ──────────────────────────────────────
function wsHandshake(req, socket) {
  const key = req.headers['sec-websocket-key'];
  const accept = crypto
    .createHash('sha1')
    .update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11')
    .digest('base64');
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
  );
}

function wsRead(buf) {
  if (buf.length < 2) return null;
  const fin = (buf[0] & 0x80) !== 0;
  const opcode = buf[0] & 0x0f;
  const masked = (buf[1] & 0x80) !== 0;
  let len = buf[1] & 0x7f;
  let offset = 2;
  if (len === 126) { len = buf.readUInt16BE(2); offset = 4; }
  else if (len === 127) { len = Number(buf.readBigUInt64BE(2)); offset = 10; }
  if (buf.length < offset + (masked ? 4 : 0) + len) return null;
  let payload;
  if (masked) {
    const mask = buf.slice(offset, offset + 4);
    offset += 4;
    payload = Buffer.alloc(len);
    for (let i = 0; i < len; i++) payload[i] = buf[offset + i] ^ mask[i % 4];
  } else {
    payload = buf.slice(offset, offset + len);
  }
  return { opcode, payload, total: offset + len };
}

function wsWrite(socket, data) {
  const payload = Buffer.from(typeof data === 'string' ? data : JSON.stringify(data));
  const len = payload.length;
  let header;
  if (len < 126) {
    header = Buffer.alloc(2);
    header[0] = 0x81; header[1] = len;
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x81; header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x81; header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  socket.write(Buffer.concat([header, payload]));
}

function broadcast(roomId, msg, excludeSocket) {
  for (const [sock, info] of clients) {
    if (info.roomId === roomId && sock !== excludeSocket) {
      wsWrite(sock, msg);
    }
  }
}

function roomList() {
  return [...rooms.values()].map(r => ({
    id: r.id,
    name: r.name,
    creator: r.creator,
    members: [...clients.values()].filter(c => c.roomId === r.id).length,
    msgCount: r.messages.length,
    created: r.created
  }));
}

function handleMessage(socket, raw) {
  let msg;
  try { msg = JSON.parse(raw); } catch { return; }
  const info = clients.get(socket) || {};

  switch (msg.type) {

    case 'set_name': {
      const name = String(msg.name || '').replace(/[^a-zA-Z0-9_\-]/g, '').slice(0, 20);
      if (!name) return wsWrite(socket, { type: 'error', text: 'Invalid name' });
      clients.set(socket, { ...info, name });
      wsWrite(socket, { type: 'named', name });
      wsWrite(socket, { type: 'rooms', rooms: roomList() });
      break;
    }

    case 'get_rooms': {
      wsWrite(socket, { type: 'rooms', rooms: roomList() });
      break;
    }

    case 'create_room': {
      if (!info.name) return;
      const rname = String(msg.name || '').trim().slice(0, 40);
      if (!rname) return wsWrite(socket, { type: 'error', text: 'Room name required' });
      const id = makeId();
      rooms.set(id, { id, name: rname, creator: info.name, created: Date.now(), messages: [] });
      // broadcast updated room list to everyone in lobby
      for (const [sock, si] of clients) {
        if (!si.roomId) wsWrite(sock, { type: 'rooms', rooms: roomList() });
      }
      wsWrite(socket, { type: 'room_created', id, name: rname });
      break;
    }

    case 'join_room': {
      if (!info.name) return;
      const room = rooms.get(msg.id);
      if (!room) return wsWrite(socket, { type: 'error', text: 'Room not found' });
      const prev = info.roomId;
      if (prev && prev !== msg.id) {
        broadcast(prev, { type: 'system', text: `${info.name} left` });
        clients.set(socket, { ...info, roomId: null });
      }
      clients.set(socket, { ...clients.get(socket), roomId: msg.id });
      broadcast(msg.id, { type: 'system', text: `${info.name} joined` });
      wsWrite(socket, {
        type: 'joined',
        id: room.id,
        name: room.name,
        history: room.messages.slice(-100)
      });
      break;
    }

    case 'leave_room': {
      if (!info.roomId) return;
      broadcast(info.roomId, { type: 'system', text: `${info.name} left` });
      clients.set(socket, { ...info, roomId: null });
      wsWrite(socket, { type: 'left' });
      wsWrite(socket, { type: 'rooms', rooms: roomList() });
      break;
    }

    case 'msg': {
      if (!info.name || !info.roomId) return;
      const room = rooms.get(info.roomId);
      if (!room) return;
      const text = String(msg.text || '').trim().slice(0, 500);
      if (!text) return;
      const entry = { who: info.name, text, ts: Date.now() };
      room.messages.push(entry);
      if (room.messages.length > 500) room.messages.shift();
      const out = { type: 'msg', ...entry };
      wsWrite(socket, out);
      broadcast(info.roomId, out, socket);
      break;
    }
  }
}

// ── HTTP server (serves the client HTML + handles WS upgrade) ────────────────
const clientHTML = fs.readFileSync(path.join(__dirname, 'client.html'), 'utf8');

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/html' });
  res.end(clientHTML);
});

server.on('upgrade', (req, socket, head) => {
  if (req.headers['upgrade'] !== 'websocket') {
    socket.destroy();
    return;
  }
  wsHandshake(req, socket);
  clients.set(socket, {});

  let buf = Buffer.alloc(0);
  socket.on('data', chunk => {
    buf = Buffer.concat([buf, chunk]);
    while (true) {
      const frame = wsRead(buf);
      if (!frame) break;
      buf = buf.slice(frame.total);
      if (frame.opcode === 0x8) { socket.destroy(); break; }
      if (frame.opcode === 0x1) handleMessage(socket, frame.payload.toString());
    }
  });

  socket.on('close', () => {
    const info = clients.get(socket);
    if (info && info.roomId) {
      broadcast(info.roomId, { type: 'system', text: `${info.name} disconnected` });
    }
    clients.delete(socket);
  });

  socket.on('error', () => {
    clients.delete(socket);
  });
});

server.listen(PORT, () => {
  const ifaces = require('os').networkInterfaces();
  const ips = [];
  for (const list of Object.values(ifaces)) {
    for (const i of list) {
      if (i.family === 'IPv4' && !i.internal) ips.push(i.address);
    }
  }
  console.log('\n  ╔══════════════════════════════════════╗');
  console.log(`  ║   netChat server running             ║`);
  console.log('  ╠══════════════════════════════════════╣');
  console.log(`  ║  Local:    http://localhost:${PORT}      ║`);
  for (const ip of ips) {
    console.log(`  ║  Network:  http://${ip}:${PORT}  ║`);
  }
  console.log('  ╠══════════════════════════════════════╣');
  console.log('  ║  Open the URL in any browser to chat ║');
  console.log('  ║  Share your Network IP with others   ║');
  console.log('  ╚══════════════════════════════════════╝\n');
});
