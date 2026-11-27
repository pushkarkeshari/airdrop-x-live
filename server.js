// AirDrop-X v5.0 - Hyper LAN TCP Streaming (50-200+ MB/s) + Tuned Multi-Lane WebRTC P2P + Multi-Device + Multi-File
const express = require('express');
const http = require('http');
const os = require('os');
const { Server } = require('socket.io');
const path = require('path');

const app = express();
const server = http.createServer(app);
// Tune HTTP server timeouts for huge multi-GB local transfers
server.requestTimeout = 0;
server.headersTimeout = 60000;
server.keepAliveTimeout = 65000;

const io = new Server(server, {
  cors: { origin: '*', methods: ['GET', 'POST'] },
  maxHttpBufferSize: 8 * 1024 * 1024,
  pingTimeout: 30000,
  pingInterval: 10000,
  perMessageDeflate: false
});

const PORT = process.env.PORT || 3000;

app.use(express.static(path.join(__dirname, 'public')));

app.get('/health', (_req, res) => {
  res.json({ status: 'ok', rooms: rooms.size, activeStreams: activeStreams.size });
});

// ============================================================================
// Zero-Storage Hyper-Speed TCP Streaming Pipe (1-to-1 and 1-to-N Broadcast)
// Streams raw file bytes directly from Sender POST -> Receiver GET in RAM/kernel
// buffers (0 bytes written to disk). Achieves 50-300+ MB/s on LAN/localhost.
// ============================================================================
const activeStreams = new Map(); // transferId -> StreamSession

function cleanupStream(transferId) {
  const session = activeStreams.get(transferId);
  if (!session) return;
  if (session.waitTimer) clearTimeout(session.waitTimer);
  activeStreams.delete(transferId);
}

// Receiver connects here to pull the live TCP stream
app.get('/api/stream/:transferId/:peerId', (req, res) => {
  const { transferId, peerId } = req.params;
  const session = activeStreams.get(transferId);
  if (!session) {
    return res.status(404).send('Transfer session not found or expired.');
  }

  if (req.socket) req.socket.setNoDelay(true);
  if (res.socket) res.socket.setNoDelay(true);

  res.setHeader('Content-Type', session.mimeType || 'application/octet-stream');
  if (session.fileSize >= 0) {
    res.setHeader('Content-Length', String(session.fileSize));
  }
  res.setHeader('Cache-Control', 'no-store');
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.flushHeaders();

  session.receivers.set(peerId, res);

  res.on('close', () => {
    session.receivers.delete(peerId);
    if (session.receivers.size === 0 && session.uploadReq && !session.completed) {
      try { session.uploadReq.destroy(); } catch (_) {}
      cleanupStream(transferId);
    }
  });

  // If sender POST is already waiting and all expected receivers have connected, start pumping!
  if (session.startPumpIfReady) {
    session.startPumpIfReady();
  }
});

// Sender streams raw file bytes here via XHR/fetch POST
app.post('/api/stream/:transferId', (req, res) => {
  const { transferId } = req.params;
  const session = activeStreams.get(transferId);
  if (!session) {
    return res.status(404).json({ ok: false, error: 'Stream session not registered.' });
  }

  if (req.socket) req.socket.setNoDelay(true);
  session.uploadReq = req;
  session.uploadRes = res;

  // Pause incoming stream until receivers are connected (or short grace timeout expires)
  req.pause();

  const beginPiping = () => {
    if (session.started) return;
    session.started = true;
    if (session.waitTimer) { clearTimeout(session.waitTimer); session.waitTimer = null; }

    if (session.receivers.size === 0) {
      cleanupStream(transferId);
      if (!res.headersSent) res.status(410).json({ ok: false, error: 'No receivers connected.' });
      return;
    }

    const targets = [...session.receivers.values()];
    let backpressureCount = 0;

    req.on('data', (chunk) => {
      let needPause = false;
      for (const r of targets) {
        if (r.destroyed || r.writableEnded) continue;
        const ok = r.write(chunk);
        if (!ok) {
          needPause = true;
          backpressureCount++;
          r.once('drain', () => {
            backpressureCount = Math.max(0, backpressureCount - 1);
            if (backpressureCount === 0 && !req.destroyed) req.resume();
          });
        }
      }
      if (needPause) req.pause();
    });

    req.on('end', () => {
      session.completed = true;
      for (const r of targets) {
        if (!r.destroyed && !r.writableEnded) r.end();
      }
      cleanupStream(transferId);
      if (!res.headersSent) res.json({ ok: true });
    });

    req.on('error', () => {
      for (const r of targets) {
        if (!r.destroyed) r.destroy();
      }
      cleanupStream(transferId);
      if (!res.headersSent) res.status(500).json({ ok: false });
    });

    req.resume();
  };

  session.startPumpIfReady = () => {
    if (session.receivers.size >= session.expectedPeers.size) {
      beginPiping();
    }
  };

  if (session.receivers.size >= session.expectedPeers.size) {
    beginPiping();
  } else {
    // Wait up to 4 seconds for all receivers to open GET stream, then start with whoever connected
    session.waitTimer = setTimeout(beginPiping, 4000);
  }
});

// ============================================================================
// Rooms & Socket.io Signaling
// ============================================================================
const rooms = new Map();

function generateRoomCode() {
  let code;
  do {
    code = Math.floor(100000 + Math.random() * 900000).toString();
  } while (rooms.has(code));
  return code;
}

function arePeersInSameRoom(socketA, targetId) {
  if (!socketA.currentRoom || !targetId) return false;
  const room = rooms.get(socketA.currentRoom);
  if (!room) return false;
  const aInRoom = room.host === socketA.id || room.guests.has(socketA.id);
  const bInRoom = room.host === targetId || room.guests.has(targetId);
  return aInRoom && bInRoom;
}

function getLocalIPv4Addresses() {
  const interfaces = os.networkInterfaces();
  const addresses = [];
  for (const name of Object.keys(interfaces)) {
    for (const iface of interfaces[name] || []) {
      if (iface.family === 'IPv4' && !iface.internal) {
        addresses.push(iface.address);
      }
    }
  }
  return addresses;
}

function leaveCurrentRoom(socket) {
  if (!socket.currentRoom) return;
  const roomCode = socket.currentRoom;
  const room = rooms.get(roomCode);
  if (room) {
    if (room.host === socket.id) {
      socket.to(roomCode).emit('session-terminated');
      rooms.delete(roomCode);
      console.log(`[Room Terminated] Host left. Room ${roomCode} deleted.`);
    } else {
      room.guests.delete(socket.id);
      if (room.host) io.to(room.host).emit('peer-left', { peerId: socket.id });
      console.log(`[Guest Left] ${socket.id} left Room ${roomCode}`);
    }
  }
  socket.leave(roomCode);
  socket.currentRoom = null;
}

io.on('connection', (socket) => {
  console.log(`[+] Connected: ${socket.id}`);

  socket.on('create-room', (data, callback) => {
    let mode = 'multi';
    if (typeof data === 'function') { callback = data; }
    else if (data && data.mode) { mode = data.mode; }

    leaveCurrentRoom(socket);
    const roomCode = generateRoomCode();
    socket.join(roomCode);
    rooms.set(roomCode, { host: socket.id, guests: new Set(), mode });
    socket.currentRoom = roomCode;
    console.log(`[Room Created] ${roomCode} by ${socket.id} (mode: ${mode})`);
    if (typeof callback === 'function') callback({ success: true, roomCode });
  });

  socket.on('join-room', ({ roomCode }, callback) => {
    const code = String(roomCode || '').trim();
    if (!code || code.length !== 6 || isNaN(code)) {
      return typeof callback === 'function' && callback({ success: false, message: 'Invalid 6-digit code.' });
    }
    const room = rooms.get(code);
    if (!room) {
      return typeof callback === 'function' && callback({ success: false, message: 'Room does not exist or has expired.' });
    }
    if (room.mode === 'single' && room.guests.size >= 1 && !room.guests.has(socket.id)) {
      return typeof callback === 'function' && callback({ success: false, message: 'Room is full (1-to-1 mode only).' });
    }
    if (room.host === socket.id) {
      return typeof callback === 'function' && callback({ success: false, message: 'You cannot join your own room from the same tab.' });
    }
    if (room.guests.has(socket.id)) {
      io.to(room.host).emit('peer-joined', { peerId: socket.id });
      return typeof callback === 'function' && callback({ success: true, roomCode: code, hostId: room.host });
    }

    leaveCurrentRoom(socket);
    socket.join(code);
    room.guests.add(socket.id);
    socket.currentRoom = code;
    console.log(`[Guest Joined] ${socket.id} joined Room ${code}`);

    if (typeof callback === 'function') callback({ success: true, roomCode: code, hostId: room.host });
    io.to(room.host).emit('peer-joined', { peerId: socket.id });
  });

  socket.on('leave-room', (callback) => {
    leaveCurrentRoom(socket);
    if (typeof callback === 'function') callback({ success: true });
  });

  // Register a Hyper LAN TCP stream session (zero disk storage)
  socket.on('http-stream-init', ({ transferId, targetPeers, fileIndex, totalFiles, name, size, mimeType, totalBatchSize, batchOffset }, callback) => {
    const validPeers = (targetPeers || []).filter((pid) => arePeersInSameRoom(socket, pid));
    if (validPeers.length === 0) {
      return typeof callback === 'function' && callback({ ok: false, error: 'No valid peers in room.' });
    }

    const session = {
      transferId,
      senderId: socket.id,
      expectedPeers: new Set(validPeers),
      receivers: new Map(),
      fileName: name,
      fileSize: size,
      mimeType,
      started: false,
      completed: false,
      waitTimer: null,
      uploadReq: null,
      uploadRes: null,
      startPumpIfReady: null
    };
    activeStreams.set(transferId, session);

    // Notify every target receiver to open GET /api/stream/:transferId/:peerId immediately
    for (const pid of validPeers) {
      io.to(pid).emit('http-stream-incoming', {
        sender: socket.id,
        transferId,
        peerId: pid,
        fileIndex,
        totalFiles,
        name,
        size,
        mimeType,
        totalBatchSize,
        batchOffset
      });
    }

    if (typeof callback === 'function') callback({ ok: true, peers: validPeers });
  });

  socket.on('http-stream-cancel', ({ transferId, targetPeers }) => {
    const session = activeStreams.get(transferId);
    if (session && session.senderId === socket.id) {
      if (session.uploadReq) try { session.uploadReq.destroy(); } catch (_) {}
      for (const r of session.receivers.values()) try { r.destroy(); } catch (_) {}
      cleanupStream(transferId);
    }
    for (const pid of (targetPeers || [])) {
      if (arePeersInSameRoom(socket, pid)) {
        io.to(pid).emit('http-stream-cancelled', { sender: socket.id });
      }
    }
  });

  socket.on('http-batch-event', ({ targetPeers, event }) => {
    for (const pid of (targetPeers || [])) {
      if (arePeersInSameRoom(socket, pid)) {
        io.to(pid).emit('http-batch-event', { sender: socket.id, event });
      }
    }
  });

  // Live Session Chat — instant delivery to all devices in the same room (never blocked by file transfers)
  socket.on('chat-message', ({ text, senderLabel, timestamp }) => {
    if (!socket.currentRoom) return;
    const cleanText = String(text || '').trim().slice(0, 4000);
    if (!cleanText) return;
    const room = rooms.get(socket.currentRoom);
    if (!room) return;
    const isHost = room.host === socket.id;
    socket.to(socket.currentRoom).emit('chat-message', {
      senderId: socket.id,
      senderLabel: senderLabel || (isHost ? 'Host' : `Device ${socket.id.substring(0, 6).toUpperCase()}`),
      isHost,
      text: cleanText,
      timestamp: timestamp || Date.now()
    });
  });

  // WebRTC multi-lane signaling
  socket.on('signal', ({ target, signalData }) => {
    if (arePeersInSameRoom(socket, target)) {
      io.to(target).emit('signal', { sender: socket.id, signalData });
    }
  });

  socket.on('request-ice-restart', ({ target, lane }) => {
    if (arePeersInSameRoom(socket, target)) {
      io.to(target).emit('request-ice-restart', { sender: socket.id, lane: lane || 0 });
    }
  });

  socket.on('relay-activate', ({ target }) => {
    if (arePeersInSameRoom(socket, target)) {
      io.to(target).emit('relay-activate', { sender: socket.id });
    }
  });

  socket.on('relay-message', ({ target, payload }, ack) => {
    if (arePeersInSameRoom(socket, target)) {
      io.to(target).emit('relay-message', { sender: socket.id, payload });
      if (typeof ack === 'function') ack({ ok: true });
    } else if (typeof ack === 'function') {
      ack({ ok: false });
    }
  });

  socket.on('disconnect', () => {
    console.log(`[-] Disconnected: ${socket.id}`);
    leaveCurrentRoom(socket);
  });
});

server.listen(PORT, '0.0.0.0', () => {
  const lanIps = getLocalIPv4Addresses();
  console.log(`================================================`);
  console.log(`🚀 AirDrop-X v5.0 Hyper-Speed running on http://localhost:${PORT}`);
  lanIps.forEach((ip) => {
    console.log(`📡 Same-Network URL: http://${ip}:${PORT}`);
  });
  console.log(`================================================`);
});
