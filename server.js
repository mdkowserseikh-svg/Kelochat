const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: '*',
    methods: ['GET', 'POST']
  }
});

app.use(express.static(path.join(__dirname, 'public')));

// In-memory queues & state (human-only real-time matching)
const waitingQueues = {
  worldwide: [],
  bangladesh: []
};

const userState = new Map(); // socketId -> { status, region, roomId, lastMessageAt, lastConnectAt, strikes }

const BAD_WORDS = [
  'fuck', 'shit', 'bitch', 'asshole', 'bastard', 'dick', 'pussy', 'slut', 'whore',
  'madarchod', 'bhenchod', 'mc', 'bc', 'chutiya', 'sala', 'kuttar baccha', 'khanki'
];

const LINK_REGEX = /(https?:\/\/|www\.|t\.me\/|discord\.gg\/|wa\.me\/|chat\.whatsapp\.com\/|facebook\.com\/share\/|m\.me\/)/i;
const ALLOWED_SOCIAL_REGEX = /(?:https?:\/\/)?(?:www\.|m\.)?(?:facebook\.com|fb\.com|chat\.whatsapp\.com|wa\.me)\/[^\s]+/i;

function normalizeText(str = '') {
  return String(str)
    .toLowerCase()
    .replace(/[^a-z0-9\u0980-\u09ff\s:/.-]/g, ' ')
    .replace(/\s+/g, ' ')
    .trim();
}

function containsBadWord(text = '') {
  const clean = normalizeText(text);
  const compact = clean.replace(/[\s._-]+/g, '');
  return BAD_WORDS.some((word) => {
    const pattern = new RegExp(`(^|\\s)${word.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}(\\s|$)`, 'i');
    return pattern.test(clean) || compact.includes(word.replace(/\s+/g, ''));
  });
}

function hasDisallowedLink(text = '') {
  const tokens = String(text).split(/\s+/);
  for (const token of tokens) {
    if (LINK_REGEX.test(token)) {
      if (!ALLOWED_SOCIAL_REGEX.test(token)) {
        return true;
      }
    }
  }
  return false;
}

function removeFromQueues(socketId) {
  for (const region of Object.keys(waitingQueues)) {
    const idx = waitingQueues[region].indexOf(socketId);
    if (idx !== -1) {
      waitingQueues[region].splice(idx, 1);
    }
  }
}

function broadcastOnlineCount() {
  io.emit('online_count', { count: io.engine.clientsCount });
}

function disconnectPair(socketId, reason = 'Partner disconnected.') {
  const state = userState.get(socketId);
  if (!state || !state.roomId) return;

  const roomId = state.roomId;
  const room = io.sockets.adapter.rooms.get(roomId);

  if (room) {
    for (const peerId of room) {
      if (peerId !== socketId) {
        const peerSocket = io.sockets.sockets.get(peerId);
        const peerState = userState.get(peerId);
        if (peerSocket) {
          peerSocket.leave(roomId);
          peerSocket.emit('partner_left', { reason });
        }
        if (peerState) {
          peerState.status = 'idle';
          peerState.roomId = null;
        }
      }
    }
  }

  const selfSocket = io.sockets.sockets.get(socketId);
  if (selfSocket) {
    selfSocket.leave(roomId);
  }
  state.status = 'idle';
  state.roomId = null;
}

function tryMatch(socket, region) {
  const normalizedRegion = region === 'bangladesh' ? 'bangladesh' : 'worldwide';
  const state = userState.get(socket.id);
  if (!state) return;

  const now = Date.now();
  if (state.lastConnectAt && now - state.lastConnectAt < 1500) {
    socket.emit('system_notice', { message: 'Please wait a moment before searching again.' });
    return;
  }
  state.lastConnectAt = now;

  if (state.roomId) {
    disconnectPair(socket.id, 'Partner switched chat.');
  }
  removeFromQueues(socket.id);

  const queue = waitingQueues[normalizedRegion];
  while (queue.length > 0) {
    const partnerId = queue.shift();
    if (!partnerId || partnerId === socket.id) continue;

    const partnerSocket = io.sockets.sockets.get(partnerId);
    const partnerState = userState.get(partnerId);
    if (!partnerSocket || !partnerState || partnerState.status !== 'searching') continue;

    const roomId = `room_${socket.id}_${partnerId}_${Date.now()}`;
    socket.join(roomId);
    partnerSocket.join(roomId);

    state.status = 'matched';
    state.region = normalizedRegion;
    state.roomId = roomId;

    partnerState.status = 'matched';
    partnerState.region = normalizedRegion;
    partnerState.roomId = roomId;

    io.to(roomId).emit('matched', {
      roomId,
      region: normalizedRegion,
      owner: "Kawsar 'Kelo'"
    });
    return;
  }

  state.status = 'searching';
  state.region = normalizedRegion;
  state.roomId = null;
  queue.push(socket.id);
  socket.emit('searching', { region: normalizedRegion });
}

io.on('connection', (socket) => {
  userState.set(socket.id, {
    status: 'idle',
    region: 'worldwide',
    roomId: null,
    lastMessageAt: 0,
    lastConnectAt: 0,
    strikes: 0
  });

  socket.emit('brand_info', {
    name: 'KeloChat',
    owner: "Kawsar 'Kelo'"
  });
  broadcastOnlineCount();

  socket.on('find_partner', (payload = {}) => {
    const region = payload && payload.region === 'bangladesh' ? 'bangladesh' : 'worldwide';
    tryMatch(socket, region);
  });

  socket.on('send_message', (payload = {}) => {
    const state = userState.get(socket.id);
    if (!state || state.status !== 'matched' || !state.roomId) {
      socket.emit('system_notice', { message: 'You are not connected to anyone right now.' });
      return;
    }

    const now = Date.now();
    if (now - state.lastMessageAt < 650) {
      socket.emit('system_notice', { message: 'Slow down! Too many messages.' });
      return;
    }
    state.lastMessageAt = now;

    const rawText = typeof payload === 'string' ? payload : payload.text;
    const text = String(rawText || '').trim();
    if (!text) return;
    if (text.length > 800) {
      socket.emit('system_notice', { message: 'Message too long (max 800 characters).' });
      return;
    }

    if (containsBadWord(text)) {
      state.strikes += 1;
      socket.emit('system_notice', { message: 'Message blocked due to inappropriate language.' });
      if (state.strikes >= 4) {
        disconnectPair(socket.id, 'Chat ended due to repeated policy violations.');
        socket.emit('idle');
      }
      return;
    }

    if (hasDisallowedLink(text)) {
      socket.emit('system_notice', {
        message: 'Only Facebook and WhatsApp links are allowed.'
      });
      return;
    }

    socket.to(state.roomId).emit('receive_message', {
      text,
      timestamp: now
    });
    socket.emit('message_sent', {
      text,
      timestamp: now
    });
  });

  socket.on('typing', (isTyping) => {
    const state = userState.get(socket.id);
    if (state && state.status === 'matched' && state.roomId) {
      socket.to(state.roomId).emit('partner_typing', Boolean(isTyping));
    }
  });

  socket.on('next_partner', (payload = {}) => {
    const state = userState.get(socket.id);
    const region = (payload && payload.region) || (state && state.region) || 'worldwide';
    disconnectPair(socket.id, 'Partner moved to the next person.');
    tryMatch(socket, region);
  });

  socket.on('stop_chat', () => {
    removeFromQueues(socket.id);
    disconnectPair(socket.id, 'Partner ended the chat.');
    const state = userState.get(socket.id);
    if (state) state.status = 'idle';
    socket.emit('idle');
  });

  socket.on('disconnect', () => {
    removeFromQueues(socket.id);
    disconnectPair(socket.id, 'Partner disconnected.');
    userState.delete(socket.id);
    broadcastOnlineCount();
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`KeloChat running on http://localhost:${PORT}`);
});
