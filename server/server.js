'use strict';

const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const { WebSocket, WebSocketServer } = require('ws');

const ROOM_CODE = /^\d{6}$/;
const PLAYER_ID = /^[a-f0-9]{18}$/;
const MAX_PLAYERS = 10;
const MAX_MESSAGE_BYTES = 32 * 1024;
const MAX_ROOM_STATE_BYTES = 24 * 1024;
const MAX_MESSAGES_PER_SECOND = 40;
const PLAYER_FIELDS = new Set(['u', 'n', 'a', 'b', 'g', 'k']);
const PRESENCE_FIELDS = new Set(['h', 'x', 'm', 'in']);

function isRecord(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function send(socket, value) {
  if (socket.readyState === WebSocket.OPEN) {
    socket.send(JSON.stringify(value));
  }
}

function createGameServer({ allowedOrigins = process.env.ALLOWED_ORIGINS || '' } = {}) {
  const rooms = new Map();
  const origins = allowedOrigins.split(',').map(value => value.trim()).filter(Boolean);

  const server = http.createServer((request, response) => {
    const requestPath = new URL(request.url, 'http://localhost').pathname;
    if (request.method === 'GET' && (requestPath === '/' || requestPath === '/index.html')) {
      response.writeHead(200, {
        'content-type': 'text/html; charset=utf-8',
        'cache-control': 'no-cache',
        'x-content-type-options': 'nosniff'
      });
      fs.createReadStream(path.join(__dirname, '..', 'index.html')).pipe(response);
      return;
    }

    if (request.method === 'GET' && requestPath === '/health') {
      response.writeHead(200, { 'content-type': 'application/json; charset=utf-8' });
      response.end(JSON.stringify({ status: 'ok' }));
      return;
    }

    response.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' });
    response.end('Not found');
  });

  const webSockets = new WebSocketServer({ noServer: true, maxPayload: MAX_MESSAGE_BYTES });
  const heartbeat = setInterval(() => {
    for (const socket of webSockets.clients) {
      if (socket.readyState !== WebSocket.OPEN) continue;
      if (socket.isAlive === false) {
        socket.terminate();
      } else {
        socket.isAlive = false;
        socket.ping();
      }
    }
  }, 30000);
  heartbeat.unref();
  server.on('close', () => clearInterval(heartbeat));

  server.on('upgrade', (request, socket, head) => {
    const path = new URL(request.url, 'http://localhost').pathname;
    const origin = request.headers.origin || 'null';
    if (path !== '/ws' || (origins.length && !origins.includes(origin))) {
      socket.write('HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n');
      socket.destroy();
      return;
    }
    webSockets.handleUpgrade(request, socket, head, client => webSockets.emit('connection', client, request));
  });

  function snapshot(room) {
    return [...room.players.values()].map(player => ({ presence: player.presence }));
  }

  function publish(room) {
    const message = { type: 'peers', players: snapshot(room) };
    for (const player of room.players.values()) send(player.socket, message);
  }

  function closeRoom(room, except) {
    if (rooms.get(room.code) === room) rooms.delete(room.code);
    for (const player of room.players.values()) {
      if (player.socket === except) continue;
      send(player.socket, { type: 'room_closed' });
      player.socket.close(1000, 'room closed');
    }
    room.players.clear();
  }

  function removePlayer(state, socket) {
    const { room, playerId } = state;
    if (!room || room.players.get(playerId)?.socket !== socket) return;
    state.room = null;
    room.players.delete(playerId);

    if (room.hostId === playerId) {
      closeRoom(room, socket);
    } else if (room.players.size === 0) {
      if (rooms.get(room.code) === room) rooms.delete(room.code);
    } else {
      publish(room);
    }
  }

  function fail(socket, code) {
    send(socket, { type: 'error', code });
  }

  function joinRoom(socket, state, message) {
    if (state.room) return fail(socket, 'ALREADY_JOINED');
    if (!ROOM_CODE.test(message.room || '') || !PLAYER_ID.test(message.playerId || '')) {
      return fail(socket, 'INVALID_ROOM');
    }
    const presence = message.presence;
    if (!isRecord(presence) || presence.u !== message.playerId ||
        Object.keys(presence).some(key => !PLAYER_FIELDS.has(key)) ||
        typeof presence.n !== 'string' || !presence.n.trim() || presence.n.length > 14 ||
        !Number.isInteger(presence.a) || presence.a < 0 || presence.a > 9 ||
        typeof presence.k !== 'string' || presence.k.length > 256 ||
        (presence.b !== undefined && (typeof presence.b !== 'string' || presence.b.length > 40)) ||
        (presence.g !== undefined && (!Number.isInteger(presence.g) || presence.g < 0))) {
      return fail(socket, 'INVALID_PLAYER');
    }

    let room = rooms.get(message.room);
    if (!room) {
      if (message.host !== true) return fail(socket, 'ROOM_NOT_FOUND');
      room = { code: message.room, hostId: message.playerId, players: new Map() };
      rooms.set(room.code, room);
    } else if (message.host === true) {
      return fail(socket, 'ROOM_EXISTS');
    }

    if (room.players.has(message.playerId)) return fail(socket, 'PLAYER_ID_TAKEN');
    if (room.players.size >= MAX_PLAYERS) return fail(socket, 'ROOM_FULL');

    room.players.set(message.playerId, { socket, presence });
    state.room = room;
    state.playerId = message.playerId;
    send(socket, { type: 'joined', players: snapshot(room) });
    publish(room);
  }

  function updatePresence(socket, state, message) {
    const room = state.room;
    const player = room?.players.get(state.playerId);
    if (!player || player.socket !== socket || !isRecord(message.data)) {
      return fail(socket, 'NOT_IN_ROOM');
    }

    const keys = Object.keys(message.data);
    if (!keys.length || keys.some(key => !PRESENCE_FIELDS.has(key))) {
      return fail(socket, 'INVALID_PRESENCE');
    }
    if ((Object.hasOwn(message.data, 'h') || Object.hasOwn(message.data, 'x')) &&
        room.hostId !== state.playerId) {
      return fail(socket, 'HOST_ONLY');
    }
    if (Object.hasOwn(message.data, 'h') && !isRecord(message.data.h)) {
      return fail(socket, 'INVALID_ROOM_STATE');
    }
    if (Object.hasOwn(message.data, 'h') &&
        JSON.stringify(message.data.h).length > MAX_ROOM_STATE_BYTES) {
      return fail(socket, 'ROOM_STATE_TOO_LARGE');
    }
    if (Object.hasOwn(message.data, 'x') && !isRecord(message.data.x)) {
      return fail(socket, 'INVALID_ROOM_STATE');
    }
    if (Object.hasOwn(message.data, 'x') &&
        JSON.stringify(message.data.x).length > MAX_ROOM_STATE_BYTES) {
      return fail(socket, 'ROOM_STATE_TOO_LARGE');
    }
    if (Object.hasOwn(message.data, 'm')) {
      const chat = message.data.m;
      if (!Array.isArray(chat) || chat.length > 3 ||
          chat.some(item => !isRecord(item) || !Number.isFinite(item.t) ||
            typeof item.x !== 'string' || item.x.length > 60)) {
        return fail(socket, 'INVALID_CHAT');
      }
    }
    if (Object.hasOwn(message.data, 'in')) {
      const input = message.data.in;
      if (!isRecord(input) || !Number.isInteger(input.s) ||
          typeof input.v !== 'string' || input.v.length > 80) {
        return fail(socket, 'INVALID_INPUT');
      }
    }

    player.presence = { ...player.presence, ...message.data };
    publish(room);
  }

  webSockets.on('connection', socket => {
    const state = { room: null, playerId: null, windowStarted: Date.now(), messages: 0 };
    socket.isAlive = true;
    socket.on('pong', () => { socket.isAlive = true; });

    socket.on('message', (buffer, isBinary) => {
      const now = Date.now();
      if (now - state.windowStarted >= 1000) {
        state.windowStarted = now;
        state.messages = 0;
      }
      if (++state.messages > MAX_MESSAGES_PER_SECOND) {
        socket.close(1008, 'rate limit');
        return;
      }
      if (isBinary || buffer.length > MAX_MESSAGE_BYTES) {
        fail(socket, 'MESSAGE_TOO_LARGE');
        return;
      }

      let message;
      try {
        message = JSON.parse(buffer.toString());
      } catch {
        fail(socket, 'INVALID_MESSAGE');
        return;
      }
      if (!isRecord(message) || typeof message.type !== 'string') {
        fail(socket, 'INVALID_MESSAGE');
        return;
      }

      if (message.type === 'join') return joinRoom(socket, state, message);
      if (message.type === 'presence') return updatePresence(socket, state, message);
      if (message.type === 'leave') {
        removePlayer(state, socket);
        socket.close(1000, 'left room');
        return;
      }
      fail(socket, 'UNKNOWN_MESSAGE');
    });

    socket.on('close', () => removePlayer(state, socket));
    socket.on('error', error => console.error('WebSocket client error:', error.message));
  });

  return { server, webSockets, rooms };
}

if (require.main === module) {
  const { server } = createGameServer();
  const port = Number(process.env.PORT || 3000);
  const host = process.env.HOST || '0.0.0.0';
  server.listen(port, host, () => {
    console.log(`Game server listening on ${host}:${port}`);
  });
}

module.exports = { createGameServer };
