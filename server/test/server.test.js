'use strict';

const assert = require('node:assert/strict');
const { after, before, test } = require('node:test');
const { WebSocket } = require('ws');
const { createGameServer } = require('../server');

let app;
let port;

before(async () => {
  app = createGameServer();
  await new Promise(resolve => app.server.listen(0, '127.0.0.1', resolve));
  port = app.server.address().port;
});

after(async () => {
  for (const client of app.webSockets.clients) client.terminate();
  await new Promise(resolve => app.server.close(resolve));
});

function connectAndJoin({ room, playerId, host, name }) {
  return new Promise((resolve, reject) => {
    const socket = new WebSocket(`ws://127.0.0.1:${port}/ws`);
    const timer = setTimeout(() => reject(new Error('join timed out')), 2000);
    socket.once('error', reject);
    socket.on('message', raw => {
      const message = JSON.parse(raw.toString());
      if (message.type === 'error') {
        clearTimeout(timer);
        reject(new Error(message.code));
      }
      if (message.type === 'joined') {
        clearTimeout(timer);
        resolve({ socket, message });
      }
    });
    socket.once('open', () => socket.send(JSON.stringify({
      type: 'join',
      room,
      playerId,
      host,
      presence: { u: playerId, n: name, a: 0, k: 'public-key' }
    })));
  });
}

function nextMessage(socket, type, predicate = () => true) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      socket.off('message', receive);
      reject(new Error(`waiting for ${type} timed out`));
    }, 2000);
    const receive = raw => {
      const message = JSON.parse(raw.toString());
      if (message.type !== type || !predicate(message)) return;
      clearTimeout(timer);
      socket.off('message', receive);
      resolve(message);
    };
    socket.on('message', receive);
  });
}

test('health endpoint responds without a cloud service', async () => {
  const response = await fetch(`http://127.0.0.1:${port}/health`);
  assert.equal(response.status, 200);
  assert.deepEqual(await response.json(), { status: 'ok' });
});

test('the self-hosted server serves the game page', async () => {
  const response = await fetch(`http://127.0.0.1:${port}/`);
  const html = await response.text();
  assert.equal(response.status, 200);
  assert.match(html, /مين <b>الكذاب/);
  assert.doesNotMatch(html, /firebase|window\.claude/i);
});

test('players in one room receive each other and synchronized presence', async t => {
  const room = String(100000 + Math.floor(Math.random() * 900000));
  const hostId = 'a'.repeat(18);
  const guestId = 'b'.repeat(18);
  const host = await connectAndJoin({ room, playerId: hostId, host: true, name: 'host' });
  const closeHost = () => host.socket.terminate();
  t.after(closeHost);

  const hostUpdate = nextMessage(host.socket, 'peers', message =>
    message.players.length === 2);
  const guest = await connectAndJoin({ room, playerId: guestId, host: false, name: 'guest' });
  const closeGuest = () => guest.socket.terminate();
  t.after(closeGuest);
  const hostPeers = await hostUpdate;
  assert.deepEqual(hostPeers.players.map(player => player.presence.n), ['host', 'guest']);

  const guestUpdate = nextMessage(guest.socket, 'peers', message =>
    message.players.some(player => player.presence.h?.ph === 'lobby'));
  host.socket.send(JSON.stringify({
    type: 'presence',
    data: { h: { ph: 'lobby' }, x: {} }
  }));
  const received = await guestUpdate;
  assert.equal(received.players[0].presence.h.ph, 'lobby');

  const chatUpdate = nextMessage(host.socket, 'peers', message =>
    message.players.find(player => player.presence.u === guestId)?.presence.m?.[0]?.x === 'hello');
  guest.socket.send(JSON.stringify({
    type: 'presence',
    data: { m: [{ t: Date.now(), x: 'hello' }] }
  }));
  assert.equal((await chatUpdate).players.length, 2);

  const error = nextMessage(guest.socket, 'error', message => message.code === 'HOST_ONLY');
  guest.socket.send(JSON.stringify({ type: 'presence', data: { h: { ph: 'cheat' } } }));
  assert.equal((await error).code, 'HOST_ONLY');
});

test('joining an unknown room is rejected', async () => {
  await assert.rejects(
    connectAndJoin({
      room: '999999',
      playerId: 'c'.repeat(18),
      host: false,
      name: 'guest'
    }),
    /ROOM_NOT_FOUND/
  );
});
