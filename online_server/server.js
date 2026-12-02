'use strict';

const http = require('node:http');
const { randomInt, randomUUID } = require('node:crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT || 10000);
const WS_PATH = '/ws';
const INVITE_TTL_MS = 90 * 1000;
const MAX_CLIENTS = 90;
const MAX_GAME_MESSAGE_CHARS = 12000;

const clientsByCode = new Map();
const codeBySocket = new Map();
const rooms = new Map();
const invites = new Map();

const server = http.createServer((req, res) => {
  if (req.url === '/health' || req.url === '/') {
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ service: 'Elemental Clash Online', status: 'ok', connectedPlayers: clientsByCode.size, activeRooms: rooms.size }));
    return;
  }
  res.writeHead(404);
  res.end('Not found');
});

const wss = new WebSocketServer({ server, path: WS_PATH, maxPayload: 16 * 1024 });

function send(ws, payload) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload));
    return true;
  }
  return false;
}
function codeInUse(code) { return clientsByCode.has(code); }
function makeCode() {
  for (let i = 0; i < 1000; i++) {
    const candidate = String(randomInt(100000, 1000000));
    if (!codeInUse(candidate)) return candidate;
  }
  throw new Error('No free friend codes');
}
function roomForSocket(ws) {
  for (const [id, room] of rooms) {
    if (room.host === ws || room.guest === ws) return [id, room];
  }
  return [null, null];
}
function removeInvitesFor(code) {
  for (const [target, invite] of invites) {
    if (target === code || invite.from === code) invites.delete(target);
  }
}
function cleanupSocket(ws) {
  const code = codeBySocket.get(ws);
  if (!code) return;
  clientsByCode.delete(code);
  codeBySocket.delete(ws);
  removeInvitesFor(code);
  const [roomId, room] = roomForSocket(ws);
  if (room) {
    const other = room.host === ws ? room.guest : room.host;
    send(other, { type: 'opponent_disconnected' });
    rooms.delete(roomId);
  }
}

wss.on('connection', (ws) => {
  if (clientsByCode.size >= MAX_CLIENTS) {
    send(ws, { type: 'error', message: 'Der Online-Server ist gerade voll. Bitte später erneut versuchen.' });
    ws.close(1013, 'Server full');
    return;
  }
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); }
    catch { send(ws, { type: 'error', message: 'Ungültige Nachricht.' }); return; }

    const ownCode = codeBySocket.get(ws);
    if (msg.type === 'register') {
      if (ownCode) return;
      try {
        const code = makeCode();
        clientsByCode.set(code, ws);
        codeBySocket.set(ws, code);
        send(ws, { type: 'registered', code, expiresInSeconds: 0 });
      } catch (e) {
        send(ws, { type: 'error', message: 'Es konnte gerade kein Freundescode erstellt werden.' });
      }
      return;
    }
    if (!ownCode) { send(ws, { type: 'error', message: 'Bitte zuerst mit dem Server verbinden.' }); return; }

    if (msg.type === 'challenge') {
      const targetCode = String(msg.code || '').replace(/\D/g, '').slice(0, 6);
      if (!/^\d{6}$/.test(targetCode)) { send(ws, { type: 'error', message: 'Bitte einen sechsstelligen Freundescode eingeben.' }); return; }
      if (targetCode === ownCode) { send(ws, { type: 'error', message: 'Du kannst dich nicht selbst herausfordern.' }); return; }
      const target = clientsByCode.get(targetCode);
      if (!target || target.readyState !== WebSocket.OPEN) { send(ws, { type: 'error', message: 'Dieser Freundescode ist gerade nicht online.' }); return; }
      if (roomForSocket(ws)[0] || roomForSocket(target)[0]) { send(ws, { type: 'error', message: 'Einer der Spieler befindet sich bereits in einem Duell.' }); return; }
      if (invites.has(ownCode)) { send(ws, { type: 'error', message: 'Du hast bereits eine offene Einladung erhalten. Beantworte diese zuerst.' }); return; }
      if (invites.has(targetCode)) { send(ws, { type: 'error', message: 'Dieser Spieler hat bereits eine offene Einladung.' }); return; }
      if ([...invites.values()].some((invite) => invite.from === ownCode)) { send(ws, { type: 'error', message: 'Du hast bereits eine offene Einladung. Warte auf die Antwort.' }); return; }
      invites.set(targetCode, { from: ownCode, createdAt: Date.now() });
      send(target, { type: 'invitation', from: ownCode });
      send(ws, { type: 'challenge_sent', to: targetCode });
      return;
    }

    if (msg.type === 'accept' || msg.type === 'decline') {
      const from = String(msg.from || '').replace(/\D/g, '').slice(0, 6);
      const invite = invites.get(ownCode);
      if (!invite || invite.from !== from || Date.now() - invite.createdAt > INVITE_TTL_MS) {
        invites.delete(ownCode);
        send(ws, { type: 'error', message: 'Diese Einladung ist nicht mehr gültig.' });
        return;
      }
      invites.delete(ownCode);
      const challenger = clientsByCode.get(from);
      if (!challenger || challenger.readyState !== WebSocket.OPEN) {
        send(ws, { type: 'error', message: 'Der Herausforderer ist nicht mehr online.' });
        return;
      }
      if (msg.type === 'decline') {
        send(challenger, { type: 'challenge_declined', by: ownCode });
        send(ws, { type: 'declined' });
        return;
      }
      if (roomForSocket(ws)[0] || roomForSocket(challenger)[0]) {
        send(ws, { type: 'error', message: 'Einer der Spieler befindet sich inzwischen bereits in einem Duell.' });
        send(challenger, { type: 'error', message: 'Die Einladung konnte nicht angenommen werden, da ein Spieler bereits in einem Duell ist.' });
        return;
      }
      const roomId = randomUUID();
      rooms.set(roomId, { host: challenger, guest: ws, hostCode: from, guestCode: ownCode, createdAt: Date.now(), sequence: 0 });
      send(challenger, { type: 'match_found', roomId, role: 'host', opponentCode: ownCode });
      send(ws, { type: 'match_found', roomId, role: 'guest', opponentCode: from });
      return;
    }

    if (msg.type === 'leave_room') {
      const [roomId, room] = roomForSocket(ws);
      if (room) {
        const other = room.host === ws ? room.guest : room.host;
        send(other, { type: 'opponent_disconnected' });
        rooms.delete(roomId);
      }
      send(ws, { type: 'room_left' });
      return;
    }

    // Transportiert validierte Spielnachrichten ausschließlich an den Duellpartner.
    // Der Server interpretiert keine Kartenspielregeln und speichert keinen Spielstand.
    if (msg.type === 'game_message') {
      const [roomId, room] = roomForSocket(ws);
      if (!room) { send(ws, { type: 'error', message: 'Du bist gerade in keinem Duellraum.' }); return; }
      const payload = msg.payload;
      if (!payload || typeof payload !== 'object' || Array.isArray(payload) || typeof payload.kind !== 'string') {
        send(ws, { type: 'error', message: 'Ungültige Spielnachricht.' }); return;
      }
      if (!['deck_ready', 'battle_ready', 'action'].includes(payload.kind)) {
        send(ws, { type: 'error', message: 'Unbekannter Spielnachrichtentyp.' }); return;
      }
      if (payload.kind === 'action') {
        const action = payload.data;
        if (!action || typeof action !== 'object' || Array.isArray(action) || !['play', 'attack', 'end_turn', 'surrender'].includes(action.action)) {
          send(ws, { type: 'error', message: 'Ungültige Spielaktion.' }); return;
        }
        if (['play', 'attack'].includes(action.action) && (!Number.isSafeInteger(action.uid) || !action.target || typeof action.target !== 'object' || Array.isArray(action.target))) {
          send(ws, { type: 'error', message: 'Unvollständige Spielaktion.' }); return;
        }
      }
      if (payload.kind === 'deck_ready') {
        if (!Array.isArray(payload.deck) || payload.deck.length < 10 || payload.deck.length > 30 || payload.deck.some((id) => typeof id !== 'string' || id.length > 80)) {
          send(ws, { type: 'error', message: 'Ungültiges Deckformat.' }); return;
        }
        const counts = new Map();
        for (const id of payload.deck) {
          const count = (counts.get(id) || 0) + 1;
          if (count > 3) { send(ws, { type: 'error', message: 'Von einer Karte sind höchstens drei Kopien erlaubt.' }); return; }
          counts.set(id, count);
        }
      }
      const encoded = JSON.stringify(payload);
      if (encoded.length > MAX_GAME_MESSAGE_CHARS) {
        send(ws, { type: 'error', message: 'Die Spielnachricht ist zu groß.' }); return;
      }
      const other = room.host === ws ? room.guest : room.host;
      const senderRole = room.host === ws ? 'host' : 'guest';
      room.sequence += 1;
      if (!send(other, { type: 'game_message', roomId, from: senderRole, sequence: room.sequence, payload })) {
        rooms.delete(roomId);
        send(ws, { type: 'opponent_disconnected' });
        return;
      }
      send(ws, { type: 'game_message_sent', roomId, sequence: room.sequence });
      return;
    }

    if (msg.type === 'ping') { send(ws, { type: 'pong' }); return; }
    send(ws, { type: 'error', message: 'Unbekannter Nachrichtentyp.' });
  });

  ws.on('close', () => cleanupSocket(ws));
  ws.on('error', () => cleanupSocket(ws));
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
  const now = Date.now();
  for (const [target, invite] of invites) if (now - invite.createdAt > INVITE_TTL_MS) invites.delete(target);
}, 30000);

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Elemental Clash Online listening on ${PORT}`);
});
server.on('close', () => clearInterval(heartbeat));
