// Servidor de sinalização - só organiza quem entra em cada sala
// e repassa mensagens de conexão (SDP/ICE) entre os participantes.
// Não grava, não vê e não guarda áudio/vídeo de ninguém.

const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('Servidor de sinalização ativo.\n');
});

const wss = new WebSocketServer({ server });

// rooms: Map<roomCode, Map<peerId, {ws, name}>>
const rooms = new Map();

function genId() {
  return Math.random().toString(36).slice(2, 10);
}

function send(ws, obj) {
  if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(obj));
}

wss.on('connection', (ws) => {
  let currentRoom = null;
  let peerId = null;
  let peerName = 'Convidado';

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    if (msg.type === 'join') {
      const room = String(msg.room || '').trim().toUpperCase();
      if (!room) return;
      peerId = genId();
      peerName = String(msg.name || 'Convidado').slice(0, 30);
      currentRoom = room;

      if (!rooms.has(room)) rooms.set(room, new Map());
      const roomPeers = rooms.get(room);

      // manda pro novo peer a lista de quem já está na sala
      const existing = Array.from(roomPeers.entries()).map(([id, p]) => ({ id, name: p.name }));
      send(ws, { type: 'joined', id: peerId, peers: existing });

      // avisa os que já estão na sala que alguém novo chegou
      for (const [, p] of roomPeers) {
        send(p.ws, { type: 'peer-joined', id: peerId, name: peerName });
      }

      roomPeers.set(peerId, { ws, name: peerName });
      return;
    }

    if (!currentRoom || !peerId) return;
    const roomPeers = rooms.get(currentRoom);
    if (!roomPeers) return;

    if (msg.type === 'signal' && msg.to) {
      const target = roomPeers.get(msg.to);
      if (target) send(target.ws, { type: 'signal', from: peerId, data: msg.data });
      return;
    }

    if (msg.type === 'chat') {
      const text = String(msg.text || '').slice(0, 1000);
      for (const [id, p] of roomPeers) {
        if (id !== peerId) send(p.ws, { type: 'chat', from: peerId, name: peerName, text });
      }
      return;
    }
  });

  ws.on('close', () => {
    if (!currentRoom || !peerId) return;
    const roomPeers = rooms.get(currentRoom);
    if (!roomPeers) return;
    roomPeers.delete(peerId);
    for (const [, p] of roomPeers) {
      send(p.ws, { type: 'peer-left', id: peerId });
    }
    if (roomPeers.size === 0) rooms.delete(currentRoom);
  });
});

server.listen(PORT, () => {
  console.log(`Servidor de sinalização rodando na porta ${PORT}`);
});
