const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 10000;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Servidor WebSocket Habbo activo');
});

const wss = new WebSocketServer({ server });

// Guardamos clientes conectados: socket -> { id, room, player }
const clients = new Map();

// Guardamos el estado actual del Jukebox por sala: roomId -> estado de reproduccion
const roomJukeboxStates = new Map();

function getDefaultJukeboxState(roomId) {
  return {
    roomId,
    playing: false,
    mode: 'synth', // 'synth' | 'stream' | 'stopped'
    trackIdx: 0,
    sectionIdx: 0,
    step: 0,
    url: '',
    label: '',
    updatedBy: null,
    updatedAt: Date.now()
  };
}

function getRoomJukeboxState(roomId) {
  const cleanRoomId = String(roomId || 'hotel_main');
  if (!roomJukeboxStates.has(cleanRoomId)) {
    roomJukeboxStates.set(cleanRoomId, getDefaultJukeboxState(cleanRoomId));
  }
  return roomJukeboxStates.get(cleanRoomId);
}

function broadcastToRoom(roomId, payload, excludeSocket = null) {
  const message = JSON.stringify(payload);
  for (const [clientSocket, meta] of clients.entries()) {
    if (
      clientSocket !== excludeSocket &&
      clientSocket.readyState === 1 &&
      meta.room === roomId
    ) {
      clientSocket.send(message);
    }
  }
}

function getRoomPlayers(roomId) {
  const list = [];
  for (const [, meta] of clients.entries()) {
    if (meta.room === roomId && meta.player) {
      list.push(meta.player);
    }
  }
  return list;
}

function findSocketByClientId(targetId) {
  for (const [clientSocket, meta] of clients.entries()) {
    if (meta.id === targetId && clientSocket.readyState === 1) {
      return { socket: clientSocket, meta };
    }
  }
  return null;
}

function sanitizeJukeboxPayload(roomId, rawJukebox = {}, senderName = 'Jugador') {
  const prev = getRoomJukeboxState(roomId);
  const mode = ['synth', 'stream', 'stopped'].includes(rawJukebox.mode)
    ? rawJukebox.mode
    : (rawJukebox.url ? 'stream' : prev.mode);

  const playing =
    typeof rawJukebox.playing === 'boolean'
      ? rawJukebox.playing
      : mode !== 'stopped';

  const trackIdx = Number.isFinite(Number(rawJukebox.trackIdx))
    ? Math.max(0, Math.floor(Number(rawJukebox.trackIdx)))
    : prev.trackIdx;

  const sectionIdx = Number.isFinite(Number(rawJukebox.sectionIdx))
    ? Math.max(0, Math.floor(Number(rawJukebox.sectionIdx)))
    : prev.sectionIdx;

  const step = Number.isFinite(Number(rawJukebox.step))
    ? Math.max(0, Math.floor(Number(rawJukebox.step)))
    : prev.step;

  const url =
    typeof rawJukebox.url === 'string'
      ? rawJukebox.url.trim().slice(0, 500)
      : prev.url;

  const label =
    typeof rawJukebox.label === 'string'
      ? rawJukebox.label.trim().slice(0, 160)
      : prev.label;

  return {
    roomId,
    playing,
    mode,
    trackIdx,
    sectionIdx,
    step,
    url,
    label,
    updatedBy: senderName,
    updatedAt: Date.now()
  };
}

wss.on('connection', (socket) => {
  const fallbackId = 'u_' + Math.random().toString(36).slice(2, 10);
  clients.set(socket, { id: fallbackId, room: 'hotel_main', player: null });

  socket.send(JSON.stringify({ type: 'welcome', clientId: fallbackId }));

  socket.on('message', (raw) => {
    let data;
    try {
      data = JSON.parse(raw.toString());
    } catch {
      return;
    }

    const meta = clients.get(socket);
    if (!meta || !data || typeof data !== 'object') return;

    // Entrar o cambiar de sala
    if (data.type === 'join_room') {
      const prevRoom = meta.room;
      const nextRoom = String(data.room || data.roomId || 'hotel_main');

      const requestedId =
        (data.player && data.player.id) ||
        data.playerId ||
        meta.id;
      meta.id = String(requestedId);

      if (prevRoom && prevRoom !== nextRoom) {
        broadcastToRoom(prevRoom, { type: 'player_left', id: meta.id }, socket);
      }

      meta.room = nextRoom;
      meta.player = {
        ...(data.player || {}),
        id: meta.id,
        room: nextRoom
      };

      const jukeboxState = getRoomJukeboxState(nextRoom);

      socket.send(JSON.stringify({
        type: 'room_state',
        room: nextRoom,
        players: getRoomPlayers(nextRoom).filter((p) => p.id !== meta.id),
        jukebox: jukeboxState
      }));

      socket.send(JSON.stringify({
        type: 'jukebox_state',
        room: nextRoom,
        jukebox: jukeboxState
      }));

      broadcastToRoom(nextRoom, {
        type: 'player_joined',
        player: meta.player
      }, socket);
      return;
    }

    // Actualizar posicion, animacion o datos del avatar
    if (data.type === 'player_move' || data.type === 'player_update') {
      if (data.player) {
        meta.player = {
          ...(meta.player || {}),
          ...data.player,
          id: meta.id,
          room: meta.room
        };
      }
      broadcastToRoom(meta.room, {
        type: data.type,
        id: meta.id,
        player: meta.player,
        x: data.x,
        y: data.y,
        dir: data.dir,
        action: data.action
      }, socket);
      return;
    }

    // Sincronizar reproduccion del Jukebox en la sala
    if (data.type === 'jukebox_sync' || data.type === 'jukebox') {
      const targetRoom = String(data.room || data.roomId || meta.room || 'hotel_main');
      const incoming = (data.jukebox && typeof data.jukebox === 'object')
        ? data.jukebox
        : (data.payload && typeof data.payload === 'object')
          ? data.payload
          : data;

      const senderName =
        data.sender ||
        (meta.player && meta.player.name) ||
        'Jugador';

      const nextJukebox = sanitizeJukeboxPayload(targetRoom, incoming, senderName);
      roomJukeboxStates.set(targetRoom, nextJukebox);

      broadcastToRoom(targetRoom, {
        type: 'jukebox_sync',
        room: targetRoom,
        id: meta.id,
        sender: senderName,
        jukebox: nextJukebox,
        mode: nextJukebox.mode,
        playing: nextJukebox.playing,
        trackIdx: nextJukebox.trackIdx,
        sectionIdx: nextJukebox.sectionIdx,
        step: nextJukebox.step,
        url: nextJukebox.url,
        label: nextJukebox.label
      }, null);
      return;
    }

    // Chat publico de la misma sala
    if (data.type === 'chat') {
      broadcastToRoom(meta.room, {
        type: 'chat',
        id: meta.id,
        sender: data.sender || (meta.player && meta.player.name) || 'Jugador',
        text: String(data.text || '').slice(0, 240),
        timestamp: Date.now()
      }, null);
      return;
    }

    // Mensaje directo privado (sin importar en que sala este cada jugador)
    if (data.type === 'direct_chat') {
      const toId = String(data.toId || '').trim();
      const text = String(data.text || '').trim().slice(0, 240);
      if (!toId || !text) return;

      const senderName =
        data.sender || (meta.player && meta.player.name) || 'Jugador';
      const timestamp = Date.now();
      const target = findSocketByClientId(toId);

      const payloadForTarget = {
        type: 'direct_chat',
        fromId: meta.id,
        toId,
        sender: senderName,
        text,
        timestamp,
        delivered: Boolean(target)
      };

      if (target) {
        target.socket.send(JSON.stringify(payloadForTarget));
      }

      if (socket.readyState === 1) {
        socket.send(JSON.stringify({
          type: 'direct_chat',
          fromId: meta.id,
          toId,
          sender: senderName,
          recipientName: (target && target.meta.player && target.meta.player.name) || toId,
          text,
          timestamp,
          delivered: Boolean(target)
        }));
      }
    }
  });

  socket.on('close', () => {
    const meta = clients.get(socket);
    if (meta) {
      broadcastToRoom(meta.room, { type: 'player_left', id: meta.id }, socket);
      clients.delete(socket);
    }
  });
});

server.listen(PORT, () => {
  console.log(`Servidor escuchando en puerto ${PORT}`);
});
