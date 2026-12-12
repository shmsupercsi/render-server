const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 10000;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Habbo Retro Hotel WebSocket Server OK');
});

const wss = new WebSocketServer({ server });

const rooms = new Map();
const roomJukeboxes = new Map();

function getRoomMap(roomId) {
  if (!rooms.has(roomId)) {
    rooms.set(roomId, new Map());
  }
  return rooms.get(roomId);
}

function broadcastToRoom(roomId, payload, excludeSocket = null) {
  const roomMap = rooms.get(roomId);
  if (!roomMap) return;
  const raw = JSON.stringify(payload);
  for (const [client] of roomMap.entries()) {
    if (client !== excludeSocket && client.readyState === 1) {
      try {
        client.send(raw);
      } catch (_) {}
    }
  }
}

function removeClientFromCurrentRoom(socket, meta) {
  if (!meta || !meta.room) return;
  const prevRoom = meta.room;
  const roomMap = rooms.get(prevRoom);
  if (roomMap) {
    roomMap.delete(socket);
    if (roomMap.size === 0) {
      rooms.delete(prevRoom);
    }
  }
  if (meta.id) {
    broadcastToRoom(prevRoom, {
      type: 'player_left',
      id: meta.id,
      room: prevRoom
    }, socket);
  }
}

wss.on('connection', socket => {
  const meta = {
    id: 'ws_' + Math.random().toString(36).slice(2, 9),
    room: 'hotel_main',
    player: null
  };

  socket.on('message', raw => {
    let data;
    try {
      data = JSON.parse(raw.toString());
    } catch (_) {
      return;
    }
    if (!data || typeof data !== 'object' || !data.type) return;

    if (data.type === 'join_room') {
      const targetRoom = (data.room || data.roomId || 'hotel_main').toString();
      const incoming = (data.player && typeof data.player === 'object') ? data.player : {};
      const nextId = (incoming.id || data.playerId || data.id || meta.id).toString();

      if (meta.room && meta.room !== targetRoom) {
        removeClientFromCurrentRoom(socket, meta);
      }

      meta.id = nextId;
      meta.room = targetRoom;
      meta.player = {
        ...(meta.player || {}),
        ...incoming,
        id: meta.id,
        name: incoming.name || (meta.player && meta.player.name) || 'Jugador_01',
        room: targetRoom,
        roomId: targetRoom,
        x: typeof incoming.x === 'number' ? incoming.x : 5,
        y: typeof incoming.y === 'number' ? incoming.y : 5,
        action: incoming.action || 'idle'
      };

      const roomMap = getRoomMap(targetRoom);
      roomMap.set(socket, meta);

      const playersList = [];
      for (const [, clientMeta] of roomMap.entries()) {
        if (clientMeta.id !== meta.id && clientMeta.player) {
          playersList.push({
            ...clientMeta.player,
            id: clientMeta.id,
            room: targetRoom,
            roomId: targetRoom
          });
        }
      }

      if (socket.readyState === 1) {
        try {
          socket.send(JSON.stringify({
            type: 'room_state',
            room: targetRoom,
            players: playersList,
            jukebox: roomJukeboxes.get(targetRoom) || null
          }));
        } catch (_) {}
      }

      broadcastToRoom(targetRoom, {
        type: 'player_joined',
        room: targetRoom,
        player: meta.player
      }, socket);
      return;
    }

    if (data.type === 'player_move' || data.type === 'player_update') {
      const incomingPlayer = (data.player && typeof data.player === 'object') ? data.player : {};
      if (incomingPlayer.id || data.playerId || data.id) {
        meta.id = (incomingPlayer.id || data.playerId || data.id).toString();
      }
      const nextX = typeof data.x === 'number' ? data.x : incomingPlayer.x;
      const nextY = typeof data.y === 'number' ? data.y : incomingPlayer.y;
      const nextAction = data.action || incomingPlayer.action || (meta.player && meta.player.action) || 'idle';

      meta.player = {
        ...(meta.player || {}),
        ...incomingPlayer,
        id: meta.id,
        room: meta.room,
        roomId: meta.room,
        ...(typeof nextX === 'number' ? { x: nextX } : {}),
        ...(typeof nextY === 'number' ? { y: nextY } : {}),
        action: nextAction
      };

      getRoomMap(meta.room).set(socket, meta);

      broadcastToRoom(meta.room, {
        type: data.type,
        id: meta.id,
        player: meta.player,
        x: meta.player.x,
        y: meta.player.y,
        dir: data.dir,
        action: meta.player.action
      }, socket);
      return;
    }

    if (data.type === 'chat') {
      const text = (data.text || '').toString().slice(0, 240);
      if (!text) return;
      broadcastToRoom(meta.room, {
        type: 'chat',
        id: meta.id,
        room: meta.room,
        sender: (meta.player && meta.player.name) || data.sender || 'Jugador',
        text
      }, socket);
      return;
    }

    if (data.type === 'direct_chat') {
      const toId = (data.toId || '').toString();
      const text = (data.text || '').toString().slice(0, 240);
      if (!toId || !text) return;
      const packet = {
        type: 'direct_chat',
        fromId: meta.id,
        toId,
        sender: (meta.player && meta.player.name) || data.sender || 'Jugador',
        text,
        timestamp: Date.now()
      };
      for (const roomMap of rooms.values()) {
        for (const [client, clientMeta] of roomMap.entries()) {
          if ((clientMeta.id === toId || client === socket) && client.readyState === 1) {
            try { client.send(JSON.stringify(packet)); } catch (_) {}
          }
        }
      }
      return;
    }

    if (data.type === 'jukebox_sync' || data.type === 'jukebox_state') {
      const jbState = (data.jukebox && typeof data.jukebox === 'object') ? data.jukebox : data;
      roomJukeboxes.set(meta.room, { ...jbState, roomId: meta.room });
      broadcastToRoom(meta.room, {
        type: 'jukebox_sync',
        id: meta.id,
        room: meta.room,
        sender: (meta.player && meta.player.name) || data.sender || 'Jugador',
        jukebox: { ...jbState, roomId: meta.room }
      }, socket);
    }
  });

  socket.on('close', () => {
    removeClientFromCurrentRoom(socket, meta);
  });

  socket.on('error', () => {
    removeClientFromCurrentRoom(socket, meta);
  });
});

server.listen(PORT, () => {
  console.log(`Habbo Retro Hotel WebSocket server listening on port ${PORT}`);
});
