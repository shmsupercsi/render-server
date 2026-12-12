const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 10000;
const DB_FILE = path.join(__dirname, 'accounts_db.json');

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Habbo Retro Hotel WebSocket Server OK');
});

const wss = new WebSocketServer({ server });

const rooms = new Map();
const roomJukeboxes = new Map();
const accountsByEmail = new Map();
const offlineDirectMessages = new Map();

function loadAccountsFromDisk() {
  try {
    if (!fs.existsSync(DB_FILE)) return;
    const raw = fs.readFileSync(DB_FILE, 'utf8');
    const parsed = JSON.parse(raw);
    if (Array.isArray(parsed)) {
      parsed.forEach(acc => {
        if (acc && acc.email) {
          accountsByEmail.set(String(acc.email).toLowerCase(), acc);
        }
      });
    }
  } catch (err) {
    console.error('Error cargando accounts_db.json:', err.message);
  }
}

function saveAccountsToDisk() {
  try {
    const list = Array.from(accountsByEmail.values());
    fs.writeFileSync(DB_FILE, JSON.stringify(list, null, 2), 'utf8');
  } catch (err) {
    console.error('Error guardando accounts_db.json:', err.message);
  }
}

function hashPassword(password) {
  return crypto.createHash('sha256').update(String(password)).digest('hex');
}

function sanitizeProfile(incoming = {}, fallbackId = null) {
  const p = (incoming && typeof incoming === 'object') ? incoming : {};
  return {
    id: p.id || fallbackId || ('acc_' + crypto.randomBytes(4).toString('hex')),
    name: String(p.name || 'Jugador_01').slice(0, 18),
    gender: p.gender === 'female' ? 'female' : 'male',
    topId: String(p.topId || 'm_top_1'),
    bottomId: String(p.bottomId || 'm_bottom_1'),
    shoesId: String(p.shoesId || 'm_shoes_1'),
    accId: String(p.accId || 'm_accessory_0'),
    skinColor: String(p.skinColor || '#f5cba7'),
    hairColor: String(p.hairColor || '#3b2314'),
    credits: typeof p.credits === 'number' && Number.isFinite(p.credits) ? Math.max(0, Math.floor(p.credits)) : 2500,
    pixels: typeof p.pixels === 'number' && Number.isFinite(p.pixels) ? Math.max(0, Math.floor(p.pixels)) : 1800,
    friends: Array.isArray(p.friends) ? p.friends.slice(0, 100).map(String) : ['Camila_CR', 'Mateo_VIP'],
    inventory: Array.isArray(p.inventory) ? p.inventory.slice(0, 300) : [],
    ownRooms: Array.isArray(p.ownRooms) ? p.ownRooms.slice(0, 50) : []
  };
}

loadAccountsFromDisk();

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

function deliverPendingDirectMessages(targetId, socket) {
  const pending = offlineDirectMessages.get(targetId);
  if (!pending || !pending.length || socket.readyState !== 1) return;
  pending.forEach(packet => {
    try {
      socket.send(JSON.stringify(packet));
    } catch (_) {}
  });
  offlineDirectMessages.delete(targetId);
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
    accountEmail: null,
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

    if (data.type === 'account_auth') {
      const mode = data.mode === 'login' ? 'login' : 'register';
      const email = String(data.email || '').trim().toLowerCase();
      const password = String(data.password || '');

      if (!email || !email.includes('@') || password.length < 4) {
        if (socket.readyState === 1) {
          socket.send(JSON.stringify({
            type: 'account_error',
            message: 'Ingresa un correo válido y una contraseña de al menos 4 caracteres.'
          }));
        }
        return;
      }

      const passHash = hashPassword(password);
      const existing = accountsByEmail.get(email);

      if (mode === 'register') {
        if (existing) {
          if (socket.readyState === 1) {
            socket.send(JSON.stringify({
              type: 'account_error',
              message: 'Ese correo ya está registrado. Usa "Iniciar sesión".'
            }));
          }
          return;
        }
        const accountId = 'acc_' + crypto.randomBytes(5).toString('hex');
        const profile = sanitizeProfile(data.profile, accountId);
        const record = {
          accountId,
          email,
          passHash,
          profile,
          updatedAt: Date.now()
        };
        accountsByEmail.set(email, record);
        saveAccountsToDisk();

        const oldId = meta.id;
        meta.id = accountId;
        meta.accountEmail = email;
        meta.player = {
          ...(meta.player || {}),
          ...profile,
          id: accountId,
          room: meta.room,
          roomId: meta.room
        };

        if (meta.room && oldId !== accountId) {
          broadcastToRoom(meta.room, {
            type: 'player_left',
            id: oldId,
            room: meta.room
          }, socket);
        }

        if (socket.readyState === 1) {
          socket.send(JSON.stringify({
            type: 'account_ok',
            action: 'register',
            email,
            accountId,
            profile
          }));
        }
        deliverPendingDirectMessages(accountId, socket);
        return;
      }

      if (mode === 'login') {
        if (!existing || existing.passHash !== passHash) {
          if (socket.readyState === 1) {
            socket.send(JSON.stringify({
              type: 'account_error',
              message: 'Correo o contraseña incorrectos.'
            }));
          }
          return;
        }
        const profile = sanitizeProfile(existing.profile, existing.accountId);
        existing.profile = profile;
        existing.updatedAt = Date.now();
        saveAccountsToDisk();

        const oldId = meta.id;
        meta.id = existing.accountId;
        meta.accountEmail = email;
        meta.player = {
          ...(meta.player || {}),
          ...profile,
          id: existing.accountId,
          room: meta.room,
          roomId: meta.room
        };

        if (meta.room && oldId !== existing.accountId) {
          broadcastToRoom(meta.room, {
            type: 'player_left',
            id: oldId,
            room: meta.room
          }, socket);
        }

        if (socket.readyState === 1) {
          socket.send(JSON.stringify({
            type: 'account_ok',
            action: 'login',
            email,
            accountId: existing.accountId,
            profile
          }));
        }
        deliverPendingDirectMessages(existing.accountId, socket);
      }
      return;
    }

    if (data.type === 'save_progress') {
      const email = String(data.email || meta.accountEmail || '').trim().toLowerCase();
      if (!email || !accountsByEmail.has(email)) return;
      const record = accountsByEmail.get(email);
      const mergedProfile = sanitizeProfile({
        ...(record.profile || {}),
        ...(data.profile || {}),
        id: record.accountId
      }, record.accountId);
      record.profile = mergedProfile;
      record.updatedAt = Date.now();
      saveAccountsToDisk();

      meta.id = record.accountId;
      if (meta.player) {
        meta.player = {
          ...meta.player,
          ...mergedProfile,
          id: record.accountId
        };
      }
      return;
    }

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
      deliverPendingDirectMessages(meta.id, socket);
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

      let deliveredToTarget = false;
      for (const roomMap of rooms.values()) {
        for (const [client, clientMeta] of roomMap.entries()) {
          if (clientMeta.id === toId && client.readyState === 1) {
            try {
              client.send(JSON.stringify(packet));
              deliveredToTarget = true;
            } catch (_) {}
          }
        }
      }

      if (!deliveredToTarget) {
        const list = offlineDirectMessages.get(toId) || [];
        list.push(packet);
        offlineDirectMessages.set(toId, list.slice(-50));
      }

      if (socket.readyState === 1) {
        try {
          socket.send(JSON.stringify({ ...packet, delivered: deliveredToTarget }));
        } catch (_) {}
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
