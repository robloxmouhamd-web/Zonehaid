const WebSocket = require("ws");

const PORT = process.env.PORT || 8080;
const wss = new WebSocket.Server({ port: PORT });

// rooms[roomCode] = Map(playerId -> { ws, player })
const rooms = new Map();

function getRoomMap(roomCode) {
  const code = String(roomCode || "").trim().toUpperCase();
  if (!code) return null;
  if (!rooms.has(code)) rooms.set(code, new Map());
  return rooms.get(code);
}

function broadcastToRoom(roomCode, payload, excludePlayerId = null) {
  const roomMap = getRoomMap(roomCode);
  if (!roomMap) return;
  const msg = JSON.stringify({ room: roomCode, ts: Date.now(), ...payload });
  for (const [pid, entry] of roomMap.entries()) {
    if (excludePlayerId && pid === excludePlayerId) continue;
    if (entry.ws && entry.ws.readyState === WebSocket.OPEN) {
      entry.ws.send(msg);
    }
  }
}

wss.on("connection", (ws) => {
  let currentRoom = null;
  let currentPlayerId = null;

  ws.on("message", (raw) => {
    let data;
    try {
      data = JSON.parse(raw.toString());
    } catch (_) {
      return;
    }

    const roomCode = String(data.room || currentRoom || "").trim().toUpperCase();
    if (!roomCode) return;

    const roomMap = getRoomMap(roomCode);

    if (data.type === "join_room" && data.id) {
      currentRoom = roomCode;
      currentPlayerId = data.id;

      const existing = roomMap.get(data.id)?.player || {};
      const playerObj = {
        id: data.id,
        name: data.name || existing.name || "Player",
        level: data.level || existing.level || 1,
        role: data.role || existing.role || "hider",
        isOut: typeof data.isOut === "boolean" ? data.isOut : !!existing.isOut,
        coords: data.coords || existing.coords || null,
      };

      roomMap.set(data.id, { ws, player: playerObj });

      const playersList = Array.from(roomMap.values()).map((e) => e.player);
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify({
          room: roomCode,
          type: "room_snapshot",
          players: playersList,
          ts: Date.now(),
        }));
      }

      broadcastToRoom(roomCode, {
        type: "gps_move",
        ...playerObj,
      }, data.id);
      return;
    }

    if (data.type === "gps_move" && data.id) {
      currentRoom = roomCode;
      currentPlayerId = data.id;

      const prev = roomMap.get(data.id)?.player || { id: data.id };
      const updated = {
        ...prev,
        id: data.id,
        name: data.name ?? prev.name ?? "Player",
        level: data.level ?? prev.level ?? 1,
        role: data.role ?? prev.role ?? "hider",
        isOut: typeof data.isOut === "boolean" ? data.isOut : !!prev.isOut,
        coords: data.coords !== undefined ? data.coords : prev.coords,
      };

      roomMap.set(data.id, { ws, player: updated });
      broadcastToRoom(roomCode, {
        type: "gps_move",
        ...updated,
      }, data.id);
      return;
    }

    if (data.type === "radio_msg" && data.t) {
      broadcastToRoom(roomCode, {
        type: "radio_msg",
        fromId: data.fromId || currentPlayerId,
        who: data.who || "Player",
        role: data.role || "hider",
        t: String(data.t).slice(0, 120),
      }, data.fromId || currentPlayerId);
    }
  });

  ws.on("close", () => {
    if (currentRoom && currentPlayerId) {
      const roomMap = rooms.get(currentRoom);
      if (roomMap) {
        roomMap.delete(currentPlayerId);
        broadcastToRoom(currentRoom, {
          type: "player_left",
          id: currentPlayerId,
        }, currentPlayerId);
        if (roomMap.size === 0) rooms.delete(currentRoom);
      }
    }
  });
});

console.log(`ZONE WebSocket server running on port ${PORT}`);
