import dotenv from 'dotenv';
import express from 'express';
import fs from 'fs';
import http from 'http';
import path from 'path';
import { fileURLToPath } from 'url';
import { WebSocket, WebSocketServer } from 'ws';
import {
  STAGE_2A_VARIANTS,
  STAGE_2B_VARIANTS,
  STAGE_ONE_CARDS,
  STAGE_THREE_PROMISES,
  generateRoomCode,
  hashString,
  sanitizeRoomCode,
} from './src/shared/gameData.ts';
import type {
  BearingOption,
  ClientToServerMessage,
  DialSymbolId,
  GameStage,
  HourOption,
  KeyOption,
  PlayerRole,
  PlayerState,
  RoomPublicView,
  ServerToClientMessage,
  SkyOption,
  WhisperReaction,
} from './src/shared/gameTypes.ts';

dotenv.config();

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = Number(process.env.PORT || 3000);
const isProduction = process.env.NODE_ENV === 'production';

const VALID_SYMBOLS = new Set<DialSymbolId>(['crescent', 'lily', 'compass', 'tide']);
const VALID_HOURS = new Set<HourOption>(['10', '11', '12', '1', '2', '3']);
const VALID_SKIES = new Set<SkyOption>(['Mist', 'Clear', 'Silver']);
const VALID_BEARINGS = new Set<BearingOption>(['North', 'East', 'South', 'West']);
const VALID_KEYS = new Set<KeyOption>(['Stillness', 'Echo', 'Warmth']);
const VALID_STAGE1 = new Set(STAGE_ONE_CARDS.map((c) => c.id));
const VALID_STAGE3 = new Set(STAGE_THREE_PROMISES.map((p) => p.id));

interface RoomInternalState {
  code: string;
  puzzleVariant: number;
  stage: GameStage;
  createdAt: number;
  updatedAt: number;
  completedAt: number | null;
  players: {
    host: PlayerState | null;
    guest: PlayerState | null;
  };
  stage2a: {
    slots: Array<DialSymbolId | null>;
    attempts: number;
    lastMismatch: boolean;
    lastMismatchAt: number;
    solved: boolean;
  };
  stage2b: {
    hostHour: HourOption;
    hostSky: SkyOption;
    guestBearing: BearingOption;
    guestKey: KeyOption;
    attempts: number;
    lastMismatch: boolean;
    lastMismatchAt: number;
  };
  stage3SyncStartAt: number | null;
  reactions: WhisperReaction[];
}

interface ConnectedSocket {
  ws: WebSocket;
  code: string;
  playerId: string;
  role: PlayerRole;
  lastPong: number;
}

const DATA_DIR = path.resolve(__dirname, '.data');
const ROOMS_FILE = path.join(DATA_DIR, 'rooms.json');
const MAX_ROOMS = 250;
const ROOM_TTL_MS = 1000 * 60 * 60 * 24 * 7; // 7 days
const SYNC_HOLD_DURATION_MS = 1600;

const rooms = new Map<string, RoomInternalState>();
const roomSockets = new Map<string, Set<ConnectedSocket>>();
const socketMeta = new Map<WebSocket, ConnectedSocket>();

function loadPersistedRooms(): void {
  try {
    if (!fs.existsSync(ROOMS_FILE)) return;
    const raw = fs.readFileSync(ROOMS_FILE, 'utf8');
    const parsed = JSON.parse(raw) as Record<string, RoomInternalState>;
    const now = Date.now();
    for (const [code, room] of Object.entries(parsed)) {
      if (now - (room.updatedAt || 0) < ROOM_TTL_MS) {
        if (room.players.host) {
          room.players.host.connected = false;
          room.players.host.stage3Holding = false;
        }
        if (room.players.guest) {
          room.players.guest.connected = false;
          room.players.guest.stage3Holding = false;
        }
        room.stage3SyncStartAt = null;
        rooms.set(code, room);
      }
    }
  } catch {
    // Ignore malformed disk cache on cold start
  }
}

let saveTimer: ReturnType<typeof setTimeout> | null = null;
function scheduleSave(): void {
  if (saveTimer) return;
  saveTimer = setTimeout(() => {
    saveTimer = null;
    try {
      fs.mkdirSync(DATA_DIR, { recursive: true });
      const now = Date.now();
      for (const [code, room] of rooms.entries()) {
        if (now - room.updatedAt > ROOM_TTL_MS) {
          rooms.delete(code);
        }
      }
      if (rooms.size > MAX_ROOMS) {
        const sorted = Array.from(rooms.entries()).sort(
          (a, b) => a[1].updatedAt - b[1].updatedAt
        );
        const overflow = sorted.length - MAX_ROOMS;
        for (let i = 0; i < overflow; i += 1) {
          rooms.delete(sorted[i][0]);
        }
      }
      const serializable: Record<string, RoomInternalState> = {};
      for (const [code, room] of rooms.entries()) {
        serializable[code] = room;
      }
      fs.writeFileSync(ROOMS_FILE, JSON.stringify(serializable), 'utf8');
    } catch {
      // Ephemeral filesystem write errors are non-fatal
    }
  }, 400);
}

function createRoomState(code: string): RoomInternalState {
  const now = Date.now();
  const variant = hashString(code) % STAGE_2A_VARIANTS.length;
  return {
    code,
    puzzleVariant: variant,
    stage: 'lobby',
    createdAt: now,
    updatedAt: now,
    completedAt: null,
    players: {
      host: null,
      guest: null,
    },
    stage2a: {
      slots: [null, null, null, null],
      attempts: 0,
      lastMismatch: false,
      lastMismatchAt: 0,
      solved: false,
    },
    stage2b: {
      hostHour: '10',
      hostSky: 'Mist',
      guestBearing: 'South',
      guestKey: 'Echo',
      attempts: 0,
      lastMismatch: false,
      lastMismatchAt: 0,
    },
    stage3SyncStartAt: null,
    reactions: [],
  };
}

function computeAlignedCount(room: RoomInternalState): number {
  const v = STAGE_2B_VARIANTS[room.puzzleVariant % STAGE_2B_VARIANTS.length];
  let aligned = 0;
  if (room.stage2b.hostHour === v.targetHour) aligned += 1;
  if (room.stage2b.hostSky === v.targetSky) aligned += 1;
  if (room.stage2b.guestBearing === v.targetBearing) aligned += 1;
  if (room.stage2b.guestKey === v.targetKey) aligned += 1;
  return aligned;
}

function computeConstellationProgress(room: RoomInternalState): number {
  switch (room.stage) {
    case 'lobby':
      return room.players.host && room.players.guest ? 12 : 6;
    case 'stage1': {
      const done =
        (room.players.host?.stage1Choice ? 1 : 0) +
        (room.players.guest?.stage1Choice ? 1 : 0);
      return 18 + done * 8;
    }
    case 'stage1_reveal':
      return 38;
    case 'stage2a': {
      const filled = room.stage2a.slots.filter(Boolean).length;
      return 42 + filled * 4;
    }
    case 'stage2b':
      return 62 + computeAlignedCount(room) * 4;
    case 'stage3': {
      const done =
        (room.players.host?.stage3Choice ? 1 : 0) +
        (room.players.guest?.stage3Choice ? 1 : 0);
      return 82 + done * 6;
    }
    case 'complete':
      return 100;
    default:
      return 0;
  }
}

function buildPublicView(room: RoomInternalState, role: PlayerRole): RoomPublicView {
  const v2a = STAGE_2A_VARIANTS[room.puzzleVariant % STAGE_2A_VARIANTS.length];
  const v2b = STAGE_2B_VARIANTS[room.puzzleVariant % STAGE_2B_VARIANTS.length];

  const sanitizePlayer = (p: PlayerState | null): PlayerState | null => {
    if (!p) return null;
    const hideStage1 = room.stage === 'stage1' && p.role !== role;
    return {
      ...p,
      // Keep the other player's Stage I selection private until both lock in
      stage1Choice: hideStage1 ? (p.stage1Choice ? 'locked' : null) : p.stage1Choice,
    };
  };

  const holdProgress =
    room.stage === 'complete'
      ? 1
      : room.stage3SyncStartAt
      ? Math.min(1, Math.max(0, (Date.now() - room.stage3SyncStartAt) / SYNC_HOLD_DURATION_MS))
      : 0;

  return {
    code: room.code,
    puzzleVariant: room.puzzleVariant,
    stage: room.stage,
    createdAt: room.createdAt,
    updatedAt: room.updatedAt,
    completedAt: room.completedAt,
    players: {
      host: sanitizePlayer(room.players.host),
      guest: sanitizePlayer(room.players.guest),
    },
    stage1RevealedChoices:
      room.stage !== 'lobby' && room.stage !== 'stage1'
        ? {
            host: room.players.host?.stage1Choice ?? null,
            guest: room.players.guest?.stage1Choice ?? null,
          }
        : null,
    stage2a: {
      ...room.stage2a,
      slots: [...room.stage2a.slots],
    },
    stage2b: { ...room.stage2b },
    stage2bAlignedCount: computeAlignedCount(room),
    stage3HoldProgress: holdProgress,
    stage3BothSelected: Boolean(
      room.players.host?.stage3Choice && room.players.guest?.stage3Choice
    ),
    stage3SyncStartAt: room.stage3SyncStartAt,
    constellationProgress: computeConstellationProgress(room),
    reactions: room.reactions.slice(-8),
    myClues:
      role === 'host'
        ? {
            stage2aMode: 'order',
            stage2aItems: v2a.orderClues.map((text, index) => ({
              index: index + 1,
              text,
            })),
            stage2bTargetText: v2b.clueForGuest,
            stage2bTargetHint: v2b.clueForGuestHint,
          }
        : {
            stage2aMode: 'legend',
            stage2aItems: (['compass', 'crescent', 'tide', 'lily'] as DialSymbolId[]).map(
              (symbol) => ({
                symbol,
                text: v2a.legendClues[symbol],
              })
            ),
            stage2bTargetText: v2b.clueForHost,
            stage2bTargetHint: v2b.clueForHostHint,
          },
  };
}

function sendJson(ws: WebSocket, payload: ServerToClientMessage): void {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

function broadcastRoom(room: RoomInternalState): void {
  room.updatedAt = Date.now();
  scheduleSave();
  const sockets = roomSockets.get(room.code);
  if (!sockets) return;
  for (const conn of sockets) {
    sendJson(conn.ws, {
      type: 'state',
      role: conn.role,
      playerId: conn.playerId,
      state: buildPublicView(room, conn.role),
    });
  }
}

function broadcastReaction(room: RoomInternalState, reaction: WhisperReaction): void {
  const sockets = roomSockets.get(room.code);
  if (!sockets) return;
  for (const conn of sockets) {
    sendJson(conn.ws, {
      type: 'reaction',
      reaction,
    });
  }
}

function assignPlayerToRoom(
  room: RoomInternalState,
  playerId: string,
  rawName: string | undefined
): { role: PlayerRole } | { error: string } {
  const cleanName = (rawName || '').trim().slice(0, 24);
  const now = Date.now();

  if (room.players.host && room.players.host.id === playerId) {
    room.players.host.connected = true;
    room.players.host.lastSeen = now;
    if (cleanName) room.players.host.name = cleanName;
    return { role: 'host' };
  }
  if (room.players.guest && room.players.guest.id === playerId) {
    room.players.guest.connected = true;
    room.players.guest.lastSeen = now;
    if (cleanName) room.players.guest.name = cleanName;
    return { role: 'guest' };
  }

  if (!room.players.host) {
    room.players.host = {
      id: playerId,
      role: 'host',
      name: cleanName || 'First Star',
      connected: true,
      lastSeen: now,
      stage1Choice: null,
      stage1ReadyToAdvance: false,
      stage3Choice: null,
      stage3Holding: false,
    };
    return { role: 'host' };
  }

  if (!room.players.guest) {
    room.players.guest = {
      id: playerId,
      role: 'guest',
      name: cleanName || 'Silver Moon',
      connected: true,
      lastSeen: now,
      stage1Choice: null,
      stage1ReadyToAdvance: false,
      stage3Choice: null,
      stage3Holding: false,
    };
    // Automatically open Stage I as soon as both players join from the lobby
    if (room.stage === 'lobby') {
      room.stage = 'stage1';
    }
    return { role: 'guest' };
  }

  return {
    error: 'This private room already has two players connected. Please create a new room code.',
  };
}

function applyGameAction(
  room: RoomInternalState,
  role: PlayerRole,
  msg: ClientToServerMessage
): { error?: string; reaction?: WhisperReaction } {
  const player = room.players[role];
  if (!player) return { error: 'Player session not found.' };
  player.lastSeen = Date.now();
  player.connected = true;

  switch (msg.type) {
    case 'stage1:select': {
      if (room.stage !== 'stage1' && room.stage !== 'lobby') return {};
      if (!msg.choiceId || !VALID_STAGE1.has(msg.choiceId)) {
        return { error: 'Invalid selection.' };
      }
      player.stage1Choice = msg.choiceId;
      if (room.players.host?.stage1Choice && room.players.guest?.stage1Choice) {
        room.stage = 'stage1_reveal';
      }
      return {};
    }

    case 'stage1:advance': {
      if (room.stage !== 'stage1_reveal') return {};
      player.stage1ReadyToAdvance = true;
      if (
        room.players.host?.stage1ReadyToAdvance &&
        room.players.guest?.stage1ReadyToAdvance
      ) {
        room.stage = 'stage2a';
      }
      return {};
    }

    case 'stage2a:setSlot': {
      if (room.stage !== 'stage2a') return {};
      if (
        typeof msg.slotIndex !== 'number' ||
        msg.slotIndex < 0 ||
        msg.slotIndex > 3
      ) {
        return { error: 'Invalid dial slot.' };
      }
      if (msg.symbol !== null && msg.symbol !== undefined && !VALID_SYMBOLS.has(msg.symbol)) {
        return { error: 'Invalid dial symbol.' };
      }
      room.stage2a.slots[msg.slotIndex] = msg.symbol ?? null;
      room.stage2a.lastMismatch = false;
      return {};
    }

    case 'stage2a:submit': {
      if (room.stage !== 'stage2a') return {};
      const v = STAGE_2A_VARIANTS[room.puzzleVariant % STAGE_2A_VARIANTS.length];
      room.stage2a.attempts += 1;
      const matches = v.solution.every(
        (expected, idx) => room.stage2a.slots[idx] === expected
      );
      if (matches) {
        room.stage2a.solved = true;
        room.stage2a.lastMismatch = false;
        room.stage = 'stage2b';
      } else {
        room.stage2a.lastMismatch = true;
        room.stage2a.lastMismatchAt = Date.now();
      }
      return {};
    }

    case 'stage2b:updateHost': {
      if (room.stage !== 'stage2b' || role !== 'host') return {};
      if (msg.hour && VALID_HOURS.has(msg.hour)) {
        room.stage2b.hostHour = msg.hour;
        room.stage2b.lastMismatch = false;
      }
      if (msg.sky && VALID_SKIES.has(msg.sky)) {
        room.stage2b.hostSky = msg.sky;
        room.stage2b.lastMismatch = false;
      }
      return {};
    }

    case 'stage2b:updateGuest': {
      if (room.stage !== 'stage2b' || role !== 'guest') return {};
      if (msg.bearing && VALID_BEARINGS.has(msg.bearing)) {
        room.stage2b.guestBearing = msg.bearing;
        room.stage2b.lastMismatch = false;
      }
      if (msg.key && VALID_KEYS.has(msg.key)) {
        room.stage2b.guestKey = msg.key;
        room.stage2b.lastMismatch = false;
      }
      return {};
    }

    case 'stage2b:submit': {
      if (room.stage !== 'stage2b') return {};
      room.stage2b.attempts += 1;
      if (computeAlignedCount(room) === 4) {
        room.stage2b.lastMismatch = false;
        room.stage = 'stage3';
      } else {
        room.stage2b.lastMismatch = true;
        room.stage2b.lastMismatchAt = Date.now();
      }
      return {};
    }

    case 'stage3:select': {
      if (room.stage !== 'stage3') return {};
      if (!msg.choiceId || !VALID_STAGE3.has(msg.choiceId)) {
        return { error: 'Invalid wish selection.' };
      }
      player.stage3Choice = msg.choiceId;
      return {};
    }

    case 'stage3:holdStart': {
      if (room.stage !== 'stage3') return {};
      if (!room.players.host?.stage3Choice || !room.players.guest?.stage3Choice) {
        return {};
      }
      player.stage3Holding = true;
      if (room.players.host?.stage3Holding && room.players.guest?.stage3Holding) {
        if (!room.stage3SyncStartAt) {
          room.stage3SyncStartAt = Date.now();
        }
      }
      return {};
    }

    case 'stage3:holdEnd': {
      player.stage3Holding = false;
      if (
        room.stage === 'stage3' &&
        room.stage3SyncStartAt &&
        Date.now() - room.stage3SyncStartAt >= SYNC_HOLD_DURATION_MS - 120
      ) {
        room.stage = 'complete';
        room.completedAt = Date.now();
        room.stage3SyncStartAt = null;
      } else {
        room.stage3SyncStartAt = null;
      }
      return {};
    }

    case 'stage3:complete': {
      if (room.stage !== 'stage3') return {};
      if (
        room.players.host?.stage3Choice &&
        room.players.guest?.stage3Choice &&
        room.stage3SyncStartAt &&
        Date.now() - room.stage3SyncStartAt >= SYNC_HOLD_DURATION_MS - 200
      ) {
        room.stage = 'complete';
        room.completedAt = Date.now();
        room.stage3SyncStartAt = null;
        if (room.players.host) room.players.host.stage3Holding = false;
        if (room.players.guest) room.players.guest.stage3Holding = false;
      }
      return {};
    }

    case 'reaction:send': {
      const cleanText = (msg.text || '').trim().slice(0, 48);
      if (!cleanText) return {};
      const reaction: WhisperReaction = {
        id: `${Date.now()}-${Math.random().toString(36).slice(2, 7)}`,
        fromRole: role,
        fromName: player.name,
        text: cleanText,
        createdAt: Date.now(),
      };
      room.reactions.push(reaction);
      if (room.reactions.length > 20) {
        room.reactions = room.reactions.slice(-20);
      }
      return { reaction };
    }

    case 'room:reset': {
      const fresh = createRoomState(room.code);
      fresh.puzzleVariant = (room.puzzleVariant + 1) % STAGE_2A_VARIANTS.length;
      if (room.players.host) {
        fresh.players.host = {
          ...room.players.host,
          stage1Choice: null,
          stage1ReadyToAdvance: false,
          stage3Choice: null,
          stage3Holding: false,
        };
      }
      if (room.players.guest) {
        fresh.players.guest = {
          ...room.players.guest,
          stage1Choice: null,
          stage1ReadyToAdvance: false,
          stage3Choice: null,
          stage3Holding: false,
        };
      }
      fresh.stage = fresh.players.host && fresh.players.guest ? 'stage1' : 'lobby';
      rooms.set(room.code, fresh);
      return {};
    }

    default:
      return {};
  }
}

loadPersistedRooms();

// Periodically check active Stage III synchronized holds so completion fires instantaneously
setInterval(() => {
  const now = Date.now();
  for (const room of rooms.values()) {
    if (
      room.stage === 'stage3' &&
      room.stage3SyncStartAt &&
      room.players.host?.stage3Holding &&
      room.players.guest?.stage3Holding &&
      now - room.stage3SyncStartAt >= SYNC_HOLD_DURATION_MS
    ) {
      room.stage = 'complete';
      room.completedAt = now;
      room.stage3SyncStartAt = null;
      room.players.host.stage3Holding = false;
      room.players.guest.stage3Holding = false;
      broadcastRoom(room);
    }
  }
}, 150);

const app = express();
app.use(express.json({ limit: '16kb' }));

// Health endpoint
app.get('/api/health', (_req, res) => {
  res.json({ ok: true, activeRooms: rooms.size });
});

// Create a brand new private room
app.post('/api/rooms', (req, res) => {
  let desired = typeof req.body?.code === 'string' ? sanitizeRoomCode(req.body.code) : '';
  if (desired && desired.length < 4) {
    res.status(400).json({ error: 'Room code must be at least 4 letters or numbers.' });
    return;
  }
  if (!desired) {
    let attempts = 0;
    do {
      desired = generateRoomCode();
      attempts += 1;
    } while (rooms.has(desired) && attempts < 20);
  }
  if (!rooms.has(desired)) {
    rooms.set(desired, createRoomState(desired));
    scheduleSave();
  }
  res.json({ code: desired });
});

// Check if a room exists & fetch state (HTTP fallback + initial check)
app.get('/api/rooms/:code', (req, res) => {
  const code = sanitizeRoomCode(req.params.code);
  const playerId = typeof req.query.playerId === 'string' ? req.query.playerId.trim().slice(0, 80) : '';
  const room = rooms.get(code);
  if (!room) {
    res.status(404).json({ error: 'No private room found with that code yet.' });
    return;
  }
  let role: PlayerRole = 'host';
  if (playerId && room.players.guest?.id === playerId) {
    role = 'guest';
  }
  res.json({
    exists: true,
    role,
    state: buildPublicView(room, role),
  });
});

// HTTP fallback for joining and actions (keeps two phones synced even on strict corporate/mobile proxies)
app.post('/api/rooms/:code/action', (req, res) => {
  const code = sanitizeRoomCode(req.params.code);
  const body = req.body as ClientToServerMessage;
  if (!code || !body?.playerId) {
    res.status(400).json({ error: 'Missing room code or player identifier.' });
    return;
  }
  let room = rooms.get(code);
  if (body.type === 'join') {
    if (!room) {
      room = createRoomState(code);
      rooms.set(code, room);
    }
    const result = assignPlayerToRoom(room, body.playerId.slice(0, 80), body.name);
    if ('error' in result) {
      res.status(409).json({ error: result.error });
      return;
    }
    broadcastRoom(room);
    res.json({
      role: result.role,
      playerId: body.playerId,
      state: buildPublicView(room, result.role),
    });
    return;
  }

  if (!room) {
    res.status(404).json({ error: 'Room not found.' });
    return;
  }

  const role: PlayerRole | null =
    room.players.host?.id === body.playerId
      ? 'host'
      : room.players.guest?.id === body.playerId
      ? 'guest'
      : null;

  if (!role) {
    res.status(403).json({ error: 'You are not joined to this room.' });
    return;
  }

  const result = applyGameAction(room, role, body);
  if (result.error) {
    res.status(400).json({ error: result.error });
    return;
  }
  const latestRoom = rooms.get(code) || room;
  if (result.reaction) {
    broadcastReaction(latestRoom, result.reaction);
  }
  broadcastRoom(latestRoom);
  res.json({
    role,
    state: buildPublicView(latestRoom, role),
  });
});

const httpServer = http.createServer(app);
const wss = new WebSocketServer({ server: httpServer, path: '/ws' });

wss.on('connection', (ws) => {
  ws.on('message', (raw) => {
    let msg: ClientToServerMessage;
    try {
      msg = JSON.parse(raw.toString()) as ClientToServerMessage;
    } catch {
      sendJson(ws, { type: 'error', message: 'Invalid message payload.' });
      return;
    }

    if (msg.type === 'ping') {
      const existing = socketMeta.get(ws);
      if (existing) {
        existing.lastPong = Date.now();
        const room = rooms.get(existing.code);
        const player = room?.players[existing.role];
        if (player) {
          player.lastSeen = Date.now();
          if (!player.connected) {
            player.connected = true;
            if (room) broadcastRoom(room);
          }
        }
      }
      sendJson(ws, { type: 'pong' });
      return;
    }

    if (msg.type === 'join') {
      const code = sanitizeRoomCode(msg.code || '');
      const playerId = (msg.playerId || '').trim().slice(0, 80);
      if (code.length < 4 || !playerId) {
        sendJson(ws, { type: 'error', message: 'Please enter a valid room code.' });
        return;
      }

      let room = rooms.get(code);
      if (!room) {
        room = createRoomState(code);
        rooms.set(code, room);
      }

      const result = assignPlayerToRoom(room, playerId, msg.name);
      if ('error' in result) {
        sendJson(ws, { type: 'error', message: result.error });
        return;
      }

      // Remove prior mapping if this socket re-joined
      const oldMeta = socketMeta.get(ws);
      if (oldMeta) {
        roomSockets.get(oldMeta.code)?.delete(oldMeta);
      }

      const meta: ConnectedSocket = {
        ws,
        code,
        playerId,
        role: result.role,
        lastPong: Date.now(),
      };
      socketMeta.set(ws, meta);
      if (!roomSockets.has(code)) {
        roomSockets.set(code, new Set());
      }
      roomSockets.get(code)!.add(meta);

      broadcastRoom(room);
      return;
    }

    const meta = socketMeta.get(ws);
    if (!meta) {
      sendJson(ws, { type: 'error', message: 'Please join a room first.' });
      return;
    }
    const room = rooms.get(meta.code);
    if (!room) {
      sendJson(ws, { type: 'error', message: 'Room no longer exists.' });
      return;
    }

    const result = applyGameAction(room, meta.role, msg);
    if (result.error) {
      sendJson(ws, { type: 'error', message: result.error });
      return;
    }
    const latestRoom = rooms.get(meta.code) || room;
    if (result.reaction) {
      broadcastReaction(latestRoom, result.reaction);
    }
    broadcastRoom(latestRoom);
  });

  ws.on('close', () => {
    const meta = socketMeta.get(ws);
    if (!meta) return;
    socketMeta.delete(ws);
    const sockets = roomSockets.get(meta.code);
    if (sockets) {
      sockets.delete(meta);
      if (sockets.size === 0) {
        roomSockets.delete(meta.code);
      }
    }

    // Only mark disconnected if player has no other open socket in the same room
    const stillOpen = Array.from(roomSockets.get(meta.code) || []).some(
      (s) => s.playerId === meta.playerId && s.ws.readyState === WebSocket.OPEN
    );
    if (!stillOpen) {
      const room = rooms.get(meta.code);
      const player = room?.players[meta.role];
      if (room && player) {
        player.connected = false;
        player.stage3Holding = false;
        if (room.stage === 'stage3') {
          room.stage3SyncStartAt = null;
        }
        broadcastRoom(room);
      }
    }
  });
});

// Clean up stale sockets that stopped responding
setInterval(() => {
  const cutoff = Date.now() - 40_000;
  for (const [ws, meta] of socketMeta.entries()) {
    if (meta.lastPong < cutoff) {
      ws.terminate();
    }
  }
}, 15_000);

async function startServer(): Promise<void> {
  if (!isProduction) {
    const { createServer: createViteServer } = await import('vite');
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distDir = path.resolve(__dirname, 'dist');
    app.use(express.static(distDir));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(distDir, 'index.html'));
    });
  }

  httpServer.listen(PORT, '0.0.0.0', () => {
    console.log(`Server listening on http://localhost:${PORT}`);
  });
}

startServer().catch((err) => {
  console.error('Failed to start server:', err);
  process.exit(1);
});
