// Flick Football online server.
// - Serves the game page (so friends can also play in a browser).
// - Runs rooms with 4-letter codes and 4 seats (Red DEF, Red ATT, Blue DEF, Blue ATT).
// - Relays game messages. The room host's phone runs the match (physics, rules,
//   timers) and streams snapshots; everyone else sends their flicks to the host.
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
// public/index.html when deployed on its own, else the game file one folder up
const GAME_FILES = [path.join(__dirname, 'public', 'index.html'), path.join(__dirname, '..', 'index.html')];

const server = http.createServer((req, res) => {
  if (req.url === '/health') { res.writeHead(200); return res.end('ok'); }
  if (req.url === '/' || req.url.startsWith('/?') || req.url === '/index.html') {
    const file = GAME_FILES.find(f => fs.existsSync(f));
    if (!file) { res.writeHead(404); return res.end('game file missing'); }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
    return fs.createReadStream(file).pipe(res);
  }
  res.writeHead(404); res.end('not found');
});

const wss = new WebSocketServer({ server, path: '/ws' });
const rooms = new Map();   // code -> room
const SEATS = 4;
const TOUR_MAX = 8;      // players in an online tournament room
const LETTERS = 'ABCDEFGHJKLMNPQRSTUVWXYZ';   // no I / O (look like 1 / 0)

function newCode() {
  let c;
  do { c = Array.from({ length: 4 }, () => LETTERS[Math.floor(Math.random() * LETTERS.length)]).join(''); } while (rooms.has(c));
  return c;
}
// LAG_MS=150 adds a fake one-way delay to every relayed message (for testing a slow connection)
const LAG = +process.env.LAG_MS || 0;
const out = (ws, s) => { if (ws && ws.readyState === 1) ws.send(s); };
const deliver = (ws, s) => LAG ? setTimeout(() => out(ws, s), LAG) : out(ws, s);
const send = (ws, o) => deliver(ws, JSON.stringify(o));
const validCfg = c => Array.isArray(c) && c.length === 3 && [1, 3, 5].includes(c[0]) && [0, 15, 30].includes(c[1]) && [0, 3, 5, 10].includes(c[2]);
const validArena = a => typeof a === 'string' && /^[a-z]{1,12}$/.test(a);
const cleanName = n => String(n || '').replace(/[^\p{L}\p{N} ._-]/gu, '').trim().slice(0, 10) || 'PLAYER';

function roster(room) {
  return {
    t: 'roster', code: room.code, host: room.host, started: room.started, theme: room.theme, arena: room.arena,
    kind: room.kind, tour: room.tour, cfg: room.cfg,
    players: [...room.players.values()].map(p => ({ cid: p.cid, name: p.name, seat: p.seat, online: p.online })),
  };
}
function broadcast(room, o, exceptCid) {
  const s = JSON.stringify(o);
  for (const p of room.players.values()) if (p.cid !== exceptCid && p.ws) deliver(p.ws, s);
}
const freeSeat = room => { for (let s = 0; s < SEATS; s++) if (![...room.players.values()].some(p => p.seat === s)) return s; return -1; };

function removePlayer(room, cid) {
  room.players.delete(cid);
  if (!room.players.size) { rooms.delete(room.code); return; }
  if (room.host === cid) room.host = [...room.players.keys()][0];   // lobby: hand host to someone else
  broadcast(room, roster(room));
}

wss.on('connection', ws => {
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  let room = null, me = null;

  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch (_) { return; }
    if (!m || typeof m.t !== 'string') return;

    if (m.t === 'create' || m.t === 'join') {
      if (room) return;
      const cid = String(m.cid || '').slice(0, 40);
      if (!cid) return;
      if (m.t === 'create') {
        room = {
          code: newCode(), host: cid, started: false, players: new Map(), empty: 0,
          theme: [{ skin: 'classic', names: true }, { skin: 'classic', names: true }],   // coin style per team
          arena: validArena(m.arena) ? m.arena : 'classic',                                // stadium (host picks)
          // 'tour' = online tournament room: up to 8 players, 2 play each match, the rest watch
          kind: m.kind === 'tour' ? 'tour' : 'match', tour: null,
          cfg: validCfg(m.cfg) ? m.cfg : [3, 30, 5],          // match settings: goals to win, turn seconds, minutes
        };
        rooms.set(room.code, room);
      } else {
        room = rooms.get(String(m.code || '').toUpperCase().trim());
        if (!room) { send(ws, { t: 'error', code: 'noroom', msg: 'No room with that code' }); room = null; return; }
      }
      const old = room.players.get(cid);
      if (old) {                                   // re-join after a dropped connection
        // the same player opened the room somewhere else: tell the old screen so it doesn't fight back
        if (old.ws && old.ws !== ws) { send(old.ws, { t: 'replaced' }); try { old.ws.close(); } catch (_) {} }
        old.ws = ws; old.online = true; me = old;
      } else {
        const isTour = room.kind === 'tour';
        if (room.started && !isTour) { send(ws, { t: 'error', msg: 'That match has already started' }); room = null; return; }
        // tournament rooms: everyone waits as a spectator (seat -1) until it is their match
        const seat = isTour ? (room.players.size < TOUR_MAX ? -1 : -2) : freeSeat(room);
        if (seat === -2 || (!isTour && seat < 0)) { send(ws, { t: 'error', msg: isTour ? 'Tournament is full (8 players)' : 'Room is full (4 players)' }); room = null; return; }
        me = { cid, name: cleanName(m.name), seat, online: true, ws };
        room.players.set(cid, me);
      }
      send(ws, { t: 'joined', code: room.code, cid, started: room.started });
      broadcast(room, roster(room));
      return;
    }
    if (!room || !me) return;
    const host = room.players.get(room.host);

    switch (m.t) {
      case 'seat': {
        const s = m.seat | 0;
        if (room.started || room.kind === 'tour' || s < 0 || s >= SEATS) return;
        if ([...room.players.values()].some(p => p.seat === s)) return;
        me.seat = s;
        broadcast(room, roster(room));
        break;
      }
      case 'cfg':                                    // only the host sets goals / turn timer / match time
        if (me.cid !== room.host || room.started || !validCfg(m.cfg)) return;
        room.cfg = m.cfg;
        broadcast(room, roster(room));
        break;
      case 'hb': break;                              // heartbeat: keeps the free server awake in a quiet lobby
      case 'arena':                                  // only the host picks the stadium
        if (me.cid !== room.host || room.started || !validArena(m.arena)) return;
        room.arena = m.arena;
        broadcast(room, roster(room));
        break;
      case 'theme': {                                // a player sets THEIR team's coin style
        const skin = String(m.skin || '');
        if (room.started || me.seat < 0 || !/^[a-z]{1,12}$/.test(skin)) return;
        room.theme[me.seat >> 1] = { skin, names: m.names !== false };
        broadcast(room, roster(room));
        break;
      }
      case 'start': {
        if (me.cid !== room.host || room.started || room.kind === 'tour') return;
        const teams = [0, 1].map(t => [...room.players.values()].filter(p => (p.seat >> 1) === t).length);
        if (!teams[0] || !teams[1]) { send(ws, { t: 'error', msg: 'Each team needs at least 1 player' }); return; }
        room.started = true;
        broadcast(room, { t: 'start' });
        broadcast(room, roster(room));
        break;
      }
      case 'tour':                                   // host: the tournament bracket/table, shared with everyone
        if (me.cid !== room.host || room.kind !== 'tour') return;
        if (JSON.stringify(m.tour || null).length > 20000) return;
        room.tour = m.tour || null;
        broadcast(room, roster(room));
        break;
      case 'tourMatch': {                            // host: start the next match between players a and b
        if (me.cid !== room.host || room.kind !== 'tour' || room.started) return;
        const a = room.players.get(m.a), b = room.players.get(m.b);
        if (!a || !b || a === b || !a.online || !b.online) { send(ws, { t: 'error', msg: 'One of those players is not here' }); return; }
        for (const p of room.players.values()) p.seat = -1;   // everyone else watches
        a.seat = 0; b.seat = 2;                                 // RED vs BLUE
        room.started = true;
        broadcast(room, roster(room));                          // seats first, so the host knows who plays
        broadcast(room, { t: 'start' });
        break;
      }
      case 'lobby':                                  // host: back to the lobby after a match
        if (me.cid !== room.host) return;
        room.started = false;
        if (room.kind === 'tour') for (const p of room.players.values()) p.seat = -1;
        // (tournament players who dropped keep their place, they can come back between matches)
        for (const [cid, p] of room.players) if (!p.online && room.kind !== 'tour') room.players.delete(cid);
        broadcast(room, { t: 'lobby' });
        broadcast(room, roster(room));
        break;
      case 'snap': case 'over': case 'shotStart':    // host -> everyone
        if (me.cid !== room.host) return;
        broadcast(room, m, me.cid);
        break;
      case 'shot': case 'skip': case 'passTurn': case 'celebrate':   // player -> host
        if (host) send(host.ws, { ...m, seat: me.seat });
        break;
      case 'aim': case 'ping': case 'chat':          // player -> everyone else
        broadcast(room, { ...m, seat: me.seat, name: me.name }, me.cid);
        break;
      case 'leave': {
        const hostQuit = room.started && me.cid === room.host;
        if (hostQuit) { broadcast(room, { t: 'hostLeft' }, me.cid); rooms.delete(room.code); }
        else removePlayer(room, me.cid);
        room = null; me = null;
        break;
      }
    }
  });

  ws.on('close', () => {
    if (!room || !me || me.ws !== ws) return;
    if (!room.started && room.kind !== 'tour') return removePlayer(room, me.cid);
    me.online = false; me.ws = null;               // keep the seat (and tournament place) so they can re-join
    broadcast(room, roster(room));
    if (me.cid === room.host) {
      const r = room, host = me;
      setTimeout(() => {
        if (host.online || rooms.get(r.code) !== r) return;
        if (r.started) {
          // The host's phone runs the match: it didn't come back, so the match ends for everyone
          broadcast(r, { t: 'hostLeft' });
          rooms.delete(r.code);
        } else {
          // tournament between matches: someone else who is here becomes the host
          const next = [...r.players.values()].find(p => p.online);
          if (!next) return;
          r.host = next.cid;
          broadcast(r, roster(r));
        }
      }, 20000);
    }
  });
});

// Keep connections alive through proxies, drop dead ones, clean up abandoned rooms
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false; try { ws.ping(); } catch (_) {}
  }
  for (const room of rooms.values()) {
    const anyone = [...room.players.values()].some(p => p.online);
    room.empty = anyone ? 0 : room.empty + 1;
    if (room.empty > 8) rooms.delete(room.code);    // ~4 min with nobody connected
  }
}, 30000);

server.listen(PORT, () => console.log(`Flick Football server on http://localhost:${PORT}`));
