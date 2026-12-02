/* Cidade Conectada — servidor do modo online (sem dependências: só Node.js 16+)
 * Serve o jogo (index.html) e implementa a API que o cliente usa:
 *   GET  /api/ping    -> { ok, port, nets }
 *   GET  /api/events  -> Server-Sent Events da sala (?room=&id=&name=)
 *   POST /api/send    -> { room, id, type, data }
 *   GET/POST /api/rank
 */
const http = require('http'), fs = require('fs'), os = require('os'), path = require('path');
const PORT = +process.env.PORT || 3000;
const INDEX = path.join(__dirname, 'index.html');
const MAX_ROOMS = 200, MAX_PEERS = 20, MAX_BODY = 20 * 1024, GRACE_MS = 30000, BEAT_MS = 15000;

const rooms = new Map();            // código -> { peers: Map(id -> peer), last: {} }
const rank = new Map();             // nome -> { name, pts, w, m }

const cleanCode = s => String(s || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 8);
const cleanName = s => String(s || 'Jogador').replace(/[<>&"'`]/g, '').trim().slice(0, 14) || 'Jogador';
const cleanId = s => String(s || '').replace(/[^a-z0-9]/gi, '').slice(0, 16);

function sse(res, event, data) { res.write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`); }
function peerList(room) {
  let first = true;
  return [...room.peers.values()].map(p => { const h = first; first = false; return { id: p.id, name: p.name, squad: p.squad, host: h }; });
}
function toAll(room, event, data) { for (const p of room.peers.values()) for (const r of p.res) sse(r, event, data); }
function isHost(room, id) { const f = room.peers.values().next().value; return !!f && f.id === id; }
function dropPeer(code, id) {
  const room = rooms.get(code); if (!room) return;
  room.peers.delete(id);
  if (!room.peers.size) rooms.delete(code); else toAll(room, 'peers', peerList(room));
}

function json(res, code, obj) {
  res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(obj));
}
function body(req) {
  return new Promise((ok, no) => {
    let n = 0, b = '';
    req.on('data', c => { n += c.length; if (n > MAX_BODY) { no(new Error('grande')); req.destroy(); } else b += c; });
    req.on('end', () => { try { ok(JSON.parse(b || '{}')); } catch (e) { no(e); } });
    req.on('error', no);
  });
}
function lanAddresses() {
  const out = [];
  for (const [name, list] of Object.entries(os.networkInterfaces()))
    for (const a of list || []) if (a.family === 'IPv4' && !a.internal) out.push({ name, address: a.address });
  return out;
}

function events(req, res, q) {
  const code = cleanCode(q.get('room')), id = cleanId(q.get('id'));
  if (code.length < 3 || !id) return json(res, 400, { error: 'sala ou id inválido' });
  let room = rooms.get(code);
  if (!room) {
    if (rooms.size >= MAX_ROOMS) return json(res, 503, { error: 'servidor cheio' });
    room = { peers: new Map(), last: {} }; rooms.set(code, room);
  }
  let peer = room.peers.get(id);
  if (!peer && room.peers.size >= MAX_PEERS) return json(res, 403, { error: 'sala cheia' });
  if (!peer) { peer = { id, name: cleanName(q.get('name')), squad: -1, res: new Set(), timer: null, hits: [] }; room.peers.set(id, peer); }
  clearTimeout(peer.timer); peer.timer = null;

  res.writeHead(200, {
    'Content-Type': 'text/event-stream; charset=utf-8', 'Cache-Control': 'no-cache, no-transform',
    'Connection': 'keep-alive', 'X-Accel-Buffering': 'no'
  });
  res.write('retry: 2000\n\n');
  peer.res.add(res);
  sse(res, 'peers', peerList(room));
  sse(res, 'state', room.last);          // quem entra depois recebe o estado atual da partida
  toAll(room, 'peers', peerList(room));

  const beat = setInterval(() => res.write(': ping\n\n'), BEAT_MS);
  req.on('close', () => {
    clearInterval(beat); peer.res.delete(res);
    if (!peer.res.size) peer.timer = setTimeout(() => dropPeer(code, id), GRACE_MS); // tolera queda rápida de rede
  });
}

async function send(req, res) {
  let m; try { m = await body(req); } catch (e) { return json(res, 400, { error: 'corpo inválido' }); }
  const room = rooms.get(cleanCode(m.room)), id = cleanId(m.id), type = String(m.type || '');
  const peer = room && room.peers.get(id);
  if (!peer) return json(res, 404, { error: 'você não está nesta sala' });
  const now = Date.now(); peer.hits = peer.hits.filter(t => now - t < 10000);
  if (peer.hits.push(now) > 60) return json(res, 429, { error: 'devagar' });
  const data = m.data && typeof m.data === 'object' ? m.data : {};

  if (type === 'squad') {
    peer.squad = data.squad === 0 || data.squad === 1 ? data.squad : -1;
    toAll(room, 'peers', peerList(room)); return json(res, 200, { ok: true });
  }
  if (!['start', 'round', 'sel', 'lock', 'chat'].includes(type)) return json(res, 400, { error: 'tipo desconhecido' });
  if ((type === 'start' || type === 'round') && !isHost(room, id)) return json(res, 403, { error: 'só o anfitrião' });

  const msg = { from: id, type, data };
  if (type === 'start') room.last = {};
  if (type === 'round') { delete room.last.lock0; delete room.last.lock1; }
  const k = type === 'lock' ? 'lock' + (data.i === 1 ? 1 : 0) : type;
  if (['start', 'round', 'lock0', 'lock1'].includes(k)) room.last[k] = msg;
  toAll(room, 'msg', msg);                // inclui quem enviou (o cliente depende disso para "lock")
  json(res, 200, { ok: true });
}

async function rankApi(req, res) {
  if (req.method === 'POST') {
    let a; try { a = await body(req); } catch (e) { return json(res, 400, { error: 'corpo inválido' }); }
    if (!Array.isArray(a)) return json(res, 400, { error: 'esperado uma lista' });
    for (const e of a.slice(0, 4)) {
      const name = String(e && e.name || '').replace(/[<>&"'`]/g, '').trim().slice(0, 60); if (!name) continue;
      if (!rank.has(name) && rank.size >= 500) continue;
      const x = rank.get(name) || { name, pts: 0, w: 0, m: 0 }; rank.set(name, x);
      x.pts += Math.max(0, Math.min(100, +e.pts || 0)); x.w += e.win ? 1 : 0; x.m++;
    }
    return json(res, 200, { ok: true });
  }
  json(res, 200, [...rank.values()].sort((a, b) => b.pts - a.pts).slice(0, 50));
}

http.createServer((req, res) => {
  const u = new URL(req.url, 'http://x'), p = u.pathname;
  res.setHeader('X-Content-Type-Options', 'nosniff');
  if (p.startsWith('/api/')) {            // permite abrir o index.html de qualquer lugar (inclusive do computador)
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
    if (req.method === 'OPTIONS') { res.writeHead(204); return res.end(); }
  }
  if (p === '/api/ping') return json(res, 200, { ok: true, port: PORT, nets: lanAddresses() });
  if (p === '/api/events' && req.method === 'GET') return events(req, res, u.searchParams);
  if (p === '/api/send' && req.method === 'POST') return send(req, res);
  if (p === '/api/rank') return rankApi(req, res);
  if (p === '/' || p === '/index.html') {
    return fs.readFile(INDEX, (e, buf) => {
      if (e) { res.writeHead(500); return res.end('index.html não encontrado ao lado do server.js'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' }); res.end(buf);
    });
  }
  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }); res.end('Não encontrado');
}).listen(PORT, '0.0.0.0', () => {
  console.log('\n🚑 Cidade Conectada — servidor online!');
  console.log('   Neste computador:  http://localhost:' + PORT);
  lanAddresses().forEach(n => console.log('   Na mesma rede:     http://' + n.address + ':' + PORT + '  (' + n.name + ')'));
  console.log('\n   Deixe esta janela aberta. Ctrl+C para encerrar.\n');
});
