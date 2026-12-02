'use strict';
/*
  Murderbro sunucusu — bağımlılık YOK (npm install gerekmez).
  Çalıştır:   node server.js            (varsayılan port 3000, PORT=8080 node server.js ile değiştir)
  Oyun:       tarayıcıdan  http://SUNUCU_IP:3000  (murderbro.html bu dosyayla aynı klasörde olmalı)

  Mimari: Sunucu sadece ODA yönetir ve mesaj iletir (relay). Oyunu odayı kuran kişinin (host)
  tarayıcısı çalıştırır; botlar da orada döner. Diğer oyuncular host'a girdi gönderir, host'tan
  görüntü alır. Host odadan çıkarsa oda kapanır.
*/
const http = require('http'), fs = require('fs'), os = require('os'), path = require('path'), crypto = require('crypto');

const PORT = +process.env.PORT || 3000;
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const MAXP = 20;            // odadaki en fazla kişi (insan + bot toplamı 20)
const MAXMSG = 1 << 20;     // tek mesaj üst sınırı (1MB)
const HTML = path.join(__dirname, 'murderbro.html');

const rooms = new Map();
let cid = 0;

const clean = (s, n, d) => String(s == null ? '' : s).replace(/[\u0000-\u001f<>&"]/g, '').trim().slice(0, n) || d;
const okSkin = s => (typeof s === 'string' && /^data:image\/png;base64,[A-Za-z0-9+/=]+$/.test(s) && s.length < 60000) ? s : null;
const nameOf = (s, d) => clean(s, 12, d).replace(/\s+/g, '_');

/* ---------- HTTP ---------- */
const server = http.createServer((req, res) => {
  const u = req.url.split('?')[0];
  if (u === '/' || u === '/index.html' || u === '/murderbro.html') {
    fs.readFile(HTML, (e, b) => {
      if (e) { res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' }); return res.end('murderbro.html bulunamadı: server.js ile AYNI klasörde olmalı'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
      res.end(b);
    });
  } else if (u === '/health') { res.writeHead(200); res.end('ok'); }
  else { res.writeHead(404); res.end('404'); }
});

server.on('upgrade', (req, sock) => {
  if (!/^\/ws/.test(req.url) || String(req.headers.upgrade).toLowerCase() !== 'websocket' || !req.headers['sec-websocket-key']) { sock.destroy(); return; }
  const acc = crypto.createHash('sha1').update(req.headers['sec-websocket-key'] + GUID).digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + acc + '\r\n\r\n');
  sock.setNoDelay(true);
  attach({ id: ++cid, sock, room: null, slot: -1, name: '', skin: null, dead: false, seen: Date.now(), rl: 0, rlT: Date.now() });
});

/* ---------- WebSocket çerçeveleme (RFC 6455, minimal) ---------- */
function frame(str) {
  const p = Buffer.from(str), n = p.length; let h;
  if (n < 126) h = Buffer.from([0x81, n]);
  else if (n < 65536) { h = Buffer.alloc(4); h[0] = 0x81; h[1] = 126; h.writeUInt16BE(n, 2); }
  else { h = Buffer.alloc(10); h[0] = 0x81; h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([h, p]);
}
function send(c, o) {
  if (!c || c.dead) return;
  try {
    if (c.sock.writableLength > 4e6) return drop(c); // çok yavaş istemci
    c.sock.write(frame(typeof o === 'string' ? o : JSON.stringify(o)));
  } catch (e) { }
}

function attach(c) {
  let buf = Buffer.alloc(0), frag = [];
  c.sock.on('data', d => {
    c.seen = Date.now();
    buf = Buffer.concat([buf, d]);
    for (; ;) {
      if (buf.length < 2) break;
      const b0 = buf[0], b1 = buf[1], fin = b0 & 128, op = b0 & 15, masked = b1 & 128;
      let len = b1 & 127, off = 2;
      if (len === 126) { if (buf.length < 4) break; len = buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (buf.length < 10) break; len = Number(buf.readBigUInt64BE(2)); off = 10; }
      if (len > MAXMSG) return drop(c);
      const hl = off + (masked ? 4 : 0), need = hl + len;
      if (buf.length < need) break;
      let payload = Buffer.from(buf.slice(hl, need));
      if (masked) { const m = buf.slice(off, off + 4); for (let i = 0; i < payload.length; i++) payload[i] ^= m[i & 3]; }
      buf = buf.slice(need);
      if (op === 8) return drop(c);
      if (op === 9) { try { c.sock.write(Buffer.concat([Buffer.from([0x8A, Math.min(125, payload.length)]), payload.slice(0, 125)])); } catch (e) { } continue; }
      if (op === 10) continue;
      if (op === 0 || op === 1 || op === 2) {
        frag.push(payload);
        if (fin) { const full = Buffer.concat(frag); frag = []; onMsg(c, full.toString('utf8')); if (c.dead) return; }
      }
    }
  });
  c.sock.on('close', () => drop(c));
  c.sock.on('error', () => drop(c));
}

/* ---------- Oda mantığı ---------- */
function lobby(r, skins) {
  const pl = [...r.clients.values()].sort((a, b) => a.slot - b.slot);
  for (const c of pl) {
    send(c, {
      t: 'lobby', code: r.code, you: c.slot, host: c === r.host ? 1 : 0, bots: r.bots, imp: r.imp, pub: r.pub, started: r.started,
      tk: c.tk, pl: pl.map(p => ({ s: p.slot, n: p.name, h: p === r.host ? 1 : 0, sk: (skins && c === r.host) ? p.skin : undefined }))
    });
  }
}
function newCode() {
  const A = 'ABCDEFGHJKLMNPQRSTUVWXYZ';
  for (let k = 0; k < 200; k++) { let s = ''; for (let i = 0; i < 4; i++) s += A[Math.random() * A.length | 0]; if (!rooms.has(s)) return s; }
  return null;
}
function uniqueName(r, name) {
  const used = new Set([...r.clients.values()].map(c => c.name.toLowerCase()));
  let n = name, k = 2;
  while (used.has(n.toLowerCase())) n = name.slice(0, 10) + k++;
  return n;
}
function addClient(r, c, m) {
  let s = 0; const taken = new Set([...r.clients.keys()]); while (taken.has(s)) s++;
  c.room = r; c.slot = s; c.name = uniqueName(r, nameOf(m.name, 'Oyuncu')); c.skin = okSkin(m.skin);
  if (!c.tk) c.tk = crypto.randomBytes(12).toString('hex');
  r.clients.set(s, c);
  lobby(r);
}
// reserve=true: bağlantı koptu (oyun sürerken slot 60 sn saklanır, aynı token ile geri dönülebilir)
function leave(c, reserve) {
  const r = c.room; if (!r) return;
  c.room = null; r.clients.delete(c.slot);
  if (c === r.host) {
    if (r.gone) { for (const g of r.gone.values()) clearTimeout(g.timer); r.gone.clear(); }
    for (const o of r.clients.values()) { o.room = null; send(o, { t: 'closed' }); }
    r.clients.clear(); rooms.delete(r.code);
  } else if (r.started && reserve && r.host) {
    r.gone = r.gone || new Map();
    const slot = c.slot, tk = c.tk;
    const timer = setTimeout(() => {
      r.gone.delete(tk);
      if (r.host) send(r.host, { t: 'left', s: slot });
      if (r.clients.size) lobby(r);
    }, 60000);
    r.gone.set(tk, { slot, name: c.name, skin: c.skin, timer });
    lobby(r);
  } else {
    if (r.started && r.host) send(r.host, { t: 'left', s: c.slot });
    if (r.clients.size === 0 && !(r.gone && r.gone.size)) rooms.delete(r.code); else lobby(r);
  }
  c.slot = -1;
}
function drop(c) {
  if (c.dead) return;
  leave(c, true); c.dead = true;
  try { c.sock.destroy(); } catch (e) { }
}
const err = (c, x) => send(c, { t: 'err', x });

function onMsg(c, txt) {
  const now = Date.now();
  if (now - c.rlT > 1000) { c.rlT = now; c.rl = 0; }
  if (++c.rl > 600) return drop(c);
  let m; try { m = JSON.parse(txt); } catch (e) { return; }
  if (!m || typeof m !== 'object') return;
  const r = c.room;
  switch (m.t) {
    case 'ping': send(c, { t: 'pong' }); break;
    case 'list': {
      const l = [];
      for (const q of rooms.values()) if (q.pub && !q.started && q.clients.size < MAXP) l.push({ c: q.code, h: q.host.name, n: q.clients.size, m: MAXP });
      send(c, { t: 'rooms', l }); break;
    }
    case 'create': {
      if (r) return err(c, 'Zaten bir odadasın');
      const code = newCode(); if (!code) return err(c, 'Sunucu dolu');
      const room = { code, host: c, clients: new Map(), started: false, pub: !!m.pub, bots: m.bots === undefined ? 5 : Math.max(0, Math.min(5, m.bots | 0)), imp: Math.max(1, Math.min(3, m.imp | 0 || 1)) };
      rooms.set(code, room); addClient(room, c, m); break;
    }
    case 'join': {
      if (r) return err(c, 'Zaten bir odadasın');
      const room = rooms.get(String(m.code || '').toUpperCase().trim());
      if (!room) return err(c, 'Oda bulunamadı');
      if (m.tk && room.gone && room.gone.has(m.tk)) {
        const g = room.gone.get(m.tk);
        clearTimeout(g.timer); room.gone.delete(m.tk);
        c.room = room; c.slot = g.slot; c.name = g.name; c.skin = g.skin; c.tk = m.tk;
        room.clients.set(g.slot, c); lobby(room, true); break;
      }
      if (room.started) return err(c, 'Oyun zaten başladı');
      if (room.clients.size >= MAXP) return err(c, 'Oda dolu');
      addClient(room, c, m); break;
    }
    case 'leave': leave(c, false); break;
    case 'cfg':
      if (!r || c !== r.host || r.started) return;
      r.bots = Math.max(0, Math.min(5, m.bots | 0)); r.imp = Math.max(1, Math.min(3, m.imp | 0 || 1));
      lobby(r); break;
    case 'start':
      if (!r || c !== r.host || r.started) return;
      if (r.clients.size + r.bots < 3) return err(c, 'En az 3 oyuncu gerek');
      r.started = true; lobby(r, true); break;
    case 'reset':
      if (!r || c !== r.host) return;
      r.started = false; lobby(r); break;
    case 'up': // istemci -> host
      if (!r || c === r.host || !r.host) return;
      send(r.host, { t: 'm', s: c.slot, d: m.d }); break;
    case 'dn': // host -> istemci(ler)
      if (!r || c !== r.host) return;
      if (m.to === 'all') { for (const o of r.clients.values()) if (o !== c) send(o, { t: 'm', d: m.d }); }
      else { const o = r.clients.get(m.to | 0); if (o && o !== c) send(o, { t: 'm', d: m.d }); }
      break;
  }
}

/* ---------- Canlılık kontrolü ---------- */
setInterval(() => {
  const now = Date.now();
  for (const r of [...rooms.values()]) for (const c of [...r.clients.values()]) {
    if (now - c.seen > 90000) { drop(c); continue; }
    try { c.sock.write(Buffer.from([0x89, 0x00])); } catch (e) { }
  }
}, 20000).unref();

server.listen(PORT, '0.0.0.0', () => {
  console.log('Murderbro sunucusu çalışıyor → port ' + PORT);
  const nets = os.networkInterfaces();
  console.log('  Bu bilgisayardan : http://localhost:' + PORT);
  for (const k of Object.keys(nets)) for (const n of nets[k]) if (n.family === 'IPv4' && !n.internal) console.log('  Aynı ağdan (' + k + ') : http://' + n.address + ':' + PORT);
  console.log('Odalar sunucuda tutulur, oyunu oda kurucusunun tarayıcısı çalıştırır.');
});
