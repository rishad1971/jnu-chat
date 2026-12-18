const express = require('express');
const http = require('http');
const { Server } = require('socket.io');

const app = express();
const srv = http.createServer(app);
const io = new Server(srv);
app.use(express.static('public'));

const BATCHES = [19, 20, 21];
const waiting = new Map();
const partner = new Map();
const strikes = new Map();
const banned = new Map();

const ipOf = s => (s.handshake.headers['x-forwarded-for'] || s.handshake.address || '').split(',')[0].trim();

let ct;
function counts() {
  clearTimeout(ct);
  ct = setTimeout(() => {
    const c = {};
    for (const [, k] of io.sockets.sockets) if (k.data.batch) c[k.data.batch] = (c[k.data.batch] || 0) + 1;
    io.emit('counts', c);
  }, 400);
}

function leave(s) {
  const b = s.data.batch;
  if (b && waiting.get(b) === s.id) waiting.delete(b);
  const p = partner.get(s.id);
  if (p) {
    partner.delete(s.id);
    partner.delete(p);
    io.to(p).emit('ended');
  }
}

io.on('connection', s => {
  counts();
  let lastMsg = 0;

  s.on('find', batch => {
    if (!BATCHES.includes(batch)) return;
    const until = banned.get(ipOf(s));
    if (until && until > Date.now()) return s.emit('banned');
    leave(s);
    s.data.batch = batch;
    const wid = waiting.get(batch);
    const other = wid && wid !== s.id && io.sockets.sockets.get(wid);
    if (other) {
      waiting.delete(batch);
      partner.set(s.id, other.id);
      partner.set(other.id, s.id);
      s.emit('matched');
      other.emit('matched');
    } else {
      waiting.set(batch, s.id);
      s.emit('waiting');
    }
    counts();
  });

  s.on('msg', text => {
    const p = partner.get(s.id);
    if (!p || typeof text !== 'string') return;
    const now = Date.now();
    if (now - lastMsg < 300) return;
    lastMsg = now;
    text = text.trim().slice(0, 500);
    if (text) io.to(p).emit('msg', text);
  });

  s.on('typing', v => {
    const p = partner.get(s.id);
    if (p) io.to(p).emit('typing', !!v);
  });
s.on('seen', () => {
    const p = partner.get(s.id);
    if (p) io.to(p).emit('seen');
  });
  s.on('report', () => {
    const p = partner.get(s.id);
    const other = p && io.sockets.sockets.get(p);
    if (!other) return;
    const ip = ipOf(other);
    const n = (strikes.get(ip) || 0) + 1;
    strikes.set(ip, n);
    if (n >= 3) { banned.set(ip, Date.now() + 3600e3); strikes.delete(ip); }
    leave(s);
  });

  s.on('leave', () => { leave(s); s.data.batch = null; counts(); });
  s.on('disconnect', () => { leave(s); counts(); });
});

const PORT = process.env.PORT || 3000;
srv.listen(PORT, () => console.log('running on port ' + PORT));
