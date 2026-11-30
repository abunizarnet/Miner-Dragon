const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');
const PiNetwork = require('pi-backend');

const PORT = process.env.PORT || 4173;
const rooms = new Map();
const PI_API_BASE = process.env.PI_API_BASE || 'https://api.minepi.com/v2';
const PI_NOTIFICATIONS_URL = process.env.PI_NOTIFICATIONS_URL || '';
const MOCK_PI_PAYMENTS = process.env.MOCK_PI_PAYMENTS === 'true';
const PI_WALLET_PRIVATE_SEED = process.env.PI_WALLET_PRIVATE_SEED || '';
const PI_API_KEY = process.env.PI_API_KEY || '';
const PUBLIC_APP_HOST = process.env.PUBLIC_APP_HOST || 'miner-dragon.pinet.com';
const piBackend = PI_API_KEY && PI_WALLET_PRIVATE_SEED ? new PiNetwork(PI_API_KEY, PI_WALLET_PRIVATE_SEED) : null;
const mime = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8', '.json': 'application/json; charset=utf-8' };

const server = http.createServer(async (req, res) => {
  const urlPath = new URL(req.url, `http://${req.headers.host}`).pathname;


  if (req.method === 'POST' && urlPath === '/api/rooms/cancel') {
    try { const { roomId, playerId, uid } = await readJson(req); const room = rooms.get(String(roomId || '').toUpperCase()); if (!room) throw new Error('Room not found'); room.requestingPlayerId = String(playerId || ''); room.requestingUid = String(uid || ''); if ((room.creatorId && room.creatorId !== room.requestingPlayerId) && (room.creatorUid && room.creatorUid !== room.requestingUid)) throw new Error('Only the room creator can cancel this room'); if (room.players.size > 1) throw new Error('Room cannot be cancelled after another player joins'); if (room.cancelled) return res.end(JSON.stringify({ ok:true, status:'already-cancelled' })); room.cancelled = true; const result = await refundRoomPayment(room); res.writeHead(200, { 'Content-Type':'application/json' }); return res.end(JSON.stringify({ ok:true, ...result })); } catch (error) { res.writeHead(400, { 'Content-Type':'application/json' }); return res.end(JSON.stringify({ ok:false, error:error.message })); }
  }

  if (req.method === 'POST' && urlPath === '/api/payments/approve') {
    try { const { paymentId } = await readJson(req); if (!paymentId) throw new Error('paymentId is required'); pendingPayments.set(paymentId, { amount: 1, memo: 'Miner Dragon room creation', createdAt: Date.now() }); const approval = await approvePayment(paymentId); const valid = Number(approval.amount) === 1 && approval.memo === 'Miner Dragon room creation'; if (!valid) throw new Error('Payment amount or memo does not match'); res.writeHead(200, { 'Content-Type': 'application/json' }); return res.end(JSON.stringify({ ok: true, paymentId })); } catch (error) { res.writeHead(400, { 'Content-Type': 'application/json' }); return res.end(JSON.stringify({ ok: false, error: error.message })); }
  }
  if (req.method === 'POST' && urlPath === '/api/payments/complete') {
    try { const { paymentId, txid } = await readJson(req); if (!paymentId || !txid || !pendingPayments.has(paymentId)) throw new Error('Unknown or incomplete payment'); const completion = await completePayment(paymentId, txid); const paid = completion.status?.developer_completed === true || completion.developer_completed === true; if (!paid) throw new Error('Pi did not confirm completion'); pendingPayments.delete(paymentId); res.writeHead(200, { 'Content-Type': 'application/json' }); return res.end(JSON.stringify({ ok: true, paymentId, txid })); } catch (error) { res.writeHead(400, { 'Content-Type': 'application/json' }); return res.end(JSON.stringify({ ok: false, error: error.message })); }
  }
  if (req.method === 'POST' && urlPath === '/api/payments/mock-complete') {
    if (!MOCK_PI_PAYMENTS) { res.writeHead(404); return res.end('Not found'); }
    const { paymentId, txid } = await readJson(req); pendingPayments.set(paymentId, { amount: 1, memo: 'Miner Dragon room creation', createdAt: Date.now() }); const completion = await completePayment(paymentId, txid || 'mock-txid'); pendingPayments.delete(paymentId); res.writeHead(200, { 'Content-Type': 'application/json' }); return res.end(JSON.stringify({ ok: true, paymentId, txid: completion.transaction.txid }));
  }

  const file = urlPath === '/' ? path.join(__dirname, 'index.html') : path.join(__dirname, urlPath);
  if (!file.startsWith(__dirname) || !fs.existsSync(file)) { res.writeHead(404); return res.end('Not found'); }
  res.writeHead(200, { 'Content-Type': mime[path.extname(file)] || 'application/octet-stream' });
  fs.createReadStream(file).pipe(res);
});

const pendingPayments = new Map();
const refunds = new Map();
const wss = new WebSocketServer({ server });


async function refundRoomPayment(room) {
  if (!room.paymentId || room.refundStatus === 'completed') return { status: 'already-refunded' };
  if (room.refundStatus === 'processing') return { status: 'processing' };
  room.refundStatus = 'processing';
  if (MOCK_PI_PAYMENTS) { room.refundStatus = 'completed'; room.refundPaymentId = 'mock-refund-' + room.paymentId; return { status: 'completed', paymentId: room.refundPaymentId }; }
  if (!piBackend || !room.creatorUid) throw new Error('Pi wallet credentials and creator UID are required');
  const key = room.id + ':' + room.paymentId; if (refunds.has(key)) return refunds.get(key);
  const paymentId = await piBackend.createPayment({ amount: 1, memo: 'Refund for Miner Dragon room creation', metadata: { roomId: room.id, originalPaymentId: room.paymentId, type: 'room_creation_refund' }, uid: room.creatorUid });
  refunds.set(key, { status: 'created', paymentId }); room.refundPaymentId = paymentId; room.refundStatus = 'created';
  const txid = await piBackend.submitPayment(paymentId); room.refundTxid = txid;
  const completed = await piBackend.completePayment(paymentId, txid); room.refundStatus = completed.status?.developer_completed ? 'completed' : 'pending'; return { status: room.refundStatus, paymentId, txid };
}

function readJson(req) { return new Promise((resolve, reject) => { let body=''; req.on('data', chunk => { body += chunk; if (body.length > 100000) req.destroy(); }); req.on('end', () => { try { resolve(body ? JSON.parse(body) : {}); } catch (error) { reject(error); } }); req.on('error', reject); }); }
async function piRequest(pathname, options = {}) { return fetch(PI_API_BASE + pathname, { ...options, headers: { ...(options.headers || {}), Authorization: 'Key ' + PI_API_KEY, 'Content-Type': 'application/json' } }); }
async function approvePayment(paymentId) {
  if (MOCK_PI_PAYMENTS) return { identifier: paymentId, amount: 1, memo: 'Miner Dragon room creation', developer_approved: true, status: { developer_approved: true } };
  const response = await piRequest('/payments/' + encodeURIComponent(paymentId) + '/approve', { method: 'POST' });
  const data = await response.json(); if (!response.ok) throw new Error(data.error || 'Pi approval failed'); return data;
}
async function completePayment(paymentId, txid) {
  if (MOCK_PI_PAYMENTS) return { identifier: paymentId, transaction: { txid }, developer_completed: true, status: { developer_completed: true } };
  const response = await piRequest('/payments/' + encodeURIComponent(paymentId) + '/complete', { method: 'POST', body: JSON.stringify({ txid }) });
  const data = await response.json(); if (!response.ok) throw new Error(data.error || 'Pi completion failed'); return data;
}

function broadcast(room, message) { for (const client of room.clients) if (client.readyState === 1) client.send(JSON.stringify(message)); }
function roomState(room) { return { type: 'room-state', roomId: room.id, players: [...room.players.values()].map(({ id, username, color }) => ({ id, username, color })) }; }
function makeRoom(id) { return { id, clients: new Set(), players: new Map(), turnIndex: 0 }; }
function roomLink(roomId) { return 'https://' + PUBLIC_APP_HOST + '/?room=' + encodeURIComponent(roomId); }
async function notifyOfflineTurn(room, nextPlayer) {
  if (!PI_NOTIFICATIONS_URL || !PI_API_KEY || !nextPlayer?.uid || nextPlayer.online) return;
  const payload = {
    recipient_uid: nextPlayer.uid,
    title: 'Your Miner Dragon turn',
    body: 'Your room is waiting for you. Tap to keep mining crystals.',
    action: { type: 'open_url', url: roomLink(room.id) },
    data: { roomId: room.id, actionUrl: roomLink(room.id) }
  };
  try {
    const response = await fetch(PI_NOTIFICATIONS_URL, { method: 'POST', headers: { 'Content-Type': 'application/json', Authorization: 'Key ' + PI_API_KEY }, body: JSON.stringify(payload) });
    if (!response.ok) console.warn('Pi notification failed', response.status, await response.text());
    else console.log('Pi notification sent to', nextPlayer.username, roomLink(room.id));
  } catch (error) { console.warn('Pi notification error', error.message); }
}

wss.on('connection', (socket) => {
  let room = null; let player = null;
  socket.on('message', raw => {
    let message; try { message = JSON.parse(raw); } catch { return; }
    if (message.type === 'join') {
      const roomId = String(message.roomId || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 8);
      if (!roomId) return socket.send(JSON.stringify({ type: 'error', message: 'Invalid room code.' }));
      room = rooms.get(roomId) || makeRoom(roomId); rooms.set(roomId, room);
      const existing = [...room.players.values()].find(p => p.uid && p.uid === message.uid);
      player = existing || { id: Math.random().toString(36).slice(2, 10), username: String(message.username || 'Pioneer').slice(0, 24), color: String(message.color || '#18a7ff'), uid: String(message.uid || '') };
      player.username = String(message.username || player.username).slice(0, 24); player.uid = String(message.uid || player.uid || ''); if (!room.creatorUid) { room.creatorUid = player.uid; room.creatorId = player.id; } player.online = true; player.socket = socket;
      room.clients.add(socket); room.players.set(player.id, player);
      if (message.paymentId && !room.paymentId) room.paymentId = String(message.paymentId); socket.send(JSON.stringify({ type: 'joined', playerId: player.id, roomId })); broadcast(room, roomState(room));
    } else if (message.type === 'action' && room && player) {
      broadcast(room, { type: 'action', playerId: player.id, action: message.action, payload: message.payload || {} });
      if (message.action === 'mine' && room.players.size > 1) {
        const players = [...room.players.values()];
        const currentIndex = players.findIndex(p => p.id === player.id);
        room.turnIndex = (currentIndex + 1) % players.length;
        const nextPlayer = players[room.turnIndex];
        broadcast(room, { type: 'turn', playerId: nextPlayer.id, roomId: room.id });
        notifyOfflineTurn(room, nextPlayer);
      }
    }
  });
  socket.on('close', () => { if (room && player) { room.clients.delete(socket); player.online = false; player.socket = null; broadcast(room, roomState(room)); } });
});

server.listen(PORT, () => console.log(`Miner Dragon multiplayer server listening on http://localhost:${PORT}`));

