#!/usr/bin/env node
//=============================================================================
// Battle Arena — serveur relais (salles à code, WebSocket, aucune dépendance)
//
//   node ba-relay.js            (port 47778, ou la variable d'environnement PORT)
//
// Rôle : mettre en relation deux joueurs avec un code de salle et transmettre
// leurs messages (touches, empreintes…) de l'un à l'autre. Le serveur ne
// simule PAS le combat : il ne fait que relayer, donc il est très léger
// (un petit hébergement gratuit suffit).
//
// Protocole (JSON, un message par trame WebSocket) :
//   client → serveur : {t:'create', v, fmt}  → {t:'created', code}
//                      {t:'join', code, v}   → {t:'matched', you:1}  (au joueur 2)
//                                              {t:'matched', you:0}  (au créateur)
//                      {t:'ping', ts}        → {t:'pong', ts}
//   tout autre message est transmis tel quel à l'adversaire de la salle.
//   serveur → client : {t:'peer-left'} quand l'adversaire part, {t:'err', why}
//=============================================================================
'use strict';
const http = require('http');
const crypto = require('crypto');

const PORT = parseInt(process.env.PORT, 10) || 47778;
const MAX_ROOMS = parseInt(process.env.MAX_ROOMS, 10) || 500;
const MAX_MSG = 4096;                 // octets par message
const MAX_RATE = 200;                 // messages / seconde / joueur (le jeu en envoie ~65)
const ROOM_IDLE_MS = 10 * 60 * 1000;  // salle en attente supprimée après 10 min
const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; // sans 0/O/1/I
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

const rooms = new Map();   // code -> { code, v, fmt, players:[client|null, client|null], created }
let clientSeq = 0;

function makeCode() {
    for (let tries = 0; tries < 50; tries++) {
        let c = '';
        const bytes = crypto.randomBytes(5);
        for (let i = 0; i < 5; i++) c += CODE_CHARS[bytes[i] % CODE_CHARS.length];
        if (!rooms.has(c)) return c;
    }
    return null;
}

//---------------------------------------------------------------------------
// Trames WebSocket (RFC 6455) : texte uniquement
//---------------------------------------------------------------------------
function encodeFrame(str, opcode) {
    const payload = Buffer.from(str || '', 'utf8');
    const len = payload.length;
    let head;
    if (len < 126) { head = Buffer.alloc(2); head[1] = len; }
    else if (len < 65536) { head = Buffer.alloc(4); head[1] = 126; head.writeUInt16BE(len, 2); }
    else { head = Buffer.alloc(10); head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
    head[0] = 0x80 | (opcode || 0x1);
    return Buffer.concat([head, payload]);
}

class Client {
    constructor(socket) {
        this.id = ++clientSeq;
        this.socket = socket;
        this.buf = Buffer.alloc(0);
        this.room = null;
        this.slot = -1;
        this.alive = true;
        this.rateT = Date.now(); this.rateN = 0;
        this.frags = [];
        socket.setNoDelay(true);
        socket.setKeepAlive(true, 20000);
        socket.on('data', d => this.onData(d));
        socket.on('close', () => this.onClose());
        socket.on('error', () => this.onClose());
    }
    send(obj) {
        if (!this.alive) return;
        try { this.socket.write(encodeFrame(JSON.stringify(obj), 0x1)); } catch (e) {}
    }
    sendRaw(str) {
        if (!this.alive) return;
        try { this.socket.write(encodeFrame(str, 0x1)); } catch (e) {}
    }
    close(why) {
        if (!this.alive) return;
        try { this.socket.write(encodeFrame('', 0x8)); } catch (e) {}
        try { this.socket.end(); } catch (e) {}
        try { this.socket.destroy(); } catch (e) {}
        this.onClose(why);
    }
    onData(chunk) {
        this.buf = Buffer.concat([this.buf, chunk]);
        if (this.buf.length > 65536 * 4) { this.close(); return; }
        for (;;) {
            if (this.buf.length < 2) return;
            const b0 = this.buf[0], b1 = this.buf[1];
            const fin = !!(b0 & 0x80), op = b0 & 0x0f, masked = !!(b1 & 0x80);
            let len = b1 & 0x7f, off = 2;
            if (len === 126) { if (this.buf.length < 4) return; len = this.buf.readUInt16BE(2); off = 4; }
            else if (len === 127) { if (this.buf.length < 10) return; len = Number(this.buf.readBigUInt64BE(2)); off = 10; }
            if (!masked) { this.close(); return; }           // un client doit toujours masquer
            if (len > MAX_MSG * 4) { this.close(); return; }
            if (this.buf.length < off + 4 + len) return;
            const mask = this.buf.slice(off, off + 4);
            const data = Buffer.alloc(len);
            for (let i = 0; i < len; i++) data[i] = this.buf[off + 4 + i] ^ mask[i & 3];
            this.buf = this.buf.slice(off + 4 + len);
            if (op === 0x8) { this.close(); return; }
            if (op === 0x9) { try { this.socket.write(encodeFrame(data.toString('utf8'), 0xA)); } catch (e) {} continue; }
            if (op === 0xA) continue;
            if (op === 0x1 || op === 0x0) {
                this.frags.push(data);
                if (fin) {
                    const full = Buffer.concat(this.frags).toString('utf8');
                    this.frags = [];
                    if (full.length > MAX_MSG) { this.close(); return; }
                    this.onMessage(full);
                }
            }
        }
    }
    onMessage(str) {
        const now = Date.now();
        if (now - this.rateT > 1000) { this.rateT = now; this.rateN = 0; }
        if (++this.rateN > MAX_RATE) { this.send({ t: 'err', why: 'rate' }); this.close(); return; }
        // chemin rapide : messages de jeu → transmis tels quels à l'adversaire
        const r = this.room;
        if (r && r.players[0] && r.players[1]) {
            const head = str.substr(0, 16);
            if (head.indexOf('"t":"ping"') < 0 && head.indexOf('"t":"leave"') < 0 && head.indexOf('"t":"create"') < 0 && head.indexOf('"t":"join"') < 0) {
                const peer = r.players[1 - this.slot];
                if (peer) peer.sendRaw(str);
                return;
            }
        }
        let m;
        try { m = JSON.parse(str); } catch (e) { return; }
        if (!m || typeof m.t !== 'string') return;
        switch (m.t) {
            case 'ping': this.send({ t: 'pong', ts: m.ts }); break;
            case 'create': this.create(m); break;
            case 'join': this.join(m); break;
            case 'leave': this.leave(); break;
            default: {
                const peer = r && r.players[1 - this.slot];
                if (peer) peer.sendRaw(str);
            }
        }
    }
    create(m) {
        if (this.room) { this.send({ t: 'err', why: 'already' }); return; }
        if (rooms.size >= MAX_ROOMS) { this.send({ t: 'err', why: 'full' }); return; }
        const code = makeCode();
        if (!code) { this.send({ t: 'err', why: 'full' }); return; }
        const room = { code, v: String(m.v || ''), fmt: m.fmt | 0, players: [this, null], created: Date.now() };
        rooms.set(code, room);
        this.room = room; this.slot = 0;
        this.send({ t: 'created', code });
    }
    join(m) {
        if (this.room) { this.send({ t: 'err', why: 'already' }); return; }
        const code = String(m.code || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
        const room = rooms.get(code);
        if (!room) { this.send({ t: 'err', why: 'nofound' }); return; }
        if (room.players[1] || !room.players[0]) { this.send({ t: 'err', why: 'busy' }); return; }
        if (room.v !== String(m.v || '')) { this.send({ t: 'err', why: 'version', host: room.v }); return; }
        room.players[1] = this;
        this.room = room; this.slot = 1;
        room.players[0].send({ t: 'matched', you: 0, fmt: room.fmt });
        this.send({ t: 'matched', you: 1, fmt: room.fmt });
    }
    leave() { this.onClose(); }
    onClose() {
        if (!this.alive) return;
        this.alive = false;
        const r = this.room;
        if (r) {
            const peer = r.players[1 - this.slot];
            r.players[this.slot] = null;
            if (peer) { peer.send({ t: 'peer-left' }); peer.room = null; peer.slot = -1; }
            rooms.delete(r.code);
            this.room = null;
        }
        try { this.socket.destroy(); } catch (e) {}
    }
}

//---------------------------------------------------------------------------
// Serveur HTTP + mise à niveau WebSocket
//---------------------------------------------------------------------------
const server = http.createServer((req, res) => {
    if (req.url === '/health' || req.url === '/') {
        res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end('Battle Arena relais OK — salles : ' + rooms.size + '\n');
    } else { res.writeHead(404); res.end(); }
});
server.on('upgrade', (req, socket) => {
    const key = req.headers['sec-websocket-key'];
    if (!key || String(req.headers.upgrade).toLowerCase() !== 'websocket') { socket.destroy(); return; }
    const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
    socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
    new Client(socket);
});
server.on('clientError', (e, socket) => { try { socket.destroy(); } catch (x) {} });

// Nettoyage des salles restées en attente
setInterval(() => {
    const now = Date.now();
    rooms.forEach(r => {
        if (!r.players[1] && now - r.created > ROOM_IDLE_MS && r.players[0]) { r.players[0].send({ t: 'err', why: 'timeout' }); r.players[0].close(); }
    });
}, 30000).unref();

if (require.main === module) {
    server.listen(PORT, '0.0.0.0', () => console.log('Battle Arena relais — port ' + PORT));
}
module.exports = { server, rooms };
