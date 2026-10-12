'use strict';
// A client of the historian service (lib/service.js): the same functions as the engine in its worker (lib/client.js), over TCP.
// Node-RED's database node holds one of these; it never opens the folder itself.
//
//   const db = connectHistorian({ host, port, token, name, configure: { dir, opts }, bufferFile, maxBufferBytes });
//   db.ready                       resolves when the service has the engine open (again: `ready` stays the first one)
//   db.write(tag, ts, value)       false: not taken (the buffer is full, or there is no buffer and the service is not reachable)
//   await db.query(q) / queryBatch(qs) / admin(req) / tags() / checkpoint() / retention()
//   db.stats                       the service's numbers (every second) + this client's own (overload, inFlight, connected, buffered)
//   await db.close()               the points written go out first (or stay in the buffer); the service and its database stay
//
// It connects again by itself (0.5 s, then up to 5 s between tries). A call made while not connected waits for the connection
// (up to callTimeoutMs).
//
// Store and forward (with `bufferFile`, lib/buffer.js): two modes.
//   live    connected, nothing waiting: batches go straight to the service; the ones not yet acknowledged are kept in memory
//   buffer  not connected, or the buffer is not empty yet: points are appended to the file; once connected the file is sent
//           frame by frame (at most REPLAY_WINDOW points not acknowledged) and the new points queue BEHIND it, so every tag gets its
//           points in time order (the engine refuses a point older than the last one of its tag). Empty and acknowledged: live again.
// A connection that goes while batches are not acknowledged: they go into the buffer (live) or are read again (buffer). The service
// may get a point twice; the same time is a replace with the same value. Without `bufferFile`, points written while the service
// is not reachable are refused and counted.
const net = require('net');
const wire = require('./wire');
const { DiskBuffer } = require('./buffer');

const CAP = 16384;
const REPLAY_WINDOW = 200000;
const DOWN = 'historian down: the historian service is not reachable';

const emptyBatch = () => ({ ids: new Uint32Array(CAP), ts: new Float64Array(CAP), vals: new Float64Array(CAP), kinds: new Uint8Array(CAP), strs: [], n: 0 });

class RemoteHistorian {
    constructor(o) {
        this.o = Object.assign({ host: '127.0.0.1', port: 18930, batchMs: 50, maxInFlight: 2000000, callTimeoutMs: 60000 }, o || {});
        this.names = [];             // id -> name (sent again on every new connection)
        this.ids = new Map();
        this.defs = [];
        this.pending = new Map();
        this.queued = [];            // calls made while not connected
        this.sent = [];              // batches sent and not acknowledged, in order: { kind: "live", batch } | { kind: "file", end }, n
        this.seq = 0;
        this.inFlight = 0;
        this.overload = 0;
        this.stats = { points: 0, late: 0, badType: 0, connected: false, buffered: 0 };
        this.closed = false;
        this.connected = false;
        this.error = null;           // never set for good: a client is never dead, it connects again
        this.info = null;
        this.ready = new Promise((resolve) => { this._ready = resolve; });
        this.onError = null;
        this._lastSaid = '';
        this.buf = this.o.bufferFile ? new DiskBuffer(this.o.bufferFile, { maxBytes: this.o.maxBufferBytes }) : null;
        this.mode = this.buf ? 'buffer' : 'live';       // nothing is known to be connected yet
        this.b = emptyBatch();
        this._freshLocal();
        this.timer = setInterval(() => { this.flush(); this._drain(); }, this.o.batchMs);
        if (this.timer.unref) this.timer.unref();
        this._connect(0);
    }

    get buffered() { return this.buf ? this.buf.points + this.bb.n : 0; }

    _say(text) {
        // a state is said once, not on every try
        if (text === this._lastSaid) return;
        this._lastSaid = text;
        if (this.onError) this.onError(new Error(text));
    }

    _connect(delay) {
        if (this.closed) return;
        this.retry = setTimeout(() => {
            this.retry = null;
            const sock = net.connect({ host: this.o.host, port: this.o.port });
            this.sock = sock;
            sock.setNoDelay(true);
            const reader = new wire.FrameReader((kind, body) => { if (kind === wire.JSON_FRAME) this._onMessage(wire.parseJson(body)); });
            sock.on('connect', () => {
                sock.write(wire.encodeJson({ op: 'hello', token: this.o.token, name: this.o.name || '', configure: this.o.configure || null }));
            });
            sock.on('data', (c) => { try { reader.push(c); } catch (e) { sock.destroy(e); } });
            sock.on('error', (e) => { this.lastSocketError = e; });
            sock.on('close', () => {
                const was = this.connected;
                this.connected = false; this.stats.connected = false;
                if (this.sock === sock) this.sock = null;
                this._lost();
                const e = new Error('the historian service is not reachable' + (this.lastSocketError ? ' (' + (this.lastSocketError.code || this.lastSocketError.message) + ')' : ''));
                this.pending.forEach((p) => p.reject(e));
                this.pending.clear();
                if (this.closed) return;
                this._say(e.message + (this.buf ? ': points are kept in the buffer' : '') + (was ? '' : ', trying again'));
                this._connect(was ? 500 : Math.min(5000, Math.max(500, delay * 2)));
            });
        }, delay);
        if (this.retry.unref) this.retry.unref();
    }

    // the connection went: what was sent and not acknowledged is kept (buffer) or counted as refused (no buffer)
    _lost() {
        const sent = this.sent;
        this.sent = [];
        this.inFlight = 0;
        if (!this.buf) {
            const n = sent.reduce((a, s) => a + s.n, 0);
            if (n) { this.overload += n; this.lastOverload = { tag: null, reason: DOWN, at: Date.now() }; }
            return;
        }
        if (this.mode === 'buffer') { this.buf.rewind(); return; }
        // live: the buffer is empty; the unacknowledged batches, then the one being filled, go first into it
        sent.forEach((s) => { if (s.kind === 'live') this._toBuffer(s.batch); });
        this._toBuffer(this.b);
        this.b = emptyBatch();
        this.mode = 'buffer';
    }

    _onMessage(m) {
        if (m.op === 'hello') {
            if (!m.ok) { this._say('the historian service refused this client: ' + m.error); this.sock.destroy(); return; }
            this.connected = true; this.stats.connected = true;
            this.service = { pid: m.pid, home: m.home };
            // a new connection knows no tag yet: every name goes again with the next batch
            this.defs = this.names.map((name, id) => [id, name]);
            const q = this.queued; this.queued = [];
            q.forEach((c) => this._send(c));
            this._drain();
            return;
        }
        if (m.op === 'ready') { this.info = m.info; this.down = null; this._lastSaid = ''; this._ready(m.info); return; }
        if (m.op === 'down') { this.down = m.error; if (!m.planned) this._say('the historian is down: ' + m.error); return; }
        if (m.op === 'warn') { this._say(m.msg); return; }
        if (m.op === 'ack') {
            // the service has no engine: with a buffer, the connection is dropped and everything not acknowledged is kept and sent again
            if (m.down && this.buf) { if (this.sock) this.sock.destroy(); return; }
            const s = this.sent.shift();
            this.inFlight = Math.max(0, this.inFlight - m.n);
            if (s && s.kind === 'file') this.buf.ack(s.end, s.n);
            if (m.refused) { this.overload += m.refused; this.lastOverload = Object.assign({}, m.lastRefused || {}, { at: Date.now() }); }
            this._drain();
            return;
        }
        if (m.op === 'stats') {
            Object.assign(this.stats, m.stats, { overload: this.overload, inFlight: this.inFlight, connected: this.connected, buffered: this.buffered, bufferBytes: this.buf ? this.buf.bytes : 0 });
            if (this.lastOverload && (!this.stats.lastRefused || this.lastOverload.at > this.stats.lastRefused.at)) this.stats.lastRefused = this.lastOverload;
            return;
        }
        if (m.op === 'reply') {
            const p = this.pending.get(m.id);
            if (!p) return;
            this.pending.delete(m.id);
            if (m.error) p.reject(new Error(m.error)); else p.resolve(m.result);
        }
    }

    // ---- the buffer side --------------------------------------------------------------------------------------------------------
    _freshLocal() { this.bb = emptyBatch(); this.bb.local = new Map(); this.bb.defs = []; }

    _bufferPoint(tag, ts, k, value) {
        const bb = this.bb;
        let id = bb.local.get(tag);
        if (id === undefined) { id = bb.local.size; bb.local.set(tag, id); bb.defs.push([id, tag]); }
        const i = bb.n;
        bb.ids[i] = id; bb.ts[i] = ts; bb.kinds[i] = k;
        if (k === 0) bb.vals[i] = value; else if (k === 1) bb.vals[i] = value ? 1 : 0; else { bb.vals[i] = 0; bb.strs.push(value); }
        bb.n++;
        if (bb.n === CAP) this._flushLocal();
    }

    _flushLocal() {
        if (!this.bb.n) return;
        if (!this.buf.append(this.bb)) { this.overload += this.bb.n; this.lastOverload = { tag: null, reason: 'the buffer on disk is full (' + Math.round(this.buf.bytes / 1048576) + ' MB): the historian service has been unreachable too long', at: Date.now() }; }
        this._freshLocal();
    }

    // a batch of this connection's ids, written into the buffer with names of its own
    _toBuffer(b) {
        for (let i = 0, s = 0; i < b.n; i++) {
            const k = b.kinds[i];
            this._bufferPoint(this.names[b.ids[i]], b.ts[i], k, k === 0 ? b.vals[i] : k === 1 ? b.vals[i] !== 0 : b.strs[s++]);
        }
        this._flushLocal();
    }

    // the buffer to the service, in order, a window at a time; empty and acknowledged: live again
    _drain() {
        if (!this.buf || this.mode !== 'buffer' || !this.connected || !this.sock || this.draining) return;
        this.draining = true;
        try {
            this._flushLocal();
            while (this.inFlight < REPLAY_WINDOW) {
                const frames = this.buf.next(1024 * 1024);
                if (!frames.length) break;
                frames.forEach((f) => {
                    const b = f.batch, map = [];
                    b.defs.forEach((d) => {
                        let id = this.ids.get(d[1]);
                        if (id === undefined) { id = this.names.length; this.names.push(d[1]); this.ids.set(d[1], id); this.defs.push([id, d[1]]); }
                        map[d[0]] = id;
                    });
                    for (let i = 0; i < b.n; i++) b.ids[i] = map[b.ids[i]];
                    b.defs = this.defs; b.strs = b.strs || [];
                    this.sock.write(wire.encodeBatch(b));
                    this.defs = [];
                    this.sent.push({ kind: 'file', end: f.end, n: b.n });
                    this.inFlight += b.n;
                });
            }
            if (!this.buf.pendingRead && !this.sent.length && !this.bb.n && this.buf.clearIfDone()) {
                this.mode = 'live';
                this._lastSaid = '';
            }
        } finally { this.draining = false; }
    }

    // ---- writing --------------------------------------------------------------------------------------------------------------
    _refuse(tag, ts, value, reason) {
        this.overload++;
        this.lastOverload = { tag, ts, lastTs: null, reason, value, at: Date.now() };
        return false;
    }

    write(tag, ts, value) {
        if (this.closed) return false;
        const k = typeof value === 'number' ? 0 : typeof value === 'boolean' ? 1 : typeof value === 'string' ? 2 : -1;
        if (k < 0) return false;
        if (this.mode === 'buffer') {
            if (this.buf.bytes >= this.buf.maxBytes) return this._refuse(tag, ts, value, 'the buffer on disk is full (' + Math.round(this.buf.bytes / 1048576) + ' MB): the historian service has been unreachable too long');
            this._bufferPoint(tag, ts, k, value);
            return true;
        }
        if (!this.connected) return this._refuse(tag, ts, value, DOWN);
        if (this.inFlight + this.b.n >= this.o.maxInFlight) return this._refuse(tag, ts, value, 'overload: the historian is ' + this.inFlight.toLocaleString() + ' points behind (writes faster than it stores)');
        let id = this.ids.get(tag);
        if (id === undefined) { id = this.names.length; this.names.push(tag); this.ids.set(tag, id); this.defs.push([id, tag]); }
        const b = this.b, i = b.n;
        b.ids[i] = id; b.ts[i] = ts; b.kinds[i] = k;
        if (k === 0) b.vals[i] = value; else if (k === 1) b.vals[i] = value ? 1 : 0; else { b.vals[i] = 0; b.strs.push(value); }
        b.n++;
        if (b.n === CAP) this.flush();
        return true;
    }

    flush() {
        if (this.mode === 'buffer') { if (this.buf) this._flushLocal(); return; }
        const b = this.b;
        if (!b.n && !this.defs.length) return;
        if (!this.connected || !this.sock) {
            // the connection went between write() and here (no buffer: those points are not stored)
            if (b.n) { this.overload += b.n; this.lastOverload = { tag: null, reason: DOWN, at: Date.now() }; }
            this.b = emptyBatch();
            return;
        }
        b.defs = this.defs;
        this.sock.write(wire.encodeBatch(b));
        this.sent.push({ kind: 'live', batch: b, n: b.n });
        this.inFlight += b.n;
        this.defs = [];
        this.b = emptyBatch();
    }

    // ---- calls ------------------------------------------------------------------------------------------------------------------
    _send(c) {
        if (!this.connected || !this.sock) { this.queued.push(c); return; }
        this.pending.set(c.id, c);
        this.sock.write(wire.encodeJson({ op: 'call', id: c.id, method: c.method, args: c.args }));
    }

    _call(method, args) {
        if (this.closed) return Promise.reject(new Error('the historian client is closed'));
        // JSON turns a trailing undefined into null, and `now: null` is not "now"
        while (args.length && args[args.length - 1] === undefined) args = args.slice(0, -1);
        this.flush();     // a query sees every point written before it (frames are handled in order); points still in the buffer it does not
        return new Promise((resolve, reject) => {
            const c = { id: ++this.seq, method, args, resolve: null, reject: null };
            const t = setTimeout(() => {
                this.pending.delete(c.id);
                this.queued = this.queued.filter((x) => x !== c);
                reject(new Error('the historian service did not answer in ' + Math.round(this.o.callTimeoutMs / 1000) + ' s'));
            }, this.o.callTimeoutMs);
            if (t.unref) t.unref();
            c.resolve = (v) => { clearTimeout(t); resolve(v); };
            c.reject = (e) => { clearTimeout(t); reject(e); };
            this._send(c);
        });
    }

    query(q, now) { return this._call('query', [q, now]); }
    queryBatch(qs, now) { return this._call('queryBatch', [qs, now]); }
    tags() { return this._call('tags', []); }
    checkpoint() { return this._call('checkpoint', []); }
    retention(now) { return this._call('retention', [now]); }
    admin(req) { return this._call('admin', [req]); }
    /** The service's own: its settings (the password left out), a change of them ({ ok, changed } or { ok: false, errors }), its status. */
    getSettings() { return this._call('getSettings', []); }
    setSettings(s, o) { return this._call('setSettings', [s, o]); }
    status() { return this._call('status', []); }

    /** The last points go out and are acknowledged (up to waitMs); what is not stays in the buffer for the next start. The service stays. */
    async close(waitMs) {
        if (this.closed) return;
        this.flush();
        this._drain();
        const until = Date.now() + (waitMs === undefined ? 5000 : waitMs);
        const done = () => !this.connected || (!this.sent.length && (this.mode === 'live' || !this.buf || this.buf.empty));
        while (!done() && Date.now() < until) { await new Promise((r) => setTimeout(r, 20)); this._drain(); }
        this.closed = true;
        clearInterval(this.timer);
        if (this.retry) clearTimeout(this.retry);
        if (this.buf) {
            // not acknowledged in time: kept for the next start (live batches are written in; file frames were never marked done)
            if (this.mode === 'live') { this.sent.forEach((s) => this._toBuffer(s.batch)); this._toBuffer(this.b); }
            this._flushLocal();
            this.buf.close();
        }
        this.sent = [];
        const e = new Error('the historian client is closed');
        this.pending.forEach((p) => p.reject(e));
        this.pending.clear();
        this.queued.forEach((p) => p.reject(e));
        this.queued = [];
        if (this.sock) this.sock.end();
    }
}

function connectHistorian(o) { return new RemoteHistorian(o); }

module.exports = { connectHistorian, RemoteHistorian };
