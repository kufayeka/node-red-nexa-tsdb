'use strict';
// A client of the historian service (lib/service.js): the same functions as the engine in its worker (lib/client.js), over TCP.
// Node-RED's database node holds one of these; it never opens the folder itself.
//
//   const db = connectHistorian({ host, port, token, name, configure: { dir, opts } });
//   db.ready                       resolves when the service has the engine open (again: `ready` stays the first one)
//   db.write(tag, ts, value)       false: not taken (not connected, or too many points not yet acknowledged)
//   await db.query(q) / queryBatch(qs) / admin(req) / tags() / checkpoint() / retention()
//   db.stats                       the service's numbers (every second) + this client's own (overload, inFlight, connected)
//   await db.close()               the points written go out first; the service and its database stay
//
// It connects again by itself (0.5 s, then up to 5 s between tries). A call made while not connected waits for the connection
// (up to callTimeoutMs). Points written while not connected are refused and counted (a buffer on disk is the next step).
const net = require('net');
const wire = require('./wire');

const CAP = 16384;

class RemoteHistorian {
    constructor(o) {
        this.o = Object.assign({ host: '127.0.0.1', port: 18930, batchMs: 50, maxInFlight: 2000000, callTimeoutMs: 60000 }, o || {});
        this.names = [];             // id -> name (sent again on every new connection)
        this.ids = new Map();
        this.defs = [];
        this.pending = new Map();
        this.queued = [];            // calls made while not connected
        this.seq = 0;
        this.inFlight = 0;
        this.overload = 0;
        this.stats = { points: 0, late: 0, badType: 0, connected: false };
        this.closed = false;
        this.connected = false;
        this.error = null;           // never set for good: a client is never dead, it connects again
        this.info = null;
        this.ready = new Promise((resolve) => { this._ready = resolve; });
        this.onError = null;
        this._lastSaid = '';
        this._fresh();
        this.timer = setInterval(() => this.flush(), this.o.batchMs);
        if (this.timer.unref) this.timer.unref();
        this._connect(0);
    }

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
                // what was sent and not acknowledged is lost with the connection: counted as refused, never waited for
                if (this.inFlight) { this.overload += this.inFlight; this.inFlight = 0; }
                const e = new Error('the historian service is not reachable' + (this.lastSocketError ? ' (' + (this.lastSocketError.code || this.lastSocketError.message) + ')' : ''));
                this.pending.forEach((p) => p.reject(e));
                this.pending.clear();
                if (this.closed) return;
                this._say(e.message + (was ? '' : ': trying again'));
                this._connect(was ? 500 : Math.min(5000, Math.max(500, delay * 2)));
            });
        }, delay);
        if (this.retry.unref) this.retry.unref();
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
            return;
        }
        if (m.op === 'ready') { this.info = m.info; this.down = null; this._lastSaid = ''; this._ready(m.info); return; }
        if (m.op === 'down') { this.down = m.error; this._say('historian: ' + m.error); return; }
        if (m.op === 'warn') { this._say(m.msg); return; }
        if (m.op === 'ack') {
            this.inFlight = Math.max(0, this.inFlight - m.n);
            if (m.refused) { this.overload += m.refused; this.lastOverload = Object.assign({}, m.lastRefused || {}, { at: Date.now() }); }
            return;
        }
        if (m.op === 'stats') {
            Object.assign(this.stats, m.stats, { overload: this.overload, inFlight: this.inFlight, connected: this.connected });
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

    _fresh() { this.b = { ids: new Uint32Array(CAP), ts: new Float64Array(CAP), vals: new Float64Array(CAP), kinds: new Uint8Array(CAP), strs: [], n: 0 }; }

    _refuse(tag, ts, value, reason) {
        this.overload++;
        this.lastOverload = { tag, ts, lastTs: null, reason, value, at: Date.now() };
        return false;
    }

    write(tag, ts, value) {
        if (this.closed) return false;
        const k = typeof value === 'number' ? 0 : typeof value === 'boolean' ? 1 : typeof value === 'string' ? 2 : -1;
        if (k < 0) return false;
        if (!this.connected) return this._refuse(tag, ts, value, 'historian down: the historian service is not reachable');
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
        const b = this.b;
        if (!b.n && !this.defs.length) return;
        if (!this.connected || !this.sock) {
            // the connection went between write() and here: these points are not stored
            if (b.n) { this.overload += b.n; this.lastOverload = { tag: null, reason: 'historian down: the historian service is not reachable', at: Date.now() }; }
            this._fresh();
            return;
        }
        b.defs = this.defs;
        this.sock.write(wire.encodeBatch(b));
        this.inFlight += b.n;
        this.defs = [];
        this._fresh();
    }

    _send(c) {
        if (!this.connected || !this.sock) { this.queued.push(c); return; }
        this.pending.set(c.id, c);
        this.sock.write(wire.encodeJson({ op: 'call', id: c.id, method: c.method, args: c.args }));
    }

    _call(method, args) {
        if (this.closed) return Promise.reject(new Error('the historian client is closed'));
        // JSON turns a trailing undefined into null, and `now: null` is not "now"
        while (args.length && args[args.length - 1] === undefined) args = args.slice(0, -1);
        this.flush();     // a query sees every point written before it (frames are handled in order)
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

    /** The last points go out and are acknowledged (up to waitMs); the connection ends. The service and the database stay. */
    async close(waitMs) {
        if (this.closed) return;
        this.flush();
        const until = Date.now() + (waitMs === undefined ? 5000 : waitMs);
        while (this.connected && this.inFlight > 0 && Date.now() < until) await new Promise((r) => setTimeout(r, 20));
        this.closed = true;
        clearInterval(this.timer);
        if (this.retry) clearTimeout(this.retry);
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
