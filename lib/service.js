'use strict';
// The historian service: ONE process holds the database folder (the engine in its worker, lib/client.js + lib/worker.js) and serves
// its clients over TCP (lib/wire.js). Node-RED's nodes are only clients (lib/remote.js): a deploy, a flows file switched, two database
// nodes, nothing of that opens or closes the folder. Started by Node-RED (lib/host.js) as a child process: it ends when Node-RED ends.
//
//   node lib/service.js '{"home": dir, "host": "127.0.0.1", "port": 18930, "token": "..."}'
//
// home/historian.json keeps the settings: { dir, opts } (the folder of the data and the engine's options). The first client that
// connects with a folder fills it in when it is empty; later, other options from a client restart the engine with them.
//
// Modules: another engine of the same service (the event engine: @kufayeka/node-red-event-engine/lib/service-module.js). A client
// names it in its hello ({ module, modulePath }); the service loads it once (only a lib/service-module.js of an @kufayeka package) and
// routes that connection's calls and subscriptions to it. See loadModule below for what a module gives.
//
// Messages to the parent (IPC): { listening } | { fatal: "in-use" | text } | { log: "info" | "warn" | "error", msg }.
// Exit codes: 0 asked to stop, 3 the port is taken (another service is there: the parent connects to that one).
const net = require('net');
const fs = require('fs');
const path = require('path');
const { openHistorian } = require('./client');
const wire = require('./wire');

const args = JSON.parse(process.argv[2] || '{}');
const home = path.resolve(args.home || path.join(process.cwd(), 'historian-service'));
const settingsFile = path.join(home, 'historian.json');
const MAX_WAITING_FRAMES = 32;          // a connection whose frames wait for the engine (opening, restarting) is paused past this
const ENGINE_WAIT_MS = 30000;

const tell = (m) => { if (process.send && process.connected) { try { process.send(m); } catch (e) { /* the parent is gone */ } } };
const log = (level, msg) => { if (process.send) tell({ log: level, msg }); else console.log('[historian] ' + level + ': ' + msg); };

fs.mkdirSync(home, { recursive: true });
let settings = null;
try { settings = JSON.parse(fs.readFileSync(settingsFile, 'utf8')); } catch (e) { settings = null; }
const save = () => { const t = settingsFile + '.tmp'; fs.writeFileSync(t, JSON.stringify(settings, null, 2)); fs.renameSync(t, settingsFile); };

// key order does not make options different
const stable = (v) => (Array.isArray(v) ? '[' + v.map(stable).join(',') + ']' : v && typeof v === 'object' ? '{' + Object.keys(v).sort().filter((k) => v[k] !== undefined).map((k) => JSON.stringify(k) + ':' + stable(v[k])).join(',') + '}' : JSON.stringify(v));

// ---- the engine: open, reopen after it went down, restart with new options ---------------------------------------------------
let h = null, info = null, down = null, closing = false, reopenTimer = null, delay = 1000;
let waiters = [];
const conns = new Set();
const broadcast = (m) => { const f = wire.encodeJson(m); conns.forEach((c) => { if (c.ready && !c.mod) c.sock.write(f); }); };

function open() {
    if (!settings || !settings.dir || closing) return;
    const me = openHistorian(settings.dir, settings.opts || {});
    h = me; info = null;
    me.onError = (e) => {
        log('error', e.message);
        if (me.error && me === h) goneDown(e);          // the worker stopped: open it again, never stay down
    };
    me.ready.then((m) => {
        if (me !== h) return;
        info = { tags: m.tags, recovered: m.recovered, warnings: m.warnings || [], dir: settings.dir };
        down = null; delay = 1000;
        log('info', 'historian open: ' + settings.dir + ' (' + m.tags + ' tags' + (m.recovered ? ', ' + m.recovered + ' points recovered' : '') + ')');
        const w = waiters; waiters = []; w.forEach((f) => f.resolve(me));
        broadcast({ op: 'ready', info });
    }, (e) => { if (me === h) goneDown(e); });
}

function goneDown(e) {
    if (closing || reopenTimer) return;
    const old = h;
    h = null; info = null; down = e.message;
    broadcast({ op: 'down', error: down });
    settleWaits(old, false);                        // not known to be on disk: the clients send those again
    log('warn', 'the historian is down (' + e.message + '): opening it again in ' + delay / 1000 + ' s');
    reopenTimer = setTimeout(async () => {
        reopenTimer = null;
        if (old) await old.close().catch(() => {});
        open();
    }, delay);
    delay = Math.min(30000, delay * 2);
}

async function restartWith(opts) {
    settings.opts = opts;
    save();
    const old = h;
    h = null; info = null;
    broadcast({ op: 'down', error: 'restarting with new settings' });
    let closed = true;
    if (old) await old.close().catch((e) => { closed = false; log('warn', 'close: ' + e.message); });
    settleWaits(old, closed);                       // a clean close wrote everything (a checkpoint)
    open();
}

// An acknowledgement means "on disk": it waits for the engine's next WAL flush (lib/worker.js 'durable'), so a client may forget
// what it kept for the service only once a crash of the service can no longer lose it. The waits are per engine, in order; they do
// not hold the frames that follow (the next batches are written meanwhile).
function whenDurable(eng, seq, ok, fail) {
    if (eng.durableSeq >= seq) { ok(); return; }
    if (!eng._waits) {
        eng._waits = [];
        eng.onDurable = (at) => { const w = eng._waits; while (w.length && w[0].seq <= at) w.shift().ok(); };
    }
    eng._waits.push({ seq, ok, fail });
}
function settleWaits(eng, ok) {
    const w = (eng && eng._waits) || [];
    if (eng) eng._waits = [];
    w.forEach((x) => (ok ? x.ok() : x.fail()));
}

/** The open engine; waits while it opens or restarts (a write or a query never sees the gap). */
function engine() {
    if (h && info) return Promise.resolve(h);
    return new Promise((resolve, reject) => {
        const w = { resolve, reject };
        waiters.push(w);
        const t = setTimeout(() => {
            waiters = waiters.filter((x) => x !== w);
            reject(new Error(settings ? 'the historian is not open' + (down ? ': ' + down : ' yet') : 'the historian has no folder yet (no database node has connected)'));
        }, ENGINE_WAIT_MS);
        if (t.unref) t.unref();
    });
}

async function configure(c, conn) {
    if (!c || !c.dir) return;
    if (!settings) {
        settings = { dir: path.resolve(c.dir), opts: c.opts || {} };
        save();
        log('info', 'settings from the first database node: ' + settings.dir);
        open();
        return;
    }
    if (path.resolve(c.dir) !== path.resolve(settings.dir)) {
        conn.sock.write(wire.encodeJson({ op: 'warn', msg: 'the historian keeps its data in ' + settings.dir + '; the folder of this database node (' + path.resolve(c.dir) + ') is not used: one historian for the application' }));
    }
    if (c.opts && stable(c.opts) !== stable(settings.opts || {})) {
        log('info', 'new settings from a database node: the engine restarts with them');
        await restartWith(c.opts);
    } else if (!h && !reopenTimer) open();
}

// ---- modules ---------------------------------------------------------------------------------------------------------------
// A module (CommonJS) exports create({ home, log }) -> { configure(c, warn), call(method, args), subscribe(spec, fn) -> { stop },
// info, close() }; the service sets onState(state, detail) to tell its clients ('ready', 'down', 'up', 'warn').
const modules = new Map();
function loadModule(name, file) {
    if (modules.has(name)) return modules.get(name);
    const f = path.resolve(String(file || ''));
    if (!/[\\/]@kufayeka[\\/][^\\/]+[\\/]lib[\\/]service-module\.js$/.test(f) || !fs.existsSync(f)) throw new Error('not a module of this service: ' + f);
    const pkg = JSON.parse(fs.readFileSync(path.join(path.dirname(f), '..', 'package.json'), 'utf8'));
    if (!/^@kufayeka\//.test(pkg.name || '')) throw new Error('not a module of this service: ' + pkg.name);
    const mod = require(f).create({ home, log: (level, msg) => log(level, '[' + name + '] ' + msg) });
    mod.name = name;
    mod.onState = (state, detail) => { const fr = wire.encodeJson({ op: 'state', state, detail }); conns.forEach((c) => { if (c.mod === mod) c.sock.write(fr); }); };
    modules.set(name, mod);
    log('info', 'module ' + name + ' loaded (' + pkg.name + ' ' + (pkg.version || '') + ')');
    return mod;
}

// a connection of a module: its calls go out in the order they came (none waits for the one before), after its hello's configure
function serveModule(conn, m, send) {
    if (m.op === 'call') {
        conn.gate.then(() => conn.mod.call(m.method, m.args || [])).then((result) => send({ op: 'reply', id: m.id, result }), (e) => send({ op: 'reply', id: m.id, error: e.message }));
    } else if (m.op === 'sub') {
        conn.gate.then(() => conn.mod.subscribe(m.spec || {}, (fact) => send({ op: 'fact', sid: m.sid, fact })))
            .then((sub) => { conn.subs.set(m.sid, sub); send({ op: 'reply', id: m.id, result: true }); }, (e) => send({ op: 'reply', id: m.id, error: e.message }));
    } else if (m.op === 'unsub') {
        const sub = conn.subs.get(m.sid);
        conn.subs.delete(m.sid);
        Promise.resolve(sub && sub.stop()).then(() => send({ op: 'reply', id: m.id, result: true }), () => send({ op: 'reply', id: m.id, result: true }));
    }
}

// ---- a connection -----------------------------------------------------------------------------------------------------------
const METHODS = { query: 1, queryBatch: 1, admin: 1, tags: 1, checkpoint: 1, retention: 1 };

function serve(sock) {
    sock.setNoDelay(true);
    const conn = { sock, ready: false, names: [], waiting: 0, chain: Promise.resolve(), mod: null, subs: new Map(), gate: Promise.resolve() };
    conns.add(conn);
    const send = (m) => { if (!sock.destroyed) sock.write(wire.encodeJson(m)); };
    // frames are handled in order; while they wait for the engine the socket is paused past a limit (TCP pushes back on the client)
    const later = (fn) => {
        conn.waiting++;
        if (conn.waiting > MAX_WAITING_FRAMES) sock.pause();
        conn.chain = conn.chain.then(fn).catch((e) => log('error', 'connection: ' + e.message)).then(() => { conn.waiting--; if (conn.waiting <= MAX_WAITING_FRAMES) sock.resume(); });
    };
    const reader = new wire.FrameReader((kind, body) => {
        if (kind === wire.BATCH_FRAME) {
            if (!conn.ready) { sock.destroy(); return; }
            const b = wire.decodeBatch(body);
            b.defs.forEach((d) => { conn.names[d[0]] = d[1]; });
            later(async () => {
                let refused = 0, last = null;
                let eng;
                // no engine: "down" (not stored, not refused for good): a client with a buffer keeps the points and sends them again
                try { eng = await engine(); } catch (e) { send({ op: 'ack', n: b.n, refused: b.n, down: true, lastRefused: { reason: 'historian down: ' + e.message, at: Date.now() } }); return; }
                let s = 0;
                for (let i = 0; i < b.n; i++) {
                    const k = b.kinds[i];
                    const v = k === 0 ? b.vals[i] : k === 1 ? b.vals[i] !== 0 : b.strs[s++];
                    const name = conn.names[b.ids[i]];
                    if (name === undefined || !eng.write(name, b.ts[i], v)) { refused++; last = eng.lastOverload || { tag: name, reason: 'unknown tag number', at: Date.now() }; }
                }
                const ack = { op: 'ack', n: b.n, refused, lastRefused: refused ? last : null };
                whenDurable(eng, eng.flushSeq(), () => send(ack),
                    () => send({ op: 'ack', n: b.n, refused: b.n, down: true, lastRefused: { reason: 'historian down before the points were on disk', at: Date.now() } }));
            });
            return;
        }
        const m = wire.parseJson(body);
        if (m.op === 'hello') {
            if (args.token && m.token !== args.token) { send({ op: 'hello', ok: false, error: 'wrong token' }); sock.end(); return; }
            if (m.module && m.module !== 'historian') {
                try { conn.mod = loadModule(m.module, m.modulePath); } catch (e) { send({ op: 'hello', ok: false, error: e.message }); sock.end(); return; }
                conn.ready = true;
                conn.name = m.name || '';
                send({ op: 'hello', ok: true, protocol: wire.PROTOCOL, pid: process.pid, home });
                const warn = (msg) => send({ op: 'state', state: 'warn', detail: msg });
                conn.gate = Promise.resolve(conn.mod.configure(m.configure, warn)).catch((e) => warn('configure: ' + e.message));
                conn.gate.then(() => { if (conn.mod.info) send({ op: 'state', state: 'ready', detail: conn.mod.info }); });
                return;
            }
            conn.ready = true;
            conn.name = m.name || '';
            send({ op: 'hello', ok: true, protocol: wire.PROTOCOL, pid: process.pid, home });
            later(async () => {
                await configure(m.configure, conn);
                if (info) send({ op: 'ready', info });
            });
            return;
        }
        if (!conn.ready) { sock.destroy(); return; }
        if (conn.mod) { serveModule(conn, m, send); return; }
        if (m.op === 'call') {
            later(async () => {
                if (!METHODS[m.method]) { send({ op: 'reply', id: m.id, error: 'unknown method ' + m.method }); return; }
                try {
                    const eng = await engine();
                    const result = await eng[m.method].apply(eng, m.args || []);
                    send({ op: 'reply', id: m.id, result });
                } catch (e) { send({ op: 'reply', id: m.id, error: e.message }); }
            });
        }
    });
    sock.on('data', (chunk) => { try { reader.push(chunk); } catch (e) { log('warn', 'a client spoke something else: ' + e.message); sock.destroy(); } });
    sock.on('error', () => {});
    sock.on('close', () => { conns.delete(conn); conn.subs.forEach((sub) => { try { sub.stop(); } catch (e) { /* gone */ } }); conn.subs.clear(); });
}

const statsTimer = setInterval(() => {
    const st = Object.assign({}, h ? h.stats : {}, { down: down || null, clients: conns.size });
    broadcast({ op: 'stats', stats: st });
}, 1000);

// ---- start and stop ---------------------------------------------------------------------------------------------------------
const server = net.createServer(serve);
server.on('error', (e) => {
    if (e.code === 'EADDRINUSE') { tell({ fatal: 'in-use' }); process.exit(3); }
    tell({ fatal: e.message });
    process.exit(1);
});
server.listen(args.port || 18930, args.host || '127.0.0.1', () => {
    tell({ listening: server.address().port });
    log('info', 'historian service on ' + (args.host || '127.0.0.1') + ':' + server.address().port + ' (pid ' + process.pid + ', settings ' + settingsFile + ')');
    if (settings) open();
});

async function shutdown(why) {
    if (closing) return;
    closing = true;
    clearInterval(statsTimer);
    if (reopenTimer) clearTimeout(reopenTimer);
    log('info', 'stopping (' + why + ')');
    const force = setTimeout(() => process.exit(0), 20000);
    server.close();
    conns.forEach((c) => c.sock.destroy());
    if (h) await h.close().catch((e) => log('error', 'close: ' + e.message));
    for (const mod of modules.values()) await Promise.resolve(mod.close()).catch((e) => log('error', mod.name + ' close: ' + e.message));
    clearTimeout(force);
    process.exit(0);
}
// started by Node-RED: it ends with it (the IPC channel closes when the parent is gone, even when it was killed)
process.on('disconnect', () => shutdown('Node-RED ended'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
// Ctrl+C in Node-RED's console reaches this process too: Node-RED closes first, then the channel, then this (in that order)
if (process.send) process.on('SIGINT', () => {});
else process.on('SIGINT', () => shutdown('SIGINT'));
process.on('message', (m) => { if (m && m.op === 'stop') shutdown('asked'); });
