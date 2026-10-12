'use strict';
// The historian service: ONE process holds the database folder (the engine in its worker, lib/client.js + lib/worker.js) and serves
// its clients over TCP (lib/wire.js). Node-RED's nodes are only clients (lib/remote.js): a deploy, a flows file switched, two database
// nodes, nothing of that opens or closes the folder. Started by Node-RED (lib/host.js) as a child process: it ends when Node-RED ends.
//
//   node lib/service.js '{"home": dir, "host": "127.0.0.1", "port": 18930, "token": "..."}'
//
// home/historian.json keeps the settings (lib/settings.js): the folder, durability, retention, the Sparkplug broker and the RULES of
// what is stored (lib/policy.js). The first database node that connects gives the folder (and its old options, once). From then on
// the settings are the service's: read and changed by the calls getSettings / setSettings (the Historian tab), never by a node.
//
// What it stores itself: it listens to Sparkplug B (lib/listener.js) and writes every value the rules let through (changes only,
// deadband, min / max interval). While the engine opens or restarts those values wait in memory (up to a million).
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
const S = require('./settings');
const { compileRules, Gate } = require('./policy');
const { Listener } = require('./listener');

const args = JSON.parse(process.argv[2] || '{}');
const home = path.resolve(args.home || path.join(process.cwd(), 'historian-service'));
const settingsFile = path.join(home, 'historian.json');
const MAX_WAITING_FRAMES = 32;          // a connection whose frames wait for the engine (opening, restarting) is paused past this
const ENGINE_WAIT_MS = 30000;

const tell = (m) => { if (process.send && process.connected) { try { process.send(m); } catch (e) { /* the parent is gone */ } } };
const log = (level, msg) => { if (process.send) tell({ log: level, msg }); else console.log('[historian] ' + level + ': ' + msg); };

fs.mkdirSync(home, { recursive: true });
const save = () => { const t = settingsFile + '.tmp'; fs.writeFileSync(t, JSON.stringify(settings, null, 2)); fs.renameSync(t, settingsFile); };
let settings = null;
try {
    const raw = JSON.parse(fs.readFileSync(settingsFile, 'utf8'));
    const n = S.normalize(raw && raw.version === 2 ? raw : S.fromOld(raw));      // version 1: a database node's options
    if (n.errors.length) log('warn', 'historian.json: ' + n.errors.map((e) => (e.at ? e.at + ': ' : '') + e.message).join('; ') + ' (a wrong rule is left out; a wrong value has its default)');
    settings = n.settings;
    if (!raw || raw.version !== 2) save();
} catch (e) { settings = null; }
// no settings yet: the historian starts in the default folder (Sparkplug off, no rules: the Historian tab sets them)
if (!settings && args.defaultDir) {
    settings = S.normalize({ version: 2, dir: path.resolve(args.defaultDir) }).settings;
    save();
    log('info', 'a new historian in ' + settings.dir + ' (set it up in the Historian tab)');
}


// ---- the engine: open, reopen after it went down, restart with new options ---------------------------------------------------
let h = null, info = null, down = null, closing = false, reopenTimer = null, delay = 1000;
let waiters = [];
const conns = new Set();
const broadcast = (m) => { const f = wire.encodeJson(m); conns.forEach((c) => { if (c.ready && !c.mod) c.sock.write(f); }); };

function open() {
    if (!settings || !settings.dir || closing) return;
    const me = openHistorian(settings.dir, S.engineOpts(settings));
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
        flushQueued();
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

async function restartEngine() {
    const old = h;
    h = null; info = null;
    broadcast({ op: 'down', error: 'restarting with new settings', planned: true });   // asked for: not a warning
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

// a database node connects: the first one gives the folder (and its old options, once); after that the settings are the service's own
async function configure(c, conn) {
    if (!c || !c.dir) return;
    if (!settings) {
        settings = S.normalize(S.fromOld({ dir: path.resolve(c.dir), opts: c.opts || {} })).settings;
        save();
        log('info', 'settings from the first database node: ' + settings.dir + ' (from now on they are changed in the Historian tab)');
        gate.setRules(compileRules(settings.rules));
        open();
        startSparkplug();
        return;
    }
    if (path.resolve(c.dir) !== path.resolve(settings.dir)) {
        conn.sock.write(wire.encodeJson({ op: 'warn', msg: 'the historian keeps its data in ' + settings.dir + '; the folder of this database node (' + path.resolve(c.dir) + ') is not used: one historian for the application' }));
    }
    if (!h && !reopenTimer) open();
}

// ---- what the service stores itself: Sparkplug, through the rules ------------------------------------------------------------
const gate = new Gate(compileRules(settings ? settings.rules : []));
const ingest = { queued: [], written: 0, dropped: 0 };
const MAX_QUEUED = 1000000;
let listener = null;

function store(name, ts, v) {
    if (h && info) { if (h.write(name, ts, v)) ingest.written++; else ingest.dropped++; return; }
    if (ingest.queued.length < MAX_QUEUED) ingest.queued.push([name, ts, v]); else ingest.dropped++;
}
function flushQueued() { const q = ingest.queued; ingest.queued = []; q.forEach((p) => store(p[0], p[1], p[2])); }

function startSparkplug() {
    if (listener) { const old = listener; listener = null; old.stop(); }
    if (!settings || !settings.sparkplug.enabled || closing) return;
    listener = new Listener(settings.sparkplug, {
        onValue: (name, ts, v) => { if (gate.offer(name, ts, v)) store(name, ts, v); },
        onOffline: (prefix) => gate.offline(prefix),
        log
    });
    listener.start();
}
const dueTimer = setInterval(() => { gate.due(Date.now()).forEach((p) => store(p[0], p[1], p[2])); }, 1000);

// ---- the settings, from the Historian tab ------------------------------------------------------------------------------------
// o.dryRun: only checked (what would change); o.dir: the folder when there are no settings yet (the tab creates the historian)
async function applySettings(raw, o) {
    o = o || {};
    let next;
    try { next = JSON.parse(JSON.stringify(raw === undefined ? {} : raw)); } catch (e) { return { ok: false, errors: [{ at: '', message: 'not JSON' }] }; }
    if (!settings) {
        const dir = next.dir || o.dir;
        if (!dir) return { ok: false, errors: [{ at: 'dir', message: 'the historian has no folder yet: give one (or add a database node)' }] };
        const first = S.normalize(Object.assign(next, { dir: path.resolve(dir) }));
        if (first.errors.length || o.dryRun) return { ok: !first.errors.length, errors: first.errors, changed: ['engine', 'sparkplug', 'rules'], dryRun: !!o.dryRun };
        settings = first.settings;
        save();
        log('info', 'settings created: ' + settings.dir);
        gate.setRules(compileRules(settings.rules));
        open();
        startSparkplug();
        return { ok: true, changed: ['engine', 'sparkplug', 'rules'] };
    }
    const n = S.normalize(S.withSecrets(next, settings));
    if (n.settings && n.settings.dir && path.resolve(n.settings.dir) !== path.resolve(settings.dir)) n.errors.push({ at: 'dir', message: 'the folder of the data is not changed here (it stays ' + settings.dir + ')' });
    if (n.errors.length) return { ok: false, errors: n.errors };
    n.settings.dir = settings.dir;
    const d = S.changes(settings, n.settings);
    if (o.dryRun) return { ok: true, changed: Object.keys(d).filter((k) => d[k]), dryRun: true };
    settings = n.settings;
    save();
    const changed = Object.keys(d).filter((k) => d[k]);
    log('info', 'settings changed' + (changed.length ? ' (' + changed.join(', ') + ')' : ': nothing different'));
    if (d.rules) gate.setRules(compileRules(settings.rules));
    if (d.sparkplug) startSparkplug();
    if (d.engine) await restartEngine();
    return { ok: true, changed };
}

function status() {
    return {
        pid: process.pid, settingsFile, clients: conns.size,
        engine: h && info ? Object.assign({ open: true, dir: settings.dir }, h.stats) : { open: false, down },
        sparkplug: listener ? Object.assign({ enabled: true }, listener.status()) : { enabled: false },
        ingest: { written: ingest.written, dropped: ingest.dropped, queued: ingest.queued.length, tags: gate.tags.size }
    };
}
const SERVICE_CALLS = {
    getSettings: () => ({ settings: settings ? S.publicView(settings) : null, file: settingsFile }),
    setSettings: (next, o) => applySettings(next, o),
    status: () => status()
};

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
                if (SERVICE_CALLS[m.method]) {
                    try { send({ op: 'reply', id: m.id, result: await SERVICE_CALLS[m.method].apply(null, m.args || []) }); } catch (e) { send({ op: 'reply', id: m.id, error: e.message }); }
                    return;
                }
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
    if (settings) { open(); startSparkplug(); }
});

async function shutdown(why) {
    if (closing) return;
    closing = true;
    clearInterval(statsTimer);
    clearInterval(dueTimer);
    if (listener) await listener.stop().catch(() => {});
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
