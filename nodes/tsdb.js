'use strict';
// Node-RED nodes of the historian core:
//   tsdb-config   a CLIENT of the historian service: the service (lib/service.js, started by lib/host.js once per Node-RED process)
//                 holds the folder; a deploy, a switched flows file or two database nodes only connect and disconnect
//   tsdb-store    msg -> points:  topic + payload (+ timestamp), or an array of { tag, ts, value }, or { tag: value }
//   tsdb-query    msg.query (merged over the node's own query) -> msg.payload
// The core is pure: ts, tag, value (number, bool, string). A nested object is not split here (the asset layer does that).
// The engine runs in the service's worker thread; writes are batched to it over TCP (lib/remote.js), queries are answered by it.
const path = require('path');
const { connectHistorian } = require('../lib/remote');
const host = require('../lib/host');

module.exports = function (RED) {
    function toMs(x) {
        if (x === undefined || x === null || x === '') return Date.now();
        if (typeof x === 'number') return x;
        if (x instanceof Date) return x.getTime();
        const n = Number(x);
        return Number.isFinite(n) ? n : Date.parse(x);
    }
    const num = (v, d) => (v === '' || v === undefined || v === null || !Number.isFinite(Number(v)) ? d : Number(v));

    // ---- the database ------------------------------------------------------------------------------------
    function TsdbConfig(n) {
        RED.nodes.createNode(this, n);
        const node = this;
        node.name = n.name || 'historian';
        const base = (RED.settings && RED.settings.userDir) || process.cwd();
        node.dir = n.dir ? path.resolve(base, n.dir) : path.join(base, 'tsdb', node.name.replace(/[^\w.-]+/g, '_'));
        // rules: how long the disk data is kept per pattern; ram: the patterns of the short-term store in RAM (older flows keep a RAM
        // pattern in rules with store: "memory": the engine reads it as one)
        const list = (name, x) => {
            if (typeof x === 'string') { try { x = JSON.parse(x || '[]'); } catch (e) { node.error(name + ': not JSON (' + e.message + ')'); x = []; } }
            return Array.isArray(x) ? x.filter((r) => r && r.pattern) : [];
        };
        const opts = {
            rawDays: num(n.rawDays, 30), indexDays: num(n.indexDays, 365),
            walFlushMs: num(n.walFlushMs, 1000), checkpointMs: num(n.checkpointMs, 60000),
            rules: list('disk retention rules', n.rules),
            ram: list('RAM patterns', n.ram)
        };
        const svc = host.service(RED);
        node.service = svc;
        // store and forward: what is written while the service is not reachable waits in a file of this node (it survives a restart)
        const bufferMB = num(RED.settings && RED.settings.tsdbService && RED.settings.tsdbService.bufferMB, 512);
        node.engine = connectHistorian({ host: svc.host, port: svc.port, token: svc.token, name: node.name, configure: { dir: node.dir, opts },
            bufferFile: path.join(svc.home, 'buffer', String(n.id).replace(/[^\w.-]+/g, '_') + '.buf'), maxBufferBytes: bufferMB * 1048576 });
        node.engine.onError = (e) => node.warn('historian: ' + e.message);
        node.engine.ready.then((m) => {
            node.log('historian connected: ' + m.dir + ' (' + m.tags + ' tags' + (m.recovered ? ', ' + m.recovered + ' points recovered' : '') + ')');
            (m.warnings || []).forEach((w) => node.warn('storage rule ' + w));
        }, () => {});
        node.on('close', function (done) {
            // the points written go out; the service keeps the database open (a redeploy closes nothing)
            node.engine.close().then(() => done(), (e) => { node.error('close: ' + e.message); done(); });
        });
    }
    RED.nodes.registerType('tsdb-config', TsdbConfig);

    // ---- store -------------------------------------------------------------------------------------------
    function TsdbStore(n) {
        RED.nodes.createNode(this, n);
        const node = this, db = RED.nodes.getNode(n.db);
        const prefix = n.prefix || '', changesOnly = !!n.changesOnly;
        const last = new Map();
        let nested = 0, rejected = 0;
        const put = (tag, ts, value) => {
            if (value !== null && typeof value === 'object') { nested++; return; }
            if (typeof value !== 'number' && typeof value !== 'boolean' && typeof value !== 'string') return;
            const name = prefix + tag;
            // report by exception: a value is stored when it changes
            let prevOf;
            if (changesOnly) {
                const p = last.get(name);
                prevOf = p;
                if (p !== undefined && value === p) return;
                last.set(name, value);
            }
            // the point is remembered as the last stored one only when the historian took it (overload / down: it is tried again)
            if (!db.engine.write(name, toMs(ts), value)) { rejected++; if (changesOnly) { if (prevOf === undefined) last.delete(name); else last.set(name, prevOf); } }
        };
        // the database's counts (the worker reports them every second); late / wrong-type points are refused there
        const timer = setInterval(() => {
            const st = db && db.engine ? db.engine.stats : null;
            if (st && st.buffered) { node.status({ fill: 'yellow', shape: 'ring', text: st.buffered.toLocaleString() + ' points in the buffer' + (st.connected ? ', sending' : ' (the historian service is not reachable)') }); return; }
            if (!st || (!st.points && !nested)) return;
            const refused = (st.late || 0) + (st.badType || 0) + (st.overload || 0);
            if (st.down) { node.status({ fill: 'red', shape: 'ring', text: 'restarting after an I/O error: ' + String(st.down).slice(0, 60) }); return; }
            const lr = st.lastRefused;
            node.status({ fill: refused ? 'yellow' : 'green', shape: 'dot', text: st.points + ' stored' + (st.overwritten ? ', ' + st.overwritten + ' replaced' : '') + (refused ? ', ' + refused + ' refused - last: ' + lr.tag + ' ' + lr.reason : '') + (nested ? ', ' + nested + ' nested skipped' : '') + (st.restarts ? ', restarted ' + st.restarts + 'x after I/O errors' : '') + (st.corruptChunks ? ', ' + st.corruptChunks + ' DAMAGED chunk(s): run verify' : '') });
        }, 2000);
        node.on('input', function (msg, send, done) {
            if (!db || !db.engine) { done(new Error('no historian (check the database node)')); return; }
            try {
                const p = msg.payload, before = rejected, t0 = Date.now();
                if (Array.isArray(p)) p.forEach((r) => { if (r && typeof r === 'object') put(r.tag !== undefined ? r.tag : r.topic, r.ts !== undefined ? r.ts : r.timestamp !== undefined ? r.timestamp : msg.timestamp, r.value); });
                else if (p !== null && typeof p === 'object' && !msg.topic) Object.keys(p).forEach((k) => put(k, msg.timestamp, p[k]));
                else if (msg.topic) put(msg.topic, msg.timestamp, p);
                else { done(new Error('a point needs msg.topic (the tag), or msg.payload as [{ tag, ts, value }] or { tag: value }')); return; }
                // overload / historian down: said on the message, not swallowed (the points are not stored)
                const lo = db.engine.lastOverload;
                if (rejected > before && lo && lo.at >= t0) { done(new Error((rejected - before) + ' point(s) not stored - ' + lo.reason)); return; }
                done();
            } catch (e) { done(e); }
        });
        node.on('close', () => clearInterval(timer));
    }
    RED.nodes.registerType('tsdb-store', TsdbStore);

    // ---- query -------------------------------------------------------------------------------------------
    function TsdbQuery(n) {
        RED.nodes.createNode(this, n);
        const node = this, db = RED.nodes.getNode(n.db);
        const list = (s) => String(s || '').split(',').map((x) => x.trim()).filter(Boolean);
        const own = { tags: list(n.tags), from: n.from || '-1h', to: n.to || 'now', mode: n.mode || 'bucket',
            bucket: n.bucket || '1h', offset: n.offset || undefined, tz: n.tz || undefined, agg: list(n.agg).length ? list(n.agg) : ['avg'], fill: n.fill || 'none', format: n.format || 'series' };
        node.on('input', function (msg, send, done) {
            if (!db || !db.engine) { done(new Error('no historian (check the database node)')); return; }
            try {
                // msg.query as an array is a batch: every item is a query (over the node's own settings), the answer an array of { ok, result | error }
                if (Array.isArray(msg.query)) {
                    const qs = msg.query.map((x) => Object.assign({}, own, x && typeof x === 'object' ? x : {}));
                    const tb = Date.now();
                    db.engine.queryBatch(qs).then((r) => {
                        msg.payload = r;
                        const bad = r.filter((x) => !x.ok).length;
                        node.status({ fill: bad ? 'yellow' : 'green', shape: 'dot', text: r.length + ' queries' + (bad ? ', ' + bad + ' failed' : '') + ', ' + (Date.now() - tb) + ' ms' });
                        send(msg);
                        done();
                    }, (e) => { node.status({ fill: 'red', shape: 'ring', text: e.message }); done(e); });
                    return;
                }
                const q = Object.assign({}, own, msg.query && typeof msg.query === 'object' ? msg.query : {});
                if (!q.tags || (Array.isArray(q.tags) && !q.tags.length)) q.tags = msg.topic ? [msg.topic] : [];
                const t0 = Date.now();
                db.engine.query(q).then((r) => {
                    msg.payload = r;
                    msg.query = q;
                    node.status({ fill: 'green', shape: 'dot', text: Object.keys(r).length + ' tags, ' + (Date.now() - t0) + ' ms' });
                    send(msg);
                    done();
                }, (e) => { node.status({ fill: 'red', shape: 'ring', text: e.message }); done(e); });
            } catch (e) { node.status({ fill: 'red', shape: 'ring', text: e.message }); done(e); }
        });
    }
    RED.nodes.registerType('tsdb-query', TsdbQuery);

    // ---- admin: drop tags, delete a range, drop all, compact, verify, backup, restore, list, stats ------------------------------------
    function TsdbAdmin(n) {
        RED.nodes.createNode(this, n);
        const node = this, db = RED.nodes.getNode(n.db);
        node.on('input', function (msg, send, done) {
            if (!db || !db.engine) { done(new Error('no historian (check the database node)')); return; }
            const req = msg.payload && typeof msg.payload === 'object' && !Array.isArray(msg.payload) ? msg.payload : { op: n.op || 'stats' };
            if (!req.op) req.op = n.op || 'stats';
            db.engine.admin(req).then((r) => {
                msg.payload = r;
                const what = Array.isArray(r) ? r.length + ' tags' : r.dryRun ? 'dry run: ' + (r.tags ? r.tags.length : 0) + ' tags, ' + (r.points || 0) + ' points'
                    : r.op === 'deleteRange' || r.op === 'dropTag' ? (r.tags.length + ' tags, ' + r.points + ' points deleted')
                    : r.op === 'backup' ? 'backup ' + require('path').basename(r.file) + ' (' + Math.round(r.fileBytes / 1e5) / 10 + ' MB)'
                    : r.op === 'restore' ? 'restored ' + r.points + ' points from ' + require('path').basename(r.file) : r.op;
                node.status({ fill: r.dryRun ? 'blue' : 'green', shape: 'dot', text: what });
                send(msg);
                done();
            }, (e) => { node.status({ fill: 'red', shape: 'ring', text: e.message.slice(0, 60) }); done(e); });
        });
    }
    RED.nodes.registerType('tsdb-admin', TsdbAdmin);

    // ---- the Historian tab of the editor (nodes/tsdb.html): the service's status and its settings ----------------------------------
    //   GET  tsdb/status                 the service, the engine, Sparkplug, what was written / dropped
    //   GET  tsdb/settings               { settings (no password), file }
    //   POST tsdb/settings               { settings, dryRun } -> { ok, changed } | { ok: false, errors: [{ at, message }] }
    //   GET  tsdb/settings/download      the settings as a file (no password)
    let adminClient = null;
    const admin = () => {
        if (!adminClient) {
            const svc = host.service(RED);
            adminClient = connectHistorian({ host: svc.host, port: svc.port, token: svc.token, name: 'editor', callTimeoutMs: 15000 });
        }
        return adminClient;
    };
    const perm = (p) => (RED.auth && RED.auth.needsPermission ? RED.auth.needsPermission(p) : (req, res, next) => next());
    const answer = (res, p) => p.then((r) => res.json(r), (e) => res.status(503).json({ error: e.message }));
    // the folder when the tab creates the historian (no database node yet)
    const defaultDir = () => path.join((RED.settings && RED.settings.userDir) || process.cwd(), 'tsdb', 'historian');
    if (RED.httpAdmin) {
        RED.httpAdmin.get('/tsdb/status', perm('tsdb.read'), (req, res) => {
            const svc = host.service(RED);
            answer(res, admin().status().then((s) => Object.assign({ service: { host: svc.host, port: svc.port, owned: svc.owned } }, s)));
        });
        RED.httpAdmin.get('/tsdb/settings', perm('tsdb.read'), (req, res) => answer(res, admin().getSettings()));
        RED.httpAdmin.post('/tsdb/settings', perm('tsdb.write'), (req, res) => {
            const b = req.body || {};
            answer(res, admin().setSettings(b.settings, { dryRun: !!b.dryRun, dir: defaultDir() }));
        });
        RED.httpAdmin.get('/tsdb/settings/download', perm('tsdb.read'), (req, res) => {
            admin().getSettings().then((r) => {
                res.set('Content-Disposition', 'attachment; filename="historian-settings.json"');
                res.type('application/json').send(JSON.stringify(r.settings, null, 2));
            }, (e) => res.status(503).json({ error: e.message }));
        });
    }
};
