'use strict';
// Node-RED nodes of the historian. The historian is a service (lib/service.js) Node-RED starts once and that ends with Node-RED: it holds
// the data, listens to Sparkplug B and stores what its rules let through (set in the Historian tab). The nodes only ask it, through one
// client of this process (lib/host.js client()):
//   tsdb-query    msg.query (merged over the node's own query) -> msg.payload
//   tsdb-admin    msg.payload = { op, ... }: list tags, stats, delete, compact, verify, backup, restore
const host = require('../lib/host');

module.exports = function (RED) {
    const historian = () => host.client(RED);
    // the service starts with Node-RED (the Historian tab and the nodes find it running)
    historian();

    // ---- query -------------------------------------------------------------------------------------------
    function TsdbQuery(n) {
        RED.nodes.createNode(this, n);
        const node = this;
        const list = (s) => String(s || '').split(',').map((x) => x.trim()).filter(Boolean);
        const own = { tags: list(n.tags), from: n.from || '-1h', to: n.to || 'now', mode: n.mode || 'bucket',
            bucket: n.bucket || '1h', offset: n.offset || undefined, tz: n.tz || undefined, agg: list(n.agg).length ? list(n.agg) : ['avg'], fill: n.fill || 'none', format: n.format || 'series' };
        node.on('input', function (msg, send, done) {
            try {
                // msg.query as an array is a batch: every item is a query (over the node's own settings), the answer an array of { ok, result | error }
                if (Array.isArray(msg.query)) {
                    const qs = msg.query.map((x) => Object.assign({}, own, x && typeof x === 'object' ? x : {}));
                    const tb = Date.now();
                    historian().queryBatch(qs).then((r) => {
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
                historian().query(q).then((r) => {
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
        const node = this;
        node.on('input', function (msg, send, done) {
            const req = msg.payload && typeof msg.payload === 'object' && !Array.isArray(msg.payload) ? msg.payload : { op: n.op || 'stats' };
            if (!req.op) req.op = n.op || 'stats';
            historian().admin(req).then((r) => {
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
    const perm = (p) => (RED.auth && RED.auth.needsPermission ? RED.auth.needsPermission(p) : (req, res, next) => next());
    const answer = (res, p) => p.then((r) => res.json(r), (e) => res.status(503).json({ error: e.message }));
    if (RED.httpAdmin) {
        RED.httpAdmin.get('/tsdb/status', perm('tsdb.read'), (req, res) => {
            const svc = host.service(RED);
            answer(res, historian().status().then((s) => Object.assign({ service: { host: svc.host, port: svc.port, owned: svc.owned } }, s)));
        });
        RED.httpAdmin.get('/tsdb/settings', perm('tsdb.read'), (req, res) => answer(res, historian().getSettings()));
        RED.httpAdmin.post('/tsdb/settings', perm('tsdb.write'), (req, res) => {
            const b = req.body || {};
            answer(res, historian().setSettings(b.settings, { dryRun: !!b.dryRun, dir: host.service(RED).defaultDir }));
        });
        RED.httpAdmin.get('/tsdb/settings/download', perm('tsdb.read'), (req, res) => {
            historian().getSettings().then((r) => {
                res.set('Content-Disposition', 'attachment; filename="historian-settings.json"');
                res.type('application/json').send(JSON.stringify(r.settings, null, 2));
            }, (e) => res.status(503).json({ error: e.message }));
        });
    }
};
