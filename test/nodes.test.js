'use strict';
// The nodes on a stand-in RED with the REAL historian service (a child process on a free port). There is no database node: loading the
// nodes starts the service (a new historian in <userDir>/tsdb/historian); tsdb-query and tsdb-admin ask it through the one client of the
// process. Points are written by a client here (in use they come from Sparkplug). A crash of the service is followed by a new one and the
// nodes answer again, with every point there.
const assert = require('assert');
const fs = require('fs');
const os = require('os');
const net = require('net');
const path = require('path');
const host = require('../lib/host');

let passed = 0;
async function ok(label, fn) { await fn(); passed++; console.log('✔ ' + label); }
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const freePort = () => new Promise((resolve) => { const s = net.createServer().listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => resolve(p)); }); });

(async () => {
    const userDir = fs.mkdtempSync(path.join(os.tmpdir(), 'tsdb-nodes-'));
    const port = await freePort();
    const types = {}, nodes = {};
    const RED = {
        settings: { userDir, tsdbService: { port } },
        log: { info: () => {}, warn: () => {}, error: (m) => console.log('   [service] ' + m) },
        nodes: {
            registerType: (name, fn) => { types[name] = fn; },
            createNode: (node, n) => {
                node.id = n.id; node._h = {}; node.lastStatus = null;
                node.on = (ev, f) => { node._h[ev] = f; };
                node.status = (s) => { node.lastStatus = s; };
                nodes[n.id] = node;
            },
            getNode: (id) => nodes[id]
        }
    };
    require('../nodes/tsdb')(RED);
    const make = (type, n) => { const o = {}; types[type].call(o, Object.assign({ id: type + Math.random() }, n)); return o; };
    const input = (node, msg) => new Promise((res) => { const sent = []; node._h.input(msg, (m) => sent.push(m), (err) => res({ err, sent })); });
    const until = async (fn, ms) => { const t = Date.now() + (ms || 15000); for (;;) { try { if (await fn()) return true; } catch (e) { /* not yet */ } if (Date.now() > t) return false; await wait(100); } };
    const T = Date.now() - 3600000;
    const svc = host.service(RED), db = host.client(RED);
    try {
        await ok('no database node: loading the nodes starts the service, a new historian in <userDir>/tsdb/historian', async () => {
            const info = await db.ready;
            assert.ok(svc.pid && svc.pid !== process.pid, 'a process of its own');
            assert.strictEqual(info.dir, path.join(userDir, 'tsdb', 'historian'));
            const s = JSON.parse(fs.readFileSync(path.join(userDir, 'historian-service', 'historian.json'), 'utf8'));
            assert.deepStrictEqual([s.version, s.dir, s.sparkplug.enabled, s.rules], [2, path.join(userDir, 'tsdb', 'historian'), false, []]);
            assert.deepStrictEqual(Object.keys(types).sort(), ['tsdb-admin', 'tsdb-query'], 'only query and admin');
        });
        for (const [t, v] of [[0, 120], [2000, 125]]) db.write('L1/Speed', T + t, v);
        db.write('L1/Mode', T + 2000, 'Auto');
        db.write('L1/Running', T + 3000, true);
        assert.ok(await until(async () => (await db.tags()).length === 3));

        const query = make('tsdb-query', { tags: 'L1/Speed', from: '-2h', mode: 'raw' });
        await ok('query: its own settings, msg.query over them, rows, a level pattern; a batch; an error is the historian\'s message', async () => {
            assert.deepStrictEqual((await input(query, {})).sent[0].payload['L1/Speed'].v, [120, 125]);
            const rows = (await input(query, { query: { tags: ['L1/+'], mode: 'last', format: 'rows' } })).sent[0].payload.map((r) => [r.tag, r.value]).sort();
            assert.deepStrictEqual(rows, [['L1/Mode', 'Auto'], ['L1/Running', true], ['L1/Speed', 125]]);
            assert.deepStrictEqual((await input(query, { query: [{ tags: ['L1/Speed'], mode: 'raw' }, { mode: 'nope' }] })).sent[0].payload.map((r) => r.ok), [true, false]);
            const bad = await input(query, { query: { mode: 'nope' } });
            assert.ok(bad.err && /unknown mode/.test(bad.err.message));
            assert.strictEqual(query.lastStatus.fill, 'red');
        });

        await ok('admin: stats, a dry run, a drop, a broad pattern refused', async () => {
            const adm = make('tsdb-admin', { op: 'stats' });
            assert.strictEqual((await input(adm, {})).sent[0].payload.op, 'stats');
            assert.deepStrictEqual((await input(adm, { payload: { op: 'dropTag', tags: 'L1/M*', dryRun: true } })).sent[0].payload.tags, ['L1/Mode']);
            await input(adm, { payload: { op: 'dropTag', tags: 'L1/Mode' } });
            assert.ok(!(await db.tags()).some((t) => t.name === 'L1/Mode'));
            const err = await input(adm, { payload: { op: 'dropAll' } });
            assert.ok(err.err && /DROP ALL/.test(err.err.message));
        });

        await ok('the service crashes: a new one starts, the nodes answer again, every point is there', async () => {
            const before = svc.pid;
            // acknowledged = on disk (the service answers a batch after its WAL flush): only then may a crash not lose it
            assert.ok(await until(() => db.inFlight === 0), 'every point acknowledged');
            svc.crash();
            assert.ok(await until(() => svc.pid && svc.pid !== before && db.connected, 20000), 'a new service, connected again');
            let last = null;
            const good = await until(async () => { const r = await input(query, {}); last = r.err ? r.err.message : JSON.stringify(r.sent[0].payload); return !r.err && r.sent[0].payload['L1/Speed'].v.length === 2; }, 20000);
            assert.ok(good, 'after the restart: ' + last);
        });
    } finally {
        await db.close(0).catch(() => {});
        await svc.stop();
        host.reset();
        fs.rmSync(userDir, { recursive: true, force: true });
    }
    console.log(`\n${passed} passed\nALL OK`);
    process.exit(0);
})().catch((e) => { console.error(e); process.exit(1); });
