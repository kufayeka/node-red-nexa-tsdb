'use strict';
// The nodes on a stand-in RED, with the REAL historian service (a child process on a free port): the config node is only a client.
// It starts the service once; store takes the three message shapes; query answers msg.query merged over its own settings; a redeploy
// closes the client, not the database (the service keeps running, the same process); two database nodes do not fight over the folder
// (the old LOCK crash); other options restart the engine with them; a crash of the service is followed by a new one, and the clients
// connect again by themselves with every point still there.
const assert = require('assert');
const fs = require('fs');
const os = require('os');
const net = require('net');
const path = require('path');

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
                node.id = n.id; node._h = {}; node.sent = []; node.errors = []; node.warnings = []; node.lastStatus = null;
                node.on = (ev, f) => { node._h[ev] = f; };
                node.status = (s) => { node.lastStatus = s; };
                node.error = (e) => node.errors.push(e); node.warn = (w) => node.warnings.push(w); node.log = () => {};
                nodes[n.id] = node;
            },
            getNode: (id) => nodes[id]
        }
    };
    require('../nodes/tsdb')(RED);
    const make = (type, n) => { const o = {}; types[type].call(o, Object.assign({ id: type + Math.random() }, n)); return o; };
    const input = (node, msg) => new Promise((res) => node._h.input(msg, (m) => node.sent.push(m), (err) => res(err)));
    const close = (node) => new Promise((res) => (node._h.close.length ? node._h.close(res) : (node._h.close(), res())));
    const until = async (fn, ms) => { const t = Date.now() + (ms || 15000); for (;;) { try { if (await fn()) return true; } catch (e) { /* not yet */ } if (Date.now() > t) return false; await wait(100); } };
    const T = Date.now() - 3600000;
    let db, svc;
    try {
        db = make('tsdb-config', { id: 'db1', name: 'plant' });
        svc = db.service;
        await ok('the config node starts the historian service (a child process) and connects to it; the service keeps its settings in historian.json', async () => {
            const info = await db.engine.ready;
            assert.ok(svc.pid && svc.pid !== process.pid, 'a process of its own');
            assert.strictEqual(info.dir, path.join(userDir, 'tsdb', 'plant'));
            const s = JSON.parse(fs.readFileSync(path.join(userDir, 'historian-service', 'historian.json'), 'utf8'));
            assert.strictEqual(s.dir, path.join(userDir, 'tsdb', 'plant'), 'the folder of the first database node');
            assert.ok(fs.readFileSync(path.join(userDir, 'historian-service', 'token'), 'utf8').length >= 32, 'a token made once');
        });
        const store = make('tsdb-store', { db: 'db1', prefix: 'L1.', changesOnly: true });
        await ok('store: topic + payload, an array of points, an object of tags; changes only; a nested object skipped', async () => {
            assert.strictEqual(await input(store, { topic: 'Speed', payload: 120, timestamp: T }), undefined);
            await input(store, { topic: 'Speed', payload: 120, timestamp: T + 1000 });          // the same value: not stored
            await input(store, { payload: [{ tag: 'Speed', ts: T + 2000, value: 125 }, { tag: 'Mode', ts: T + 2000, value: 'Auto' }] });
            await input(store, { payload: { Running: true, Info: { a: 1 } }, timestamp: T + 3000 });
            const err = await input(store, { payload: 5 });
            assert.ok(err && /topic/.test(err.message), 'no tag: an error');
            const tags = (await db.engine.tags()).map((t) => t.name).sort();
            assert.deepStrictEqual(tags, ['L1.Mode', 'L1.Running', 'L1.Speed']);
        });
        const query = make('tsdb-query', { db: 'db1', tags: 'L1.Speed', from: '-2h', mode: 'raw' });
        await ok('query: its own settings, msg.query over them, rows; a batch; an error is the service\'s message', async () => {
            await input(query, {});
            assert.deepStrictEqual(query.sent[0].payload['L1.Speed'].v, [120, 125]);
            await input(query, { query: { tags: ['L1.*'], mode: 'last', format: 'rows' } });
            const rows = query.sent[1].payload.map((r) => [r.tag, r.value]).sort();
            assert.deepStrictEqual(rows, [['L1.Mode', 'Auto'], ['L1.Running', true], ['L1.Speed', 125]]);
            await input(query, { query: [{ tags: ['L1.Speed'], mode: 'raw' }, { mode: 'nope' }] });
            assert.deepStrictEqual(query.sent[2].payload.map((r) => r.ok), [true, false]);
            const bad = await input(query, { query: { mode: 'nope' } });
            assert.ok(bad && /unknown mode/.test(bad.message));
        });
        await ok('a redeploy closes the client, not the database: the same service process, every point there', async () => {
            const pid = svc.pid;
            await close(db);
            db = make('tsdb-config', { id: 'db1', name: 'plant' });
            await db.engine.ready;
            assert.strictEqual(db.service.pid, pid, 'the service was not restarted');
            const q2 = make('tsdb-query', { db: 'db1', tags: 'L1.Speed', from: '-2h', mode: 'raw' });
            await input(q2, {});
            assert.deepStrictEqual(q2.sent[0].payload['L1.Speed'].v, [120, 125]);
        });
        await ok('two database nodes (another name, another folder): no LOCK crash; one historian, the other folder is said to be unused', async () => {
            const other = make('tsdb-config', { id: 'dbX', name: 'other' });
            await other.engine.ready;
            assert.ok(await until(() => other.warnings.some((w) => /is not used: one historian/.test(w))), JSON.stringify(other.warnings));
            assert.deepStrictEqual((await other.engine.tags()).map((t) => t.name).sort(), ['L1.Mode', 'L1.Running', 'L1.Speed'], 'the same data');
            assert.ok(!fs.existsSync(path.join(userDir, 'tsdb', 'other')), 'the second folder is never opened');
            await close(other);
            assert.strictEqual((await db.engine.tags()).length, 3, 'the first one still works');
        });
        await ok('admin: a dry run, a drop, a broad pattern refused', async () => {
            const adm = make('tsdb-admin', { db: 'db1', op: 'stats' });
            await input(adm, {});
            assert.strictEqual(adm.sent[0].payload.op, 'stats');
            await input(adm, { payload: { op: 'dropTag', tags: 'L1.M*', dryRun: true } });
            assert.deepStrictEqual(adm.sent[1].payload.tags, ['L1.Mode']);
            await input(adm, { payload: { op: 'dropTag', tags: 'L1.Mode' } });
            assert.ok(!(await db.engine.tags()).some((t) => t.name === 'L1.Mode'));
            const err = await input(adm, { payload: { op: 'dropAll' } });
            assert.ok(err && /DROP ALL/.test(err.message));
        });
        await ok('the settings belong to the service: the options of a node no longer change them; a change of the rules (setSettings) restarts the engine in the same service, the data stays', async () => {
            const pid = svc.pid;
            await close(db);
            db = make('tsdb-config', { id: 'db1', name: 'plant', ram: '[{"pattern":"Vib.*","keep":"10s"}]' });
            await db.engine.ready;
            assert.deepStrictEqual((await db.engine.getSettings()).settings.rules, [], 'the options of a node are used once, by the first one only');
            const r = await db.engine.setSettings(Object.assign((await db.engine.getSettings()).settings, { rules: [{ match: 'Vib.*', store: 'ram', keep: '10s' }, { match: 'Plain', store: 'disk', keep: '30d' }] }));
            assert.deepStrictEqual(r, { ok: true, changed: ['engine', 'rules'] });
            assert.ok(await until(async () => db.engine.write('Vib.X', Date.now(), 1) && db.engine.write('Plain', Date.now(), 1)));
            assert.ok(await until(async () => (await db.engine.tags()).some((t) => t.name === 'Plain')));
            const st = Object.fromEntries((await db.engine.tags()).map((t) => [t.name, t.store]));
            assert.deepStrictEqual([st['Vib.X'], st.Plain, st['L1.Speed']], ['memory', 'disk', 'disk']);
            assert.strictEqual(svc.pid, pid);
        });
        await ok('the service crashes: a new one starts, the client connects again by itself, every point is there; what was written meanwhile waited in the buffer and arrived', async () => {
            const before = svc.pid;
            svc.crash();
            assert.ok(await until(() => !db.engine.connected, 5000), 'the client sees the service gone');
            const during = Date.now();
            assert.strictEqual(db.engine.write('L1.During', during, 42), true, 'a write while it is down is kept (store and forward)');
            assert.ok(await until(() => svc.pid && svc.pid !== before && db.engine.connected, 20000), 'a new service, connected again');
            assert.ok(await until(async () => (await db.engine.query({ tags: ['L1.Speed'], from: T - 1000, to: T + 10000, mode: 'raw' }))['L1.Speed'].v.length === 2, 20000));
            assert.ok(await until(async () => (await db.engine.query({ tags: ['L1.During'], from: during - 1, to: during + 1, mode: 'raw' }))['L1.During'].v[0] === 42, 20000), 'the point of the gap arrived');
            assert.strictEqual(db.engine.overload, 0, 'nothing refused');
            assert.ok(db.engine.write('L1.After', Date.now(), 7));
            assert.ok(await until(async () => (await db.engine.tags()).some((t) => t.name === 'L1.After')));
        });
        await close(store);
        await close(db);
    } finally {
        if (svc) await svc.stop();
        fs.rmSync(userDir, { recursive: true, force: true });
    }
    console.log(`\n${passed} passed\nALL OK`);
    process.exit(0);
})().catch((e) => { console.error(e); process.exit(1); });
