'use strict';
// The historian service listens to Sparkplug B and stores what its rules let through: a real MQTT broker (aedes), an edge (G / E1 / D1, D2)
// that publishes births with aliases and data by alias, the real service. The rules decide disk / ram / none / not stored; changes only and
// the deadband; a DATA by an alias no BIRTH named asks the edge for a rebirth; after a DDEATH a maxInterval rule does not invent values;
// the settings: their check (says where), the password never read back, the old file (a database node's options) brought up.
// Needs aedes (from the asset engine or the dashboard); skipped (said) without it.
const assert = require('assert');
const fs = require('fs');
const os = require('os');
const net = require('net');
const path = require('path');
const host = require('../lib/host');
const spb = require('../lib/spb');
const { connectHistorian } = require('../lib/remote');

let passed = 0;
async function ok(label, fn) { await fn(); passed++; console.log('✔ ' + label); }
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const until = async (fn, ms) => { const t = Date.now() + (ms || 15000); for (;;) { try { if (await fn()) return true; } catch (e) { /* not yet */ } if (Date.now() > t) return false; await wait(100); } };
const freePort = () => new Promise((resolve) => { const s = net.createServer().listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => resolve(p)); }); });

let aedes = null, mqtt = null;
for (const pkg of ['node-red-asset-engine', 'node-red-nexa-dashboard']) {
    try { const r = require('module').createRequire(path.join(__dirname, '..', '..', pkg, 'package.json')); aedes = r('aedes'); mqtt = r('mqtt'); break; } catch (e) { /* the next one */ }
}

(async () => {
    if (!aedes) { console.log('- no aedes broker installed: skipped\nALL OK'); return; }
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'tsdb-spb-'));
    const broker = await aedes.Aedes.createBroker();
    const mqttServer = net.createServer(broker.handle.bind(broker));
    const mqttPort = await freePort();
    await new Promise((r) => mqttServer.listen(mqttPort, '127.0.0.1', r));
    const port = await freePort();
    const RED = { settings: { userDir: root, tsdbService: { port, token: 't' } }, log: { info: () => {}, warn: () => {}, error: (m) => console.log('   [service] ' + m) } };
    let svc = null, db = null, edge = null;
    const cmds = [];
    try {
        // an old historian.json (a database node's options) is brought up to the new settings
        fs.mkdirSync(path.join(root, 'historian-service'), { recursive: true });
        fs.writeFileSync(path.join(root, 'historian-service', 'historian.json'), JSON.stringify({ dir: path.join(root, 'data'), opts: { rawDays: 7, ram: [{ pattern: 'Vib.*', keep: '10s' }], rules: [{ pattern: 'Debug.*', keep: '1d' }] } }));
        svc = host.service(RED);
        db = connectHistorian({ port, token: 't', configure: { dir: path.join(root, 'data') } });
        await db.ready;
        await ok('the old settings file (a database node\'s options) is brought up: version 2, its patterns as rules (RAM first), its retention', async () => {
            const s = (await db.getSettings()).settings;
            assert.strictEqual(s.version, 2);
            assert.deepStrictEqual(s.rules, [{ match: 'Vib.*', store: 'ram', keep: '10s' }, { match: 'Debug.*', store: 'disk', keep: '1d' }]);
            assert.strictEqual(s.retention.rawDays, 7);
            assert.strictEqual(s.sparkplug.enabled, false);
        });

        await ok('a wrong change is refused and says where; nothing changes', async () => {
            const r = await db.setSettings({ sparkplug: { enabled: 'yes', url: 'localhost', password: 'p' }, rules: [{ match: 'a/#/b' }, { match: 'x', store: 'tape' }], extra: 1, dir: '/elsewhere' });
            assert.strictEqual(r.ok, false);
            const at = r.errors.map((e) => e.at);
            ['extra', 'sparkplug.enabled', 'sparkplug.url', 'sparkplug.password', 'rules[0]', 'rules[1]', 'dir'].forEach((a) => assert.ok(at.indexOf(a) !== -1, a + ' in ' + JSON.stringify(r.errors)));
            assert.strictEqual((await db.getSettings()).settings.sparkplug.enabled, false);
        });

        await ok('the settings change: the broker, the rules; the password is kept and never read back', async () => {
            const r = await db.setSettings({
                durability: { writeEveryMs: 200 },
                sparkplug: { enabled: true, url: 'mqtt://127.0.0.1:' + mqttPort, username: 'hist', password: 'secret', groups: ['G'] },
                rules: [
                    { match: 'G/E1/+/debug/#', store: 'none' },                // above the D1 rule: the first match wins
                    { match: 'G/E1/D1/#', store: 'disk', deadband: 0.5 },
                    { match: 'G/E1/D2/fast', store: 'ram', keep: '1m', max: 1000 },
                    { match: 'G/E1/D2/live', store: 'disk', maxInterval: '2s' }
                ]
            });
            assert.deepStrictEqual(r, { ok: true, changed: ['engine', 'sparkplug', 'rules'] });
            const back = (await db.getSettings()).settings;
            assert.strictEqual(back.sparkplug.password, '', 'never read back');
            const file = JSON.parse(fs.readFileSync(path.join(root, 'historian-service', 'historian.json'), 'utf8'));
            assert.strictEqual(file.sparkplug.password, 'secret', 'kept in the file');
            const again = await db.setSettings(back);                     // a download uploaded again: no password in it
            assert.deepStrictEqual(again, { ok: true, changed: [] }, 'the same settings: nothing restarts, the password stays');
            assert.ok(await until(async () => (await db.status()).sparkplug.connected), 'the service is connected to the broker');
        });

        // ---- the edge ----
        edge = mqtt.connect('mqtt://127.0.0.1:' + mqttPort, { clientId: 'edge-E1', username: 'edge' });
        await new Promise((r) => edge.on('connect', r));
        edge.subscribe('spBv1.0/G/NCMD/E1');
        edge.on('message', (t, p) => cmds.push(spb.decode(p).metrics.map((m) => m.name + '=' + m.value).join(',')));
        await wait(200);
        const pub = (type, device, metrics, ts) => edge.publish('spBv1.0/G/' + type + '/E1' + (device ? '/' + device : ''), spb.encode({ timestamp: ts || Date.now(), seq: 0, metrics }));
        const T = Date.now() - 60000;
        const D = spb.T.Double;
        pub('NBIRTH', null, [{ name: 'bdSeq', datatype: spb.T.Int64, value: 0 }, { name: 'Node Control/Rebirth', datatype: spb.T.Boolean, value: false }, { name: 'uptime', alias: 1, datatype: D, value: 1, timestamp: T }]);
        pub('DBIRTH', 'D1', [{ name: 'Temp', alias: 10, datatype: D, value: 20, timestamp: T }, { name: 'debug/x', alias: 11, datatype: D, value: 1, timestamp: T }, { name: 'Mode', alias: 12, datatype: spb.T.String, value: 'Run', timestamp: T }]);
        pub('DBIRTH', 'D2', [{ name: 'fast', alias: 20, datatype: D, value: 1, timestamp: T }, { name: 'live', alias: 21, datatype: D, value: 7, timestamp: T }, { name: 'other', alias: 22, datatype: D, value: 3, timestamp: T }]);
        await wait(300);
        // data by alias only: 20.2 is inside the deadband, 21 is not; the same Mode is not a change
        pub('DDATA', 'D1', [{ alias: 10, datatype: D, value: 20.2, timestamp: T + 1000 }, { alias: 12, datatype: spb.T.String, value: 'Run', timestamp: T + 1000 }]);
        pub('DDATA', 'D1', [{ alias: 10, datatype: D, value: 21, timestamp: T + 2000 }, { alias: 12, datatype: spb.T.String, value: 'Stop', timestamp: T + 2000 }]);
        pub('DDATA', 'D2', [{ alias: 20, datatype: D, value: 2, timestamp: T + 2000 }]);

        const raw = async (tag) => { const r = await db.query({ tags: [tag], from: T - 1, to: Date.now() + 5000, mode: 'raw' }); return r[tag] ? r[tag].v : []; };
        await ok('the rules decide: disk with a deadband and changes only; none; ram; a tag no rule names is not stored; the protocol\'s own metrics are not tags', async () => {
            assert.ok(await until(async () => (await raw('G/E1/D1/Temp')).length === 2), 'Temp: ' + JSON.stringify(await raw('G/E1/D1/Temp')));
            assert.deepStrictEqual(await raw('G/E1/D1/Temp'), [20, 21], '20.2 was inside the deadband');
            assert.deepStrictEqual(await raw('G/E1/D1/Mode'), ['Run', 'Stop'], 'the same text twice is one point');
            const tags = Object.fromEntries((await db.tags()).map((t) => [t.name, t.store]));
            assert.strictEqual(tags['G/E1/D2/fast'], 'memory');
            assert.strictEqual(tags['G/E1/D1/Temp'], 'disk');
            assert.ok(!('G/E1/D1/debug/x' in tags), 'none');
            assert.ok(!('G/E1/D2/other' in tags) && !('G/E1/uptime' in tags), 'no rule: not stored');
            assert.ok(!Object.keys(tags).some((t) => /bdSeq|Node Control/.test(t)), 'bdSeq and Node Control are not tags');
        });

        await ok('a DATA by an alias no BIRTH named asks the edge for a rebirth, once; the value is not stored', async () => {
            pub('DDATA', 'D1', [{ alias: 99, datatype: D, value: 5, timestamp: T + 3000 }]);
            pub('DDATA', 'D1', [{ alias: 98, datatype: D, value: 5, timestamp: T + 3000 }]);
            assert.ok(await until(() => cmds.length >= 1, 5000), 'NCMD received');
            await wait(300);
            assert.deepStrictEqual(cmds, ['Node Control/Rebirth=true'], 'once in 30 s');
            const st = await db.status();
            assert.ok(st.sparkplug.unknownAlias >= 2 && st.sparkplug.rebirths === 1, JSON.stringify(st.sparkplug));
        });

        await ok('maxInterval writes the last value again while the device lives; after its DDEATH nothing is invented', async () => {
            assert.ok(await until(async () => (await raw('G/E1/D2/live')).length >= 3, 10000), 'rewrites: ' + JSON.stringify(await raw('G/E1/D2/live')));
            pub('DDEATH', 'D2', []);
            await wait(500);
            const n = (await raw('G/E1/D2/live')).length;
            await wait(4500);
            assert.strictEqual((await raw('G/E1/D2/live')).length, n, 'nothing written for an offline device');
        });

        await ok('the status: the broker, values read, what was written and dropped', async () => {
            const st = await db.status();
            assert.ok(st.engine.open && st.sparkplug.connected && st.sparkplug.values >= 8, JSON.stringify(st));
            assert.ok(st.ingest.written >= 5 && st.ingest.dropped === 0, JSON.stringify(st.ingest));
        });
    } finally {
        if (edge) edge.end(true);
        if (db) await db.close(0).catch(() => {});
        if (svc) await svc.stop();
        await new Promise((r) => broker.close(r));
        mqttServer.close();
        fs.rmSync(root, { recursive: true, force: true });
    }
    console.log(`\n${passed} passed\nALL OK`);
    process.exit(0);
})().catch((e) => { console.error(e); process.exit(1); });
