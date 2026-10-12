'use strict';
// The Historian tab in a REAL Node-RED (isolated: a temp userDir, port 1899; never the user's data/) with headless Chrome, a real MQTT broker
// (aedes) and a Sparkplug edge: the tab shows the service; Check refuses a wrong rule and says where; Apply turns Sparkplug on with rules;
// the edge's values are stored and a tsdb-query node in a flow reads them; the download has no password; an uploaded file is checked.
//   node test/editor-e2e.test.js     (needs Chrome, the dashboard's testkit, aedes; port 1899 free)   SHOT=file.png saves a screenshot
const assert = require('assert');
const fs = require('fs');
const os = require('os');
const net = require('net');
const path = require('path');
const { spawn } = require('child_process');
const spb = require('../lib/spb');

const wait = (ms) => new Promise((r) => setTimeout(r, ms));
let passed = 0;
async function ok(label, fn) { await fn(); passed++; console.log('✔ ' + label); }
const freePort = () => new Promise((resolve) => { const s = net.createServer().listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => resolve(p)); }); });
const portFree = (port) => new Promise((resolve) => { const t = net.createServer().once('error', () => resolve(false)).once('listening', () => t.close(() => resolve(true))).listen(port, '127.0.0.1'); });

let testkit = null, aedes = null, mqtt = null;
try { testkit = require('../../node-red-nexa-dashboard/sdk/testkit'); } catch (e) { testkit = null; }
for (const pkg of ['node-red-asset-engine', 'node-red-nexa-dashboard']) {
    try { const r = require('module').createRequire(path.join(__dirname, '..', '..', pkg, 'package.json')); aedes = r('aedes'); mqtt = r('mqtt'); break; } catch (e) { /* the next one */ }
}
const RED_JS = path.resolve(__dirname, '../../../node-red/red.js');
const PORT = 1899;

(async () => {
    if (!testkit || !aedes) { console.log('- no testkit or no aedes: skipped\nALL OK'); return; }
    if (!(await portFree(PORT))) { console.error('port ' + PORT + ' in use'); process.exit(1); }
    const S = fs.mkdtempSync(path.join(os.tmpdir(), 'tsdb-tab-'));
    const broker = await aedes.Aedes.createBroker();
    const mqttServer = net.createServer(broker.handle.bind(broker));
    const mqttPort = await freePort();
    await new Promise((r) => mqttServer.listen(mqttPort, '127.0.0.1', r));
    const tsdbPort = await freePort();
    const dir = path.join(S, 'nr');
    fs.mkdirSync(dir, { recursive: true });
    fs.writeFileSync(path.join(dir, 'settings.js'), 'module.exports = { uiPort: ' + PORT + ', tsdbService: { port: ' + tsdbPort + ' }, flowFile: "flows.json", httpNodeRoot: "/", logging: { console: { level: "warn" } }, editorTheme: { tours: false, projects: { enabled: false } } };\n');
    fs.writeFileSync(path.join(dir, 'package.json'), JSON.stringify({ name: 'nr-tab', version: '0.0.1', private: true }));
    const FLOWS = [
        { id: 'tab', type: 'tab', label: 'T' },
        { id: 'hist', type: 'tsdb-config', name: 'historian', dir: '' },
        { id: 'hin', type: 'http in', z: 'tab', url: '/q', method: 'get', upload: false, swaggerDoc: '', wires: [['fq']] },
        { id: 'fq', type: 'function', z: 'tab', func: 'msg.query = { tags: [msg.req.query.tag], from: 0, to: Date.now() + 60000, mode: "raw" }; return msg;', outputs: 1, wires: [['nq']] },
        { id: 'nq', type: 'tsdb-query', z: 'tab', db: 'hist', tags: '', from: '-1h', to: 'now', mode: 'raw', wires: [['hout']] },
        { id: 'hout', type: 'http response', z: 'tab', statusCode: '', headers: {}, wires: [] }
    ];
    fs.writeFileSync(path.join(dir, 'flows.json'), JSON.stringify(FLOWS));
    const nr = spawn(process.execPath, [RED_JS, '-u', dir], { cwd: path.resolve(RED_JS, '../../..'), stdio: ['ignore', fs.openSync(path.join(S, 'nr.log'), 'w'), fs.openSync(path.join(S, 'nr.err'), 'w')] });
    const base = 'http://127.0.0.1:' + PORT;
    let edge = null;
    try {
        for (let i = 0; i < 80; i++) { try { if (await fetch(base + '/').then((r) => r.status === 200)) break; } catch (e) { /* not yet */ } await wait(500); }
        const r = await testkit.withPage(base + '/', async ({ js, send }) => {
            await wait(3500);
            await js('(function () { var b = Array.from(document.querySelectorAll("button")).find(function (x) { return /do not enable/i.test(x.textContent); }); if (b) b.click(); return true; })()');
            await js('RED.sidebar.show("tsdb-historian"); true');
            await wait(2500);
            const text = () => js('document.querySelector(".tsdb-settings").value');
            const msg = () => js('document.querySelector(".tsdb-msg").textContent');
            const until = async (expr, ms) => { const t = Date.now() + (ms || 15000); while (Date.now() < t) { if (await js(expr)) return true; await wait(200); } return false; };

            await ok('the tab shows the service and the settings of the historian (the folder of the database node, no "dir" in the text)', async () => {
                assert.ok(await until('/Service/.test(document.querySelector(".tsdb-status").textContent) && /Engine \\d/.test(document.querySelector(".tsdb-status").textContent.replace(/[,.]/g, "")) || /points stored/.test(document.querySelector(".tsdb-status").textContent)'), await js('document.querySelector(".tsdb-status").textContent'));
                const s = JSON.parse(await text());
                assert.strictEqual(s.version, 2);
                assert.ok(!('dir' in s));
                assert.ok(/tsdb[\\/]historian/.test(await js('document.querySelector(".tsdb-dir").textContent')), await js('document.querySelector(".tsdb-dir").textContent'));
            });

            await ok('Check refuses a wrong rule and says where; what the historian has is unchanged', async () => {
                await js('(function () { var t = document.querySelector(".tsdb-settings"); var s = JSON.parse(t.value); s.rules = [{ match: "G/#/x" }, { match: "y", store: "tape" }]; t.value = JSON.stringify(s, null, 2); t.dispatchEvent(new Event("input")); document.querySelector(".tsdb-check").click(); return true; })()');
                assert.ok(await until('/Not used/.test(document.querySelector(".tsdb-msg").textContent)'), await msg());
                const m = await msg();
                assert.ok(/rules\[0\].*last level/.test(m) && /rules\[1\].*store is/.test(m), m);
                await js('(function () { var t = document.querySelector(".tsdb-settings"); t.value = "{ not json"; document.querySelector(".tsdb-check").click(); return true; })()');
                assert.ok(/Not JSON/.test(await msg()), await msg());
            });

            await ok('Apply: Sparkplug on, with rules; the tab says what restarts; the status shows the broker connected', async () => {
                const next = { version: 2, durability: { writeEveryMs: 200 }, sparkplug: { enabled: true, url: 'mqtt://127.0.0.1:' + mqttPort, username: 'hist', password: 'secret', groups: ['G'] }, rules: [{ match: 'G/E1/+/debug/#', store: 'none' }, { match: 'G/E1/D1/#', store: 'disk' }] };
                await js('(function () { var t = document.querySelector(".tsdb-settings"); t.value = ' + JSON.stringify(JSON.stringify(next, null, 2)) + '; t.dispatchEvent(new Event("input")); document.querySelector(".tsdb-apply").click(); return true; })()');
                assert.ok(await until('/Applied/.test(document.querySelector(".tsdb-msg").textContent)'), await msg());
                assert.ok(/engine restarts/.test(await msg()) && /broker connection/.test(await msg()), await msg());
                assert.ok(await until('/Sparkplug.*connected/.test(document.querySelector(".tsdb-status").textContent) && !/not connected/.test(document.querySelector(".tsdb-status").textContent)', 20000), await js('document.querySelector(".tsdb-status").textContent'));
                assert.strictEqual(JSON.parse(await text()).sparkplug.password, '', 'never read back');
            });

            await ok('the edge publishes: what the rules let through is stored, and a tsdb-query node in a flow reads it', async () => {
                edge = mqtt.connect('mqtt://127.0.0.1:' + mqttPort, { clientId: 'edge' });
                await new Promise((res) => edge.on('connect', res));
                const T = Date.now() - 30000;
                const pub = (type, device, metrics) => edge.publish('spBv1.0/G/' + type + '/E1' + (device ? '/' + device : ''), spb.encode({ timestamp: T, seq: 0, metrics }));
                pub('NBIRTH', null, [{ name: 'bdSeq', datatype: spb.T.Int64, value: 0 }]);
                pub('DBIRTH', 'D1', [{ name: 'Temp', alias: 1, datatype: spb.T.Double, value: 20, timestamp: T }, { name: 'debug/x', alias: 2, datatype: spb.T.Double, value: 1, timestamp: T }]);
                pub('DDATA', 'D1', [{ alias: 1, datatype: spb.T.Double, value: 21, timestamp: T + 1000 }, { alias: 2, datatype: spb.T.Double, value: 2, timestamp: T + 1000 }]);
                let v = [];
                for (let i = 0; i < 50 && v.length < 2; i++) { await wait(200); const q = await fetch(base + '/q?tag=' + encodeURIComponent('G/E1/D1/Temp')).then((x) => x.json()); v = (q['G/E1/D1/Temp'] || { v: [] }).v; }
                assert.deepStrictEqual(v, [20, 21]);
                const dbg = await fetch(base + '/q?tag=' + encodeURIComponent('G/E1/D1/debug/x')).then((x) => x.json());
                assert.ok(!dbg['G/E1/D1/debug/x'] || !dbg['G/E1/D1/debug/x'].v.length, 'none: not stored');
                assert.ok(await until('/Stored from Sparkplug [1-9]/.test(document.querySelector(".tsdb-status").textContent)', 5000), await js('document.querySelector(".tsdb-status").textContent'));
                if (process.env.SHOT) fs.writeFileSync(process.env.SHOT, Buffer.from((await send('Page.captureScreenshot', { format: 'png' })).result.data, 'base64'));
            });

            await ok('Download: the settings as a file, without the password; Upload: a file is shown and checked', async () => {
                const d = await fetch(base + '/tsdb/settings/download');
                assert.ok(/attachment/.test(d.headers.get('content-disposition')));
                const file = await d.json();
                assert.deepStrictEqual([file.version, file.sparkplug.password, file.rules.length], [2, '', 2]);
                file.rules.push({ match: 'G/E1/D2/#', store: 'ram', keep: '1h' });
                await js('(function () { var i = document.querySelector(".tsdb-tab input[type=file]"); var dt = new DataTransfer(); dt.items.add(new File([' + JSON.stringify(JSON.stringify(file)) + '], "historian-settings.json", { type: "application/json" })); i.files = dt.files; i.dispatchEvent(new Event("change")); return true; })()');
                assert.ok(await until('/Good/.test(document.querySelector(".tsdb-msg").textContent)'), await msg());
                assert.ok(/new rules apply at once/.test(await msg()) && /engine restarts/.test(await msg()), await msg());
                assert.strictEqual(JSON.parse(await text()).rules.length, 3, 'the uploaded file is in the editor, not applied yet');
            });
            return true;
        }, { width: 1500, height: 950, ready: 'document.readyState === "complete" && !!window.RED && !!RED.sidebar', readyTries: 150 });
        if (r === null) console.log('- no Chrome: skipped');
    } finally {
        if (edge) edge.end(true);
        nr.kill();
        await wait(1500);
        await new Promise((res) => broker.close(res));
        mqttServer.close();
        try { fs.rmSync(S, { recursive: true, force: true }); } catch (e) { /* held */ }
    }
    console.log(`\n${passed} passed\nALL OK`);
    process.exit(0);
})().catch((e) => { console.error(e); process.exit(1); });
