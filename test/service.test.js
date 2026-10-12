'use strict';
// The historian service and its wire format: frames survive any cut of the byte stream; a client without the token is refused;
// a second Node-RED on the same machine uses the service that is there instead of opening the folder again, and takes over when
// that one stops; points of many tags in big batches arrive whole and in order.
const assert = require('assert');
const fs = require('fs');
const os = require('os');
const net = require('net');
const path = require('path');
const wire = require('../lib/wire');
const host = require('../lib/host');
const { connectHistorian } = require('../lib/remote');

let passed = 0;
async function ok(label, fn) { await fn(); passed++; console.log('✔ ' + label); }
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const until = async (fn, ms) => { const t = Date.now() + (ms || 15000); for (;;) { try { if (await fn()) return true; } catch (e) { /* not yet */ } if (Date.now() > t) return false; await wait(100); } };
const freePort = () => new Promise((resolve) => { const s = net.createServer().listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => resolve(p)); }); });

(async () => {
    await ok('wire: a JSON frame and a batch frame come back the same, whatever the cuts of the stream; a wrong frame is an error', async () => {
        const n = 5;
        const b = { n, defs: [[0, 'a/b'], [1, 'ü.text']], strs: ['x', 'yz'], ids: new Uint32Array([0, 1, 0, 1, 0]), ts: new Float64Array([1, 2, 3, 4, 5.5]), vals: new Float64Array([1.25, 0, -3, 0, 1]), kinds: new Uint8Array([0, 2, 0, 2, 1]) };
        const bytes = Buffer.concat([wire.encodeJson({ op: 'hello', x: new Float64Array([1, 2]) }), wire.encodeBatch(b), wire.encodeJson({ op: 'end' })]);
        for (const cut of [1, 3, 7, 64, bytes.length]) {
            const got = [];
            const r = new wire.FrameReader((kind, body) => got.push(kind === wire.JSON_FRAME ? wire.parseJson(body) : wire.decodeBatch(body)));
            for (let i = 0; i < bytes.length; i += cut) r.push(bytes.subarray(i, i + cut));
            assert.deepStrictEqual(got[0], { op: 'hello', x: [1, 2] }, 'a typed array goes as an array');
            assert.deepStrictEqual([got[1].n, got[1].defs, got[1].strs, Array.from(got[1].ts), Array.from(got[1].vals), Array.from(got[1].ids), Array.from(got[1].kinds)],
                [n, b.defs, b.strs, Array.from(b.ts), Array.from(b.vals), Array.from(b.ids), Array.from(b.kinds)]);
            assert.deepStrictEqual(got[2], { op: 'end' });
        }
        const r = new wire.FrameReader(() => {});
        assert.throws(() => r.push(Buffer.from('GET / HTTP/1.1\r\n')), /not the historian protocol/);
    });

    const userDir = fs.mkdtempSync(path.join(os.tmpdir(), 'tsdb-svc-'));
    const port = await freePort();
    const RED = { settings: { userDir, tsdbService: { port } }, log: { info: () => {}, warn: () => {}, error: (m) => console.log('   [service] ' + m) } };
    const dir = path.join(userDir, 'data');
    let a = null, b = null;
    const clients = [];
    const client = (o) => { const c = connectHistorian(Object.assign({ port, token: a.token, configure: { dir, opts: {} } }, o)); clients.push(c); return c; };
    try {
        a = host.service(RED);
        await ok('a client without the token is refused, and said so', async () => {
            const bad = client({ token: 'nope' });
            const said = [];
            bad.onError = (e) => said.push(e.message);
            assert.ok(await until(() => said.some((m) => /refused this client: wrong token/.test(m))), JSON.stringify(said));
            assert.strictEqual(bad.connected, false);
            await bad.close();
        });
        const c1 = client();
        await ok('many tags in big batches arrive whole: 200 000 points of 50 tags, numbers, booleans and text', async () => {
            await c1.ready;
            const t0 = Date.now() - 3600000;
            for (let i = 0; i < 200000; i++) {
                const tag = 'line/m' + (i % 50);
                const v = i % 50 === 0 ? (i % 2 === 0) : i % 50 === 1 ? 'S' + (i % 3) : i;
                while (!c1.write(tag, t0 + Math.floor(i / 50) * 10, v)) await wait(5);
            }
            assert.ok(await until(async () => {
                const r = await c1.query({ tags: ['line/m7'], from: t0 - 1, to: t0 + 4000 * 10 + 1, mode: 'raw' });
                return r['line/m7'].v.length === 4000;
            }, 30000), 'every point of a tag');
            const r = await c1.query({ tags: ['line/m0', 'line/m1', 'line/m2'], from: t0 - 1, to: t0 + 30, mode: 'raw' });
            assert.deepStrictEqual([r['line/m0'].v.slice(0, 2), r['line/m1'].v.slice(0, 2), r['line/m2'].v.slice(0, 2)], [[true, true], ['S1', 'S0'], [2, 52]]);
            assert.strictEqual(c1.overload, 0, 'nothing refused');
        });
        await ok('a second Node-RED on this machine does not open the folder again: it uses the service that is there, and takes over when that one stops', async () => {
            host.reset();
            b = host.service(RED);
            await wait(1500);
            assert.strictEqual(b.owned, false, 'its own service found the port taken and stepped back');
            assert.strictEqual(a.owned, true);
            const c2 = client({ token: b.token });
            await c2.ready;
            assert.ok((await c2.tags()).length >= 50, 'the same data');
            await a.stop();
            assert.ok(await until(() => b.owned && c2.connected && c1.connected, 30000), 'the second one started its service; both clients connected again');
            const r = await c2.query({ tags: ['line/m7'], from: 0, to: Date.now(), mode: 'raw' });
            assert.strictEqual(r['line/m7'].v.length, 4000, 'every point after the take-over');
        });
    } finally {
        for (const c of clients) await c.close(0).catch(() => {});
        if (b) await b.stop();
        if (a) await a.stop();
        fs.rmSync(userDir, { recursive: true, force: true });
    }
    console.log(`\n${passed} passed\nALL OK`);
    process.exit(0);
})().catch((e) => { console.error(e); process.exit(1); });
