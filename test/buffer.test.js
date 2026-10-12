'use strict';
// Store and forward (lib/buffer.js, lib/remote.js) with the REAL historian service: points written while the service is not there
// are kept on disk and arrive afterwards, every one, once, in time order: before the service ever started, across a crash of the
// service in the middle of a stream, and across a restart of the client (a buffer left on disk). A full buffer refuses and says so.
const assert = require('assert');
const fs = require('fs');
const os = require('os');
const net = require('net');
const path = require('path');
const host = require('../lib/host');
const wire = require('../lib/wire');
const { DiskBuffer } = require('../lib/buffer');
const { connectHistorian } = require('../lib/remote');

let passed = 0;
async function ok(label, fn) { await fn(); passed++; console.log('✔ ' + label); }
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const until = async (fn, ms) => { const t = Date.now() + (ms || 15000); for (;;) { try { if (await fn()) return true; } catch (e) { /* not yet */ } if (Date.now() > t) return false; await wait(100); } };
const freePort = () => new Promise((resolve) => { const s = net.createServer().listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => resolve(p)); }); });
const batchOf = (names, rows) => {
    const n = rows.length, b = { n, defs: names.map((x, i) => [i, x]), strs: [], ids: new Uint32Array(n), ts: new Float64Array(n), vals: new Float64Array(n), kinds: new Uint8Array(n) };
    rows.forEach((r, i) => { b.ids[i] = r[0]; b.ts[i] = r[1]; b.vals[i] = r[2]; });
    return b;
};

(async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'tsdb-buf-'));
    await ok('the file: frames in order, a read cursor and an acknowledged position (kept across opening it again), a frame cut by a crash dropped, a full buffer refuses', async () => {
        const f = path.join(root, 'unit', 'c.buf');
        let b = new DiskBuffer(f, { maxBytes: 10000 });
        assert.ok(b.empty);
        b.append(batchOf(['a'], [[0, 1, 10], [0, 2, 20]]));
        b.append(batchOf(['b', 'a'], [[0, 3, 30], [1, 4, 40]]));
        assert.deepStrictEqual([b.points, b.empty], [4, false]);
        const fr = b.next();
        assert.deepStrictEqual(fr.map((x) => [x.batch.n, x.batch.defs]), [[2, [[0, 'a']]], [2, [[0, 'b'], [1, 'a']]]]);
        b.ack(fr[0].end, 2);
        b.rewind();
        assert.deepStrictEqual(b.next().map((x) => Array.from(x.batch.vals)), [[30, 40]], 'after a rewind only what is not acknowledged');
        b.close();
        // a crash in the middle of a frame: the cut frame is dropped, the rest stays
        fs.appendFileSync(f, Buffer.from([200, 0, 0, 0, 2, 1, 2]));
        b = new DiskBuffer(f, { maxBytes: 10000 });
        assert.deepStrictEqual([b.points, b.next().length], [2, 1], 'the position was kept; the torn tail is gone');
        b.ack(b.size, 2);
        assert.ok(b.clearIfDone() && b.size === 0 && b.empty);
        const big = batchOf(['x'], Array.from({ length: 600 }, (_, i) => [0, i, i]));
        assert.ok(b.append(big) && !b.append(big), 'past maxBytes: refused');
        b.close();
    });

    const port = await freePort();
    const RED = { settings: { userDir: root, tsdbService: { port, token: 'test-token' } }, log: { info: () => {}, warn: () => {}, error: (m) => console.log('   [service] ' + m) } };
    const dir = path.join(root, 'data');
    const clients = [];
    const client = (file, extra) => { const c = connectHistorian(Object.assign({ port, token: 'test-token', configure: { dir, opts: {} }, bufferFile: path.join(root, 'buffers', file) }, extra)); clients.push(c); return c; };
    let svc = null;
    const raw = (c, tag, from, to) => c.query({ tags: [tag], from, to, mode: 'raw' }).then((r) => r[tag]);
    const T = Date.now() - 6 * 3600000;
    try {
        await ok('written before the service ever started: kept, then all sent in order once it is there; live after that', async () => {
            const c = client('early.buf');
            for (let i = 0; i < 3000; i++) assert.ok(c.write('early/' + (i % 3), T + i * 1000, i));
            await wait(300);
            assert.strictEqual(c.mode, 'buffer');
            assert.ok(c.buffered === 3000 && c.overload === 0, 'kept, none refused: ' + c.buffered);
            svc = host.service(RED);
            assert.ok(await until(() => c.mode === 'live' && c.buffered === 0, 20000), 'sent and live again');
            for (let k = 0; k < 3; k++) {
                const r = await raw(c, 'early/' + k, T - 1, T + 3000 * 1000);
                assert.strictEqual(r.v.length, 1000);
                assert.ok(r.t.every((t, i) => i === 0 || t > r.t[i - 1]), 'in time order');
            }
            assert.ok(!fs.existsSync(path.join(root, 'buffers', 'early.buf')) || fs.statSync(path.join(root, 'buffers', 'early.buf')).size === 0, 'the file is emptied');
        });

        await ok('the service crashes in the middle of a stream: every point arrives once, in order, nothing refused', async () => {
            const c = client('stream.buf');
            await c.ready;
            const N = 40000, TAGS = 4, start = T + 4000 * 1000;
            let i = 0;
            const pump = async (to) => { for (; i < to; i++) { c.write('stream/' + (i % TAGS), start + i * 100, i); if (i % 500 === 0) await wait(1); } };
            await pump(15000);
            svc.crash();
            await pump(30000);                                     // the service is gone or starting: kept on disk
            assert.ok(await until(() => c.connected, 20000), 'a new service, connected again');
            await pump(N);
            assert.ok(await until(() => c.mode === 'live' && c.buffered === 0 && c.inFlight === 0, 30000), 'the buffer went out');
            for (let k = 0; k < TAGS; k++) {
                assert.ok(await until(async () => (await raw(c, 'stream/' + k, start - 1, start + N * 100)).v.length === N / TAGS, 20000), 'stream/' + k + ': every point');
                const r = await raw(c, 'stream/' + k, start - 1, start + N * 100);
                assert.ok(r.v.every((v, j) => v === k + j * TAGS), 'each value once and in order');
            }
            assert.strictEqual(c.overload, 0, 'nothing refused: ' + JSON.stringify(c.lastOverload));
        });

        await ok('a buffer left by a client that stopped (Node-RED restarted while the service was away) is sent by the next client of the same file', async () => {
            const a = client('left.buf');
            await a.ready;
            await svc.stop();
            host.reset();
            await until(() => !a.connected, 5000);
            for (let i = 0; i < 2000; i++) a.write('left/x', T + 9000 * 1000 + i * 1000, i);
            await a.close(0);
            assert.ok(fs.statSync(path.join(root, 'buffers', 'left.buf')).size > 0, 'on disk');
            svc = host.service(RED);
            const b = client('left.buf');
            assert.strictEqual(b.buffered, 2000, 'the next client sees them');
            assert.ok(await until(async () => b.mode === 'live' && (await raw(b, 'left/x', 0, Date.now())).v.length === 2000, 20000));
        });

        await ok('a buffer that is full refuses, and says why', async () => {
            const c = client('small.buf', { port: await freePort(), maxBufferBytes: 2000 });
            let refused = 0;
            for (let i = 0; i < 2000; i++) { if (!c.write('small/x', T + i, i)) refused++; if (i % 100 === 0) await wait(60); }
            assert.ok(refused > 0, 'some refused');
            assert.ok(/buffer on disk is full/.test(c.lastOverload.reason), c.lastOverload.reason);
        });
    } finally {
        for (const c of clients) await c.close(0).catch(() => {});
        if (svc) await svc.stop();
        fs.rmSync(root, { recursive: true, force: true });
    }
    console.log(`\n${passed} passed\nALL OK`);
    process.exit(0);
})().catch((e) => { console.error(e); process.exit(1); });
