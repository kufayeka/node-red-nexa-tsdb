'use strict';
// A database that is older than its settings: raw points past rawDays, summaries of chunks past indexDays. What is left must still be answered,
// be called healthy, survive a repair and a backup; and an answer that misses something must say so.
const assert = require('assert');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { Engine, F, RECB, pad, readRecords } = require('../lib/engine');
const Q = require('../lib/query');
const admin = require('../lib/admin');
const bk = require('../lib/backup');

const DAY = 86400000, STEP = 600000, root = fs.mkdtempSync(path.join(os.tmpdir(), 'tsdb-old-'));
const NOW = Date.now(), TODAY = Math.floor(NOW / DAY) * DAY, ago = (days) => TODAY - days * DAY;
let count = 0, passed = 0;
const fresh = (opts) => new Engine(path.join(root, String(++count)), opts || {}).open();
const reopen = (e, opts) => { e.close(); return new Engine(e.dir, opts || {}).open(); };
/** A point every ten minutes for some days. */
const fill = (e, tag, from, days) => { for (let i = 0; i < days * 144; i++) e.write(tag, from + i * STEP, i % 50); };
const ask = (e, q) => Q.run(e, Object.assign({ tags: 'A' }, q), NOW).A;
const perDay = (e, from, days) => ask(e, { from, to: from + days * DAY - 1, bucket: '1d', agg: ['count', 'avg', 'increase'] });
async function ok(label, fn) { await fn(); passed++; console.log('✔ ' + label); }

/** Points of 800, 100 and 3 days ago, after a retention pass with the default settings. */
function old() {
    const e = fresh();
    fill(e, 'A', ago(800), 20); fill(e, 'A', ago(100), 5); fill(e, 'A', ago(3), 2);
    e.checkpoint(); e.retention();
    return e;
}

(async () => {
    await ok('raw points are read for as long as a rule keeps them, also past indexDays, also after a restart', () => {
        const opts = { rules: [{ pattern: 'A', keep: '5y', raw: '5y' }] };
        let e = fresh(opts);
        fill(e, 'A', ago(800), 20); fill(e, 'B', ago(800), 20); fill(e, 'A', ago(1), 1);
        const want = ask(e, { from: ago(800), to: ago(779), mode: 'raw' });
        assert.strictEqual(want.t.length, 2880);
        e.checkpoint(); e.retention(); e = reopen(e, opts); e.retention();
        assert.deepStrictEqual(ask(e, { from: ago(800), to: ago(779), mode: 'raw' }), want);
        const minutes = ask(e, { from: ago(800), to: ago(799) - 1, bucket: '10m', agg: ['avg'] });
        assert.deepStrictEqual([minutes.t.length, minutes.clippedFrom], [144, undefined]);
        // the tag without the rule keeps its summaries of chunks for indexDays only
        assert.ok(fs.statSync(e._idx(e.byName.get('B'), 0)).size < fs.statSync(e._idx(e.byName.get('A'), 0)).size / 5);
        e.close();
    });

    await ok('verify calls a healthy old database healthy; a repair, and one that has something to repair, keep the old hours and days', () => {
        const e = old(), before = perDay(e, ago(800), 20), hours = readRecords(e._idx(e.byName.get('A'), 1));
        assert.strictEqual(before.t.length, 20);
        const seen = admin.run(e, { op: 'verify' });
        assert.deepStrictEqual([seen.ok, seen.problems], [true, []]);
        admin.run(e, { op: 'verify', repair: true });
        assert.deepStrictEqual(readRecords(e._idx(e.byName.get('A'), 1)), hours);
        // one damaged chunk of three days ago
        const recs = readRecords(e._idx(e.byName.get('A'), 0)), last = recs.subarray(recs.length - 16), file = path.join(e.dir, 'seg', pad(last[F.seg]) + '.seg'), fd = fs.openSync(file, 'r+');
        fs.writeSync(fd, Buffer.from([255, 254, 253]), 0, 3, last[F.off] + 18); fs.closeSync(fd);
        const broken = admin.run(e, { op: 'verify', repair: true });
        assert.deepStrictEqual([broken.ok, broken.damagedChunks, broken.repaired], [false, 1, true]);
        assert.strictEqual(admin.run(e, { op: 'verify' }).ok, true);
        assert.deepStrictEqual(perDay(e, ago(800), 20), before);
        // a wrong hour of the time that can be checked is still found
        const f1 = e._idx(e.byName.get('A'), 1), n = fs.statSync(f1).size / RECB, fd1 = fs.openSync(f1, 'r+'), wrong = Buffer.alloc(8);
        wrong.writeDoubleLE(12345); fs.writeSync(fd1, wrong, 0, 8, (n - 2) * RECB + F.sum * 8); fs.closeSync(fd1);
        assert.strictEqual(admin.run(e, { op: 'verify', repair: true }).summaryProblems, 1);
        assert.strictEqual(admin.run(e, { op: 'verify' }).ok, true);
        assert.deepStrictEqual(perDay(e, ago(800), 20), before);
        e.close();
    });

    await ok('a backup of an old database can be restored, with the same answers', async () => {
        const e = old(), before = perDay(e, ago(800), 20), { file } = await admin.run(e, { op: 'backup', file: path.join(root, 'old.tsdb.gz') });
        const { tmp } = await bk.prepare(file, e.dir, {}, NOW), back = new Engine(tmp, {}).open();
        assert.deepStrictEqual(perDay(back, ago(800), 20), before);
        back.close(); e.close();
    });

    await ok('a tag that stopped two years ago keeps its last hour, its last day and its last value over restarts', () => {
        let e = fresh();
        fill(e, 'A', ago(800), 20); e.write('B', NOW, 1);
        const before = perDay(e, ago(800), 20), last = ask(e, { mode: 'last' });
        e.checkpoint(); e.retention();
        for (let i = 0; i < 3; i++) { e = reopen(e); e.retention(); }
        assert.deepStrictEqual(perDay(e, ago(800), 20), before);
        assert.deepStrictEqual(ask(e, { mode: 'last' }), last);
        assert.strictEqual(e.write('A', ago(790), 1), false, 'an older point is still refused as late');
        assert.strictEqual(admin.run(e, { op: 'verify' }).ok, true);
        e.close();
        // past its keep nothing stays, the last day neither
        const opts = { rules: [{ pattern: 'A', keep: '1y' }] };
        e = fresh(opts); fill(e, 'A', ago(800), 2); e.checkpoint(); e.retention();
        assert.strictEqual(fs.statSync(e._idx(e.byName.get('A'), 0)).size, 0);
        e.close();
    });

    await ok('the last value before a time is found where only summaries are left', () => {
        const e = old(), all = (from, days) => new Map(Array.from({ length: days * 144 }, (_, i) => [from + i * STEP, i % 50]));
        for (const [from, days] of [[ago(800), 20], [ago(100), 5], [ago(3), 2]]) {
            const known = all(from, days);
            for (const at of [from + 3 * STEP, from + DAY + 1, from + DAY + 7 * STEP + 5, from + days * DAY + 1000]) {
                const { t, v } = ask(e, { mode: 'last', to: at });
                assert.strictEqual(t.length, 1);
                assert.ok(t[0] <= at && at - t[0] <= 3600000, 'not newer than asked, and from the same hour');
                assert.strictEqual(v[0], known.get(t[0]), 'a value that was really there at that time');
            }
        }
        assert.deepStrictEqual(ask(e, { mode: 'last', to: ago(801) }).t, []);
        e.close();
    });

    await ok('an answer that misses points says from when on it is complete; one that misses nothing does not', () => {
        const e = old();
        const from800 = ask(e, { from: ago(800), to: ago(799), bucket: '15m', agg: ['avg'] });
        assert.deepStrictEqual(from800.t, []);
        assert.ok(from800.clippedFrom >= ago(799), 'the whole range is gone at this width');
// a chunk of a slow tag holds an hour: for a quarter of it the raw points are needed, and those of 100 days ago are gone as well
        const whole = ask(e, { from: ago(800), to: NOW, bucket: '15m', agg: ['avg'] });
        assert.ok(whole.clippedFrom > ago(96) && whole.clippedFrom <= ago(3), 'complete from the end of the points of 100 days ago on');
        const fine = ask(e, { from: ago(100), to: ago(99), bucket: '10m', agg: ['avg'] });
        assert.deepStrictEqual([fine.t.length > 144, fine.clippedFrom >= ago(99)], [false, true]);
        assert.ok(ask(e, { from: ago(800), to: ago(790), mode: 'raw' }).clippedFrom > ago(790));
        for (const q of [{ from: ago(800), to: ago(780) - 1, bucket: '1d' }, { from: ago(800), to: ago(780) - 1, bucket: '1h' }, { from: ago(3), to: NOW, bucket: '1m' }, { from: ago(900), to: ago(810), bucket: '1m' }]) {
            assert.strictEqual(ask(e, Object.assign({ agg: ['avg'] }, q)).clippedFrom, undefined, JSON.stringify(q));
        }
        e.close();
        const young = fresh(); fill(young, 'A', ago(1), 1);
        assert.strictEqual(ask(young, { from: '-2y', bucket: '1h', agg: ['avg'] }).clippedFrom, undefined, 'a young tag asked for two years lost nothing');
        young.checkpoint();
        assert.strictEqual(ask(young, { from: '-2y', bucket: '1m', agg: ['avg'] }).clippedFrom, undefined);
        young.close();
    });
    console.log('ALL ' + passed + ' TESTS OF AN OLD DATABASE PASSED');
})().catch((e) => { console.error(e); process.exitCode = 1; }).finally(() => fs.rmSync(root, { recursive: true, force: true }));
