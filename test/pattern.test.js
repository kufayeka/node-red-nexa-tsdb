'use strict';
// Tag patterns with levels (an MQTT filter over the Sparkplug path group/edge/device/metric): "+" one level, "#" the rest (and the level
// itself), "!name" any level but that, "*" inside a level; the older form ("*" = any text) unchanged. The engine's `policy`: ONE ordered
// list, the first entry a tag matches decides RAM or disk and its keep (a RAM entry below a disk entry does not take the disk's tags).
const assert = require('assert');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { globRe, run } = require('../lib/query');
const { Engine } = require('../lib/engine');

let passed = 0;
function ok(label, fn) { fn(); passed++; console.log('✔ ' + label); }
const m = (p, s) => globRe(p).test(s);

ok('levels: + one level, # the rest and the level itself, !name all but that level, * inside a level', () => {
    assert.ok(m('Plant1/+/kWh', 'Plant1/press1/kWh'));
    assert.ok(!m('Plant1/+/kWh', 'Plant1/a/b/kWh'), '+ is exactly one level');
    assert.ok(m('Plant1/press1/#', 'Plant1/press1') && m('Plant1/press1/#', 'Plant1/press1/Energy/kWh'));
    assert.ok(!m('Plant1/press1/#', 'Plant1/press10/a'), 'a level is a whole level');
    assert.ok(m('#', 'anything/at/all'));
    assert.ok(m('Plant1/+/!debug/#', 'Plant1/E1/Run/x') && !m('Plant1/+/!debug/#', 'Plant1/E1/debug/x'));
    assert.ok(m('Plant1/+/!debug', 'Plant1/E1/run') && !m('Plant1/+/!debug', 'Plant1/E1/debug'));
    assert.ok(m('a/+/c*', 'a/b/cd') && !m('a/+/c*', 'a/b/x') && !m('a/+/c*', 'a/b/c/d'), '* stays in its level');
    assert.ok(m('a.b/+', 'a.b/x') && !m('a.b/+', 'aXb/x'), 'a dot is a dot');
    assert.throws(() => globRe('a/#/b'), /must be the last level/);
});

ok('the older form is unchanged: * is any text, a + in a name is a +', () => {
    assert.ok(m('Line1.*.Speed', 'Line1.Oven.Speed') && m('Vib.*', 'Vib.X.Y'));
    assert.ok(m('a+b', 'a+b') && !m('a+b', 'aab'));
});

ok('the engine: one ordered policy; the first entry a tag matches decides RAM or disk; a query lists tags by a level pattern', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'tsdb-pat-'));
    const e = new Engine(dir, { walSync: false, policy: [
        { pattern: 'P/+/Press1/#', store: 'disk', keep: '30d' },
        { pattern: 'P/+/+/Vibration/#', store: 'ram', keep: '10s', max: 1000 },
        { pattern: 'P/#', store: 'disk', keep: '2d' }
    ] }).open();
    const now = Date.now();
    for (const t of ['P/E1/Press1/Vibration/x', 'P/E1/D2/Vibration/x', 'P/E1/D2/Temp']) e.write(t, now, 1);
    const st = Object.fromEntries(e.tagList().map((t) => [t.name, t.store]));
    assert.deepStrictEqual(st, { 'P/E1/Press1/Vibration/x': 'disk', 'P/E1/D2/Vibration/x': 'memory', 'P/E1/D2/Temp': 'disk' }, 'the RAM entry does not take a tag an earlier disk entry has');
    assert.strictEqual(e._diskRule('P/E1/Press1/a').keep, 30 * 86400000);
    assert.strictEqual(e._diskRule('P/E1/D2/Temp').keep, 2 * 86400000);
    assert.strictEqual(e._diskRule('Q/other').keep, Infinity, 'no entry: kept for ever');
    const r = run(e, { tags: ['P/+/+/Vibration/#'], mode: 'last', format: 'rows' }, now + 1);
    assert.deepStrictEqual(r.map((x) => x.tag).sort(), ['P/E1/D2/Vibration/x', 'P/E1/Press1/Vibration/x']);
    e.close();
    fs.rmSync(dir, { recursive: true, force: true });
});

console.log(`\n${passed} passed\nALL OK`);
