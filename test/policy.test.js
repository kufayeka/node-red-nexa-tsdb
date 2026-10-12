'use strict';
// The rules of the historian service (lib/policy.js): the first match wins; none and no match are not stored; changes only; deadband;
// minInterval holds the latest change and writes it when the interval is over; maxInterval writes the last value again, but not for a
// device that went offline; a rule that is wrong says where and what; the engine's policy keeps the order of the stored kinds.
const assert = require('assert');
const { compileRules, policyOf, Gate } = require('../lib/policy');

let passed = 0;
function ok(label, fn) { fn(); passed++; console.log('✔ ' + label); }
const S = 1000;

ok('the first match wins; "none" and a tag no rule matches are not stored', () => {
    const c = compileRules([
        { match: 'Plant1/+/Press1/#', store: 'disk', keep: '5y' },
        { match: 'Plant1/+/+/debug/#', store: 'none' },
        { match: 'Plant1/#', store: 'ram', keep: '1h', max: 1000 }
    ]);
    assert.deepStrictEqual(c.errors, []);
    const g = new Gate(c);
    assert.strictEqual(g.offer('Plant1/E1/Press1/debug/x', 1, 5), true, 'the disk rule comes first');
    assert.strictEqual(g.offer('Plant1/E1/Press2/debug/x', 1, 5), false, 'none');
    assert.strictEqual(g.offer('Plant1/E1/Press2/Temp', 1, 5), true, 'ram');
    assert.strictEqual(g.offer('Plant2/E1/X/Temp', 1, 5), false, 'no rule: not stored');
    assert.deepStrictEqual(policyOf(c.rules), [{ pattern: 'Plant1/+/Press1/#', store: 'disk', keep: (5 * 365 * 86400000) + 'ms' }, { pattern: 'Plant1/#', store: 'ram', keep: '3600000ms', max: 1000 }], 'none is not the engine\'s');
});

ok('changes only; a deadband on numbers; time order', () => {
    const g = new Gate(compileRules([{ match: '#', deadband: 0.5 }]));
    const w = [[1, 10], [2, 10], [3, 10.4], [4, 10.6], [5, 10.2], [6, 'x'], [6, 'y'], [3, 99]].map(([t, v]) => g.offer('a/b', t * S, v));
    assert.deepStrictEqual(w, [true, false, false, true, false, true, false, false], 'equal: no; under the deadband: no; text: any change; older than the last stored: no');
    const g2 = new Gate(compileRules([{ match: '#' }]));
    assert.deepStrictEqual([true, true, false].map((_, i) => g2.offer('t', (i + 1) * S, [true, false, false][i])), [true, true, false], 'a boolean: every change');
});

ok('minInterval: at most one a period; the latest change of a fast run is written when the period is over (never lost)', () => {
    const g = new Gate(compileRules([{ match: '#', minInterval: '10s' }]));
    assert.strictEqual(g.offer('m', 0, 1), true);
    assert.strictEqual(g.offer('m', 2 * S, 2), false);
    assert.strictEqual(g.offer('m', 4 * S, 3), false);
    assert.deepStrictEqual(g.due(9 * S), [], 'not yet');
    assert.deepStrictEqual(g.due(10 * S), [['m', 4 * S, 3]], 'the latest held one, at its own time');
    assert.strictEqual(g.offer('m', 21 * S, 4), true);
    assert.strictEqual(g.offer('m', 22 * S, 4), false, 'the same value: nothing held');
    assert.deepStrictEqual(g.due(40 * S), []);
});

ok('maxInterval: the last value again when nothing was stored for that long; not for an offline device; it comes back with a value', () => {
    const g = new Gate(compileRules([{ match: 'P/E/+/#', maxInterval: '1m', deadband: 1 }]));
    assert.strictEqual(g.offer('P/E/D1/x', 0, 5), true);
    assert.strictEqual(g.offer('P/E/D1/x', 10 * S, 5.5), false, 'inside the deadband');
    assert.deepStrictEqual(g.due(59 * S), []);
    assert.deepStrictEqual(g.due(60 * S), [['P/E/D1/x', 60 * S, 5.5]], 'the real last value, not the last stored one');
    assert.deepStrictEqual(g.due(90 * S), []);
    g.offline('P/E/D1');
    assert.deepStrictEqual(g.due(200 * S), [], 'offline: nothing invented');
    assert.strictEqual(g.offer('P/E/D1/x', 210 * S, 9), true);
    assert.deepStrictEqual(g.due(270 * S), [['P/E/D1/x', 270 * S, 9]], 'back online');
});

ok('new rules decide every tag again, keeping what is stored (no rewrite)', () => {
    const g = new Gate(compileRules([{ match: 'a/#' }]));
    assert.ok(g.offer('a/x', 1, 1) && !g.offer('b/x', 1, 1));
    g.setRules(compileRules([{ match: 'b/#' }]));
    assert.ok(!g.offer('a/x', 2, 2) && g.offer('b/x', 2, 2));
    g.setRules(compileRules([{ match: '#' }]));
    assert.strictEqual(g.offer('a/x', 3, 1), false, 'the last stored value of a/x is still 1');
});

ok('a wrong rule says where and what', () => {
    const e = compileRules([{ match: '' }, { match: 'a/#/b' }, { match: 'x', store: 'tape' }, { match: 'x', keep: 'ever' }, { match: 'x', deadband: '1' }, { match: 'x', store: 'ram', raw: '1d' }, { match: 'x', store: 'disk', max: 500 }, { match: 'x', tag: 1 }, 'x']).errors;
    const at = e.map((x) => x.at + ': ' + x.message);
    [/rules\[0\]: "match"/, /rules\[1\]: match: "#" must be the last level/, /rules\[2\]: store is/, /rules\[3\]: keep: "ever" is not a duration/, /rules\[4\]: deadband is a number/, /rules\[5\]: raw is for disk/,
        /rules\[6\]: max is for ram/, /rules\[7\]: "tag" is not a setting/, /rules\[8\]: a rule is an object/].forEach((re) => assert.ok(at.some((x) => re.test(x)), re + ' in ' + JSON.stringify(at)));
    assert.deepStrictEqual(compileRules('x').errors, [{ at: 'rules', message: 'a list of rules' }]);
});

console.log(`\n${passed} passed\nALL OK`);
