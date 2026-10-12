'use strict';
// The hand-written Sparkplug B reader and writer (lib/spb.js) against the protobufjs codec of @kufayeka/node-red-asset-engine (the edge that
// publishes): every scalar type both ways, signed values in two's complement, a long past 2^32, a null, a type that is not a value, the
// topic of each message type. Skipped (said) when the asset engine is not installed.
const assert = require('assert');
const path = require('path');
const spb = require('../lib/spb');

let passed = 0;
function ok(label, fn) { fn(); passed++; console.log('✔ ' + label); }

let codec = null;
try { codec = require(path.join(__dirname, '..', '..', 'node-red-asset-engine', 'lib', 'sparkplug', 'sparkplugCodec.js')); } catch (e) { codec = null; }

const ROWS = [
    ['i8', 'Int8', -5], ['i16', 'Int16', -30000], ['i32', 'Int32', -2000000000], ['i64', 'Int64', -9007199254740991], ['i64b', 'Int64', 123456789012],
    ['u8', 'UInt8', 250], ['u16', 'UInt16', 65000], ['u32', 'UInt32', 4000000000], ['u64', 'UInt64', 2 ** 40 + 7], ['dt', 'DateTime', 1760000000123],
    ['f', 'Float', 1.5], ['d', 'Double', -1234.5678], ['b', 'Boolean', true], ['bf', 'Boolean', false], ['s', 'String', 'Run ü'], ['t', 'Text', 'long text']
];

ok('the topic of each message type; anything else is not Sparkplug', () => {
    assert.deepStrictEqual(spb.topic('spBv1.0/Plant1/DDATA/Edge1/Press1'), { group: 'Plant1', type: 'DDATA', edge: 'Edge1', device: 'Press1' });
    assert.deepStrictEqual(spb.topic('spBv1.0/Plant1/NBIRTH/Edge1'), { group: 'Plant1', type: 'NBIRTH', edge: 'Edge1', device: null });
    assert.strictEqual(spb.topic('spBv1.0/STATE/host1'), null);
    assert.strictEqual(spb.topic('plant/press1/kWh'), null);
});

ok('our writer, our reader: every scalar type, a null, an alias, the payload timestamp and seq', () => {
    const buf = spb.encode({ timestamp: 1760000000000, seq: 7, metrics: ROWS.map(([name, type, value], i) => ({ name, alias: i + 1, timestamp: 1760000000000 + i, datatype: spb.T[type], value })).concat([{ name: 'gone', datatype: spb.T.Double, value: null }]) });
    const p = spb.decode(buf);
    assert.deepStrictEqual([p.timestamp, p.seq, p.metrics.length], [1760000000000, 7, ROWS.length + 1]);
    ROWS.forEach(([name, type, value], i) => {
        const m = p.metrics[i];
        assert.deepStrictEqual([m.name, m.alias, m.timestamp, m.datatype], [name, i + 1, 1760000000000 + i, spb.T[type]]);
        if (type === 'Float') assert.ok(Math.abs(m.value - value) < 1e-6); else assert.strictEqual(m.value, value, name);
    });
    assert.deepStrictEqual([p.metrics[ROWS.length].isNull, p.metrics[ROWS.length].value], [true, null]);
});

if (codec) {
    ok('the edge\'s codec (protobufjs) writes, our reader reads: the same values', () => {
        const buf = codec.encodePayload({ timestamp: 1760000000000, seq: 3, metrics: ROWS.map(([name, type, value]) => ({ name, type, value, timestamp: 1760000000001 })).concat([{ name: 'n', type: 'Double', isNull: true }, { name: 'raw', type: 'Bytes', value: Buffer.from([1, 2]) }]) });
        const p = spb.decode(buf);
        assert.deepStrictEqual([p.timestamp, p.seq], [1760000000000, 3]);
        ROWS.forEach(([name, type, value], i) => {
            const m = p.metrics[i];
            assert.strictEqual(m.name, name);
            if (type === 'Float') assert.ok(Math.abs(m.value - value) < 1e-6, name); else assert.strictEqual(m.value, value, name + ' (' + type + ')');
        });
        const tail = p.metrics.slice(ROWS.length);
        assert.deepStrictEqual(tail.map((m) => [m.name, m.isNull, m.value]), [['n', true, null], ['raw', false, undefined]], 'a null; bytes are not a historian value');
    });
    ok('our writer writes, the edge\'s codec reads: the rebirth request and simple values', () => {
        const p = codec.decodePayload(spb.encode({ timestamp: 5, metrics: [{ name: 'Node Control/Rebirth', datatype: spb.T.Boolean, value: true }, { name: 'x', datatype: spb.T.Int32, value: -3 }, { name: 'y', datatype: spb.T.Double, value: 2.25 }] }));
        const by = Object.fromEntries(p.metrics.map((m) => [m.name, m.value]));
        assert.deepStrictEqual(by, { 'Node Control/Rebirth': true, x: -3, y: 2.25 });
    });
} else console.log('- the asset engine is not installed: the cross-check with its codec is skipped');

ok('a broken payload is an error, not a hang', () => {
    assert.throws(() => spb.decode(Buffer.from([0x12, 0x50, 0x0a])), /past the end/);
    assert.throws(() => spb.decode(Buffer.from([0x08, 0xff, 0xff])), /past the end/);
});

console.log(`\n${passed} passed\nALL OK`);
