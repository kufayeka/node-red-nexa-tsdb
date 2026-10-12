'use strict';
// Sparkplug B payloads (the protobuf of the spec, org.eclipse.tahu.protobuf.Payload), read and written by hand: no dependency, and only what
// a historian needs. Read: timestamp, seq, and per metric its name, alias, timestamp, datatype, is_null, is_historical and value
// (numbers, booleans, text; a DataSet, a Template, Bytes or a File is reported with value undefined). Written: a payload of simple
// metrics (the rebirth request, and the tests' edge).
//
//   decode(buffer) -> { timestamp, seq, metrics: [{ name, alias, timestamp, datatype, isNull, isHistorical, value }] }
//   encode({ timestamp, seq, metrics: [{ name, alias, timestamp, datatype, value }] }) -> Buffer
//   topic(text) -> { group, type, edge, device } | null       spBv1.0/<group>/<NBIRTH|NDATA|NDEATH|DBIRTH|DDATA|DDEATH|NCMD|DCMD>/<edge>[/<device>]
const T = { Int8: 1, Int16: 2, Int32: 3, Int64: 4, UInt8: 5, UInt16: 6, UInt32: 7, UInt64: 8, Float: 9, Double: 10, Boolean: 11, String: 12, DateTime: 13, Text: 14, UUID: 15, DataSet: 16, Bytes: 17, File: 18, Template: 19 };
const TWO32 = 4294967296;

class Reader {
    constructor(buf) { this.b = buf; this.p = 0; }
    get end() { return this.p >= this.b.length; }
    // a varint as { lo, hi } (32 bits each, unsigned): a uint64 does not fit a double exactly past 2^53
    varint64() {
        let lo = 0, hi = 0, shift = 0, byte;
        do {
            if (this.p >= this.b.length) throw new Error('a varint runs past the end');
            byte = this.b[this.p++];
            if (shift < 28) lo |= (byte & 0x7f) << shift;
            else if (shift === 28) { lo |= (byte & 0x0f) << 28; hi |= (byte & 0x7f) >>> 4; }
            else hi |= (byte & 0x7f) << (shift - 32 + 0);
            shift += 7;
        } while (byte & 0x80 && shift < 70);
        return { lo: lo >>> 0, hi: hi >>> 0 };
    }
    varint() { const v = this.varint64(); return v.hi * TWO32 + v.lo; }
    bytes() { const n = this.varint(); const s = this.b.subarray(this.p, this.p + n); if (s.length !== n) throw new Error('a field runs past the end'); this.p += n; return s; }
    skip(wire) {
        if (wire === 0) this.varint64();
        else if (wire === 1) this.p += 8;
        else if (wire === 2) this.bytes();
        else if (wire === 5) this.p += 4;
        else throw new Error('wire type ' + wire + ' is not read');
    }
}

// the varint of a uint64 field as the number of a signed type (two's complement), or unsigned
function int64Of(v, signed) {
    if (signed && v.hi & 0x80000000) return -((~v.hi >>> 0) * TWO32 + ((~v.lo >>> 0) + 1));
    return v.hi * TWO32 + v.lo;
}

function decodeMetric(r) {
    const m = { name: undefined, alias: undefined, timestamp: undefined, datatype: 0, isNull: false, isHistorical: false, value: undefined };
    let i32, i64, f, d, bool, str;
    while (!r.end) {
        const key = r.varint(), field = Math.floor(key / 8), wire = key & 7;
        switch (field) {
            case 1: m.name = r.bytes().toString('utf8'); break;
            case 2: m.alias = r.varint(); break;
            case 3: m.timestamp = r.varint(); break;
            case 4: m.datatype = r.varint(); break;
            case 5: m.isHistorical = r.varint() !== 0; break;
            case 7: m.isNull = r.varint() !== 0; break;
            case 10: i32 = r.varint64().lo; break;
            case 11: i64 = r.varint64(); break;
            case 12: f = r.b.readFloatLE(r.p); r.p += 4; break;
            case 13: d = r.b.readDoubleLE(r.p); r.p += 8; break;
            case 14: bool = r.varint() !== 0; break;
            case 15: str = r.bytes().toString('utf8'); break;
            default: r.skip(wire);
        }
    }
    if (m.isNull) { m.value = null; return m; }
    switch (m.datatype) {
        case T.Int8: m.value = i32 === undefined ? undefined : (i32 << 24) >> 24; break;
        case T.Int16: m.value = i32 === undefined ? undefined : (i32 << 16) >> 16; break;
        case T.Int32: m.value = i32 === undefined ? undefined : i32 | 0; break;
        case T.UInt8: case T.UInt16: case T.UInt32: m.value = i32 === undefined ? (i64 ? int64Of(i64, false) : undefined) : i32 >>> 0; break;
        case T.Int64: m.value = i64 === undefined ? undefined : int64Of(i64, true); break;
        case T.UInt64: case T.DateTime: m.value = i64 === undefined ? undefined : int64Of(i64, false); break;
        case T.Float: m.value = f; break;
        case T.Double: m.value = d; break;
        case T.Boolean: m.value = bool; break;
        case T.String: case T.Text: case T.UUID: m.value = str; break;
        default: m.value = undefined;     // a DataSet, Bytes, a File, a Template: not a historian value
    }
    return m;
}

function decode(buf) {
    const r = new Reader(Buffer.isBuffer(buf) ? buf : Buffer.from(buf));
    const out = { timestamp: undefined, seq: undefined, metrics: [] };
    while (!r.end) {
        const key = r.varint(), field = Math.floor(key / 8), wire = key & 7;
        if (field === 1) out.timestamp = r.varint();
        else if (field === 2) out.metrics.push(decodeMetric(new Reader(r.bytes())));
        else if (field === 3) out.seq = r.varint();
        else r.skip(wire);
    }
    return out;
}

// ---- writing ----------------------------------------------------------------------------------------------------------------
function varintBytes(n) {
    const out = [];
    let lo = n % TWO32 >>> 0, hi = Math.floor(n / TWO32) >>> 0;
    if (n < 0) { const a = -n; lo = ((~(a % TWO32 >>> 0)) + 1) >>> 0; hi = (~Math.floor(a / TWO32) + (lo === 0 ? 1 : 0)) >>> 0; }
    while (hi > 0 || lo > 0x7f) {
        out.push((lo & 0x7f) | 0x80);
        lo = ((lo >>> 7) | (hi << 25)) >>> 0;
        hi = hi >>> 7;
    }
    out.push(lo);
    return out;
}
const keyBytes = (field, wire) => varintBytes(field * 8 + wire);
const lenField = (field, bytes) => keyBytes(field, 2).concat(varintBytes(bytes.length), Array.from(bytes));

function encodeMetric(m) {
    let o = [];
    if (m.name !== undefined) o = o.concat(lenField(1, Buffer.from(String(m.name), 'utf8')));
    if (m.alias !== undefined) o = o.concat(keyBytes(2, 0), varintBytes(m.alias));
    if (m.timestamp !== undefined) o = o.concat(keyBytes(3, 0), varintBytes(m.timestamp));
    const dt = m.datatype || (typeof m.value === 'boolean' ? T.Boolean : typeof m.value === 'string' ? T.String : T.Double);
    o = o.concat(keyBytes(4, 0), varintBytes(dt));
    if (m.value === null || m.value === undefined) return o.concat(keyBytes(7, 0), [1]);
    switch (dt) {
        case T.Int8: case T.Int16: case T.Int32: case T.UInt8: case T.UInt16: case T.UInt32: o = o.concat(keyBytes(10, 0), varintBytes(m.value >>> 0)); break;
        case T.Int64: case T.UInt64: case T.DateTime: o = o.concat(keyBytes(11, 0), varintBytes(m.value)); break;
        case T.Float: { const b = Buffer.alloc(4); b.writeFloatLE(m.value); o = o.concat(keyBytes(12, 5), Array.from(b)); break; }
        case T.Double: { const b = Buffer.alloc(8); b.writeDoubleLE(m.value); o = o.concat(keyBytes(13, 1), Array.from(b)); break; }
        case T.Boolean: o = o.concat(keyBytes(14, 0), [m.value ? 1 : 0]); break;
        default: o = o.concat(lenField(15, Buffer.from(String(m.value), 'utf8')));
    }
    return o;
}

function encode(p) {
    let o = [];
    if (p.timestamp !== undefined) o = o.concat(keyBytes(1, 0), varintBytes(p.timestamp));
    (p.metrics || []).forEach((m) => { o = o.concat(lenField(2, encodeMetric(m))); });
    if (p.seq !== undefined) o = o.concat(keyBytes(3, 0), varintBytes(p.seq));
    return Buffer.from(o);
}

const TYPES = { NBIRTH: 1, NDATA: 1, NDEATH: 1, DBIRTH: 1, DDATA: 1, DDEATH: 1, NCMD: 1, DCMD: 1 };
function topic(text) {
    const l = String(text).split('/');
    if (l[0] !== 'spBv1.0' || l.length < 4 || !TYPES[l[2]]) return null;
    return { group: l[1], type: l[2], edge: l[3], device: l.length > 4 ? l.slice(4).join('/') : null };
}

module.exports = { decode, encode, topic, T };
