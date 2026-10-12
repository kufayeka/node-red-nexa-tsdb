'use strict';
// The wire format between the historian service (lib/service.js) and its clients (lib/remote.js): frames on one TCP connection.
//
//   frame = u32 LE length of what follows | u8 kind | body
//   kind 1  JSON (utf8)           hello, call, reply, ack, stats, ready, down, warn
//   kind 2  a batch of points     u32 n | u32 head length | head JSON { defs: [[id, name]], strs: [text] } | ts f64[n] | vals f64[n] | ids u32[n] | kinds u8[n]
//
// A tag name crosses once per connection ([id, name] in defs); after that only its number. kinds: 0 number, 1 boolean (vals 0/1), 2 text (strs, in order).
const JSON_FRAME = 1, BATCH_FRAME = 2;
const MAX_FRAME = 256 * 1024 * 1024;

// typed arrays (a query answer may hold them) go as plain arrays
const replacer = (k, v) => (ArrayBuffer.isView(v) && !(v instanceof DataView) ? Array.from(v) : v);

function encodeJson(obj) {
    const body = Buffer.from(JSON.stringify(obj, replacer), 'utf8');
    const f = Buffer.allocUnsafe(5 + body.length);
    f.writeUInt32LE(1 + body.length, 0);
    f[4] = JSON_FRAME;
    body.copy(f, 5);
    return f;
}

function encodeBatch(b) {
    const n = b.n;
    const head = Buffer.from(JSON.stringify({ defs: b.defs || [], strs: b.strs || [] }), 'utf8');
    const size = 1 + 4 + 4 + head.length + n * 8 + n * 8 + n * 4 + n;
    const f = Buffer.allocUnsafe(4 + size);
    let o = 0;
    f.writeUInt32LE(size, o); o += 4;
    f[o++] = BATCH_FRAME;
    f.writeUInt32LE(n, o); o += 4;
    f.writeUInt32LE(head.length, o); o += 4;
    head.copy(f, o); o += head.length;
    o += Buffer.from(b.ts.buffer, b.ts.byteOffset, n * 8).copy(f, o);
    o += Buffer.from(b.vals.buffer, b.vals.byteOffset, n * 8).copy(f, o);
    o += Buffer.from(b.ids.buffer, b.ids.byteOffset, n * 4).copy(f, o);
    Buffer.from(b.kinds.buffer, b.kinds.byteOffset, n).copy(f, o);
    return f;
}

// copied into fresh (aligned) typed arrays: a frame's offset in the socket buffer can be anything
function decodeBatch(body) {
    let o = 0;
    const n = body.readUInt32LE(o); o += 4;
    const hl = body.readUInt32LE(o); o += 4;
    const head = JSON.parse(body.toString('utf8', o, o + hl)); o += hl;
    const take = (Ctor, bytes) => { const a = new Ctor(n); Buffer.from(a.buffer).set(body.subarray(o, o + n * bytes)); o += n * bytes; return a; };
    const ts = take(Float64Array, 8), vals = take(Float64Array, 8), ids = take(Uint32Array, 4), kinds = take(Uint8Array, 1);
    return { n, defs: head.defs || [], strs: head.strs || [], ts, vals, ids, kinds };
}

/** Bytes in, frames out: onFrame(kind, body) for each whole frame; a frame bigger than MAX_FRAME is an error (the connection is wrong). */
class FrameReader {
    constructor(onFrame) { this.onFrame = onFrame; this.buf = Buffer.alloc(0); }
    push(chunk) {
        this.buf = this.buf.length ? Buffer.concat([this.buf, chunk]) : chunk;
        while (this.buf.length >= 4) {
            const len = this.buf.readUInt32LE(0);
            if (len < 1 || len > MAX_FRAME) throw new Error('a frame of ' + len + ' bytes: not the historian protocol');
            if (this.buf.length < 4 + len) return;
            const kind = this.buf[4], body = this.buf.subarray(5, 4 + len);
            this.buf = this.buf.subarray(4 + len);
            this.onFrame(kind, body);
        }
    }
}

const parseJson = (body) => JSON.parse(body.toString('utf8'));

module.exports = { JSON_FRAME, BATCH_FRAME, encodeJson, encodeBatch, decodeBatch, parseJson, FrameReader, PROTOCOL: 1 };
