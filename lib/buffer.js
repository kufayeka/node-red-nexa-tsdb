'use strict';
// The client's buffer on disk (store and forward): points written while the historian service is not reachable are kept here and
// sent when it is back, in the order they were written. One file a client: frames of lib/wire.js, each one self-describing (its own
// tag names in `defs`, ids 0..k of that frame only), so a buffer left by a Node-RED that stopped is read by the next one.
//
//   const buf = new DiskBuffer(file, { maxBytes })
//   buf.append(batch)        a batch with frame-local ids and defs -> false when the buffer is full (maxBytes)
//   buf.next(maxBytes)       the frames after the read cursor: [{ end, batch }] (the cursor moves past them)
//   buf.ack(end)             the service has the points up to `end`: they are done (the position is kept in <file>.pos)
//   buf.rewind()             the connection went: what was read and not acknowledged is read again
//   buf.clearIfDone()        everything acknowledged: the file is emptied (true)
//   buf.points, buf.bytes    what is waiting
const fs = require('fs');
const path = require('path');
const wire = require('./wire');

class DiskBuffer {
    constructor(file, o) {
        this.file = file;
        this.posFile = file + '.pos';
        this.maxBytes = (o && o.maxBytes) || 512 * 1024 * 1024;
        fs.mkdirSync(path.dirname(file), { recursive: true });
        // r+, not a+: Windows refuses ftruncate on a file opened for append (every write gives its own position anyway)
        fs.closeSync(fs.openSync(file, 'a'));
        this.fd = fs.openSync(file, 'r+');
        this.size = fs.fstatSync(this.fd).size;
        let pos = 0;
        try { pos = Number(fs.readFileSync(this.posFile, 'utf8')) || 0; } catch (e) { pos = 0; }
        this.pos = Math.min(Math.max(0, pos), this.size);
        this.cursor = this.pos;
        this.points = 0;
        this.dirty = false;
        this.posDirty = false;
        // what an earlier run left: counted (a frame cut by a crash at the end is dropped)
        this._scan();
        this.timer = setInterval(() => this.sync(), 1000);
        if (this.timer.unref) this.timer.unref();
    }

    _scan() {
        let at = this.pos;
        const head = Buffer.alloc(9);
        while (at + 9 <= this.size) {
            fs.readSync(this.fd, head, 0, 9, at);
            const len = head.readUInt32LE(0);
            if (len < 1 || at + 4 + len > this.size) break;
            if (head[4] === wire.BATCH_FRAME) this.points += head.readUInt32LE(5);
            at += 4 + len;
        }
        if (at < this.size) { fs.ftruncateSync(this.fd, at); this.size = at; }
    }

    get bytes() { return this.size - this.pos; }
    get empty() { return this.pos >= this.size; }
    get pendingRead() { return this.cursor < this.size; }

    append(batch) {
        if (!batch.n) return true;
        if (this.size - this.pos >= this.maxBytes) return false;
        const f = wire.encodeBatch(batch);
        fs.writeSync(this.fd, f, 0, f.length, this.size);
        this.size += f.length;
        this.points += batch.n;
        this.dirty = true;
        return true;
    }

    next(maxBytes) {
        const out = [];
        let budget = maxBytes || 4 * 1024 * 1024;
        const head = Buffer.alloc(4);
        while (this.cursor + 4 <= this.size && budget > 0) {
            fs.readSync(this.fd, head, 0, 4, this.cursor);
            const len = head.readUInt32LE(0);
            const body = Buffer.allocUnsafe(len);
            fs.readSync(this.fd, body, 0, len, this.cursor + 4);
            this.cursor += 4 + len;
            budget -= 4 + len;
            if (body[0] === wire.BATCH_FRAME) out.push({ end: this.cursor, batch: wire.decodeBatch(body.subarray(1)) });
        }
        return out;
    }

    ack(end, n) {
        if (end <= this.pos) return;
        this.pos = end;
        this.points = Math.max(0, this.points - (n || 0));
        this.posDirty = true;
    }

    rewind() { this.cursor = this.pos; }

    clearIfDone() {
        if (this.pos < this.size || this.cursor < this.size) return false;
        fs.ftruncateSync(this.fd, 0);
        this.size = 0; this.pos = 0; this.cursor = 0; this.points = 0;
        this.posDirty = true;
        this.sync();
        return true;
    }

    /** To the disk (every second, and on close): the points, then the position. */
    sync() {
        if (this.closed) return;
        if (this.dirty) { try { fs.fdatasyncSync(this.fd); } catch (e) { /* a disk without it */ } this.dirty = false; }
        if (this.posDirty) {
            // written in place, not renamed (Windows refuses a rename over a file a scanner holds); a torn number reads as 0:
            // the frames are sent again and the service replaces the same points with the same values
            try { fs.writeFileSync(this.posFile, String(this.pos)); this.posDirty = false; } catch (e) { /* next second */ }
        }
    }

    close() {
        if (this.closed) return;
        this.sync();
        this.closed = true;
        clearInterval(this.timer);
        fs.closeSync(this.fd);
    }
}

module.exports = { DiskBuffer };
