'use strict';
// The rules of the historian service: which Sparkplug tags are stored and how. Pure (no MQTT, no engine): lib/listener.js offers every
// value it reads, this says what is written.
//
//   const p = compileRules(rules)  -> { rules, errors: [{ at, message }] }
//   rules: [{ match, store: "disk" | "ram" | "none", keep, raw, max, deadband, minInterval, maxInterval }]   (the first match wins)
//     match        a tag pattern over group/edge/device/metric: "+" one level, "#" the rest, "!name" all but that level (lib/query.js)
//     store        disk (kept), ram (a ring in memory, gone on a restart), none (not stored); a tag no rule matches is not stored
//     keep, raw    disk: how long the tag is kept / its raw points (empty: for ever / the default); ram: how long, max points
//     deadband     a number is stored when it moved at least this much from the last stored value; empty: every change
//     minInterval  at most one point per this time (the latest change of a faster run is written when the interval is over: never lost)
//     maxInterval  the last value is written again when nothing was stored for this long (a live tag; a device that went offline is not)
//   policyOf(rules)  -> the engine's opts.policy (the stored kinds, in order)
//
//   const gate = new Gate(compiled)       gate.offer(tag, ts, value) -> true when it is to be written; gate.due(now) -> [[tag, ts, value]]
//   gate.offline(prefix)                   the tags under a device / an edge that died: no maxInterval rewrites until they come back
// A value equal to the last stored one is not stored (report by exception: every CHANGE, not every write).
const { globRe, parseDuration } = require('./query');

const STORES = { disk: 1, ram: 1, none: 1 };
const KEYS = { match: 1, store: 1, keep: 1, raw: 1, max: 1, deadband: 1, minInterval: 1, maxInterval: 1, note: 1 };

function compileRules(list) {
    const errors = [], rules = [];
    if (!Array.isArray(list)) return { rules, errors: [{ at: 'rules', message: 'a list of rules' }] };
    list.forEach((r, i) => {
        const at = 'rules[' + i + ']';
        const bad = (m) => errors.push({ at, message: m });
        if (!r || typeof r !== 'object' || Array.isArray(r)) { bad('a rule is an object'); return; }
        Object.keys(r).forEach((k) => { if (!KEYS[k]) bad('"' + k + '" is not a setting of a rule (' + Object.keys(KEYS).join(', ') + ')'); });
        if (typeof r.match !== 'string' || !r.match.trim()) { bad('"match" is the tag pattern, e.g. "Plant1/+/Press1/#"'); return; }
        let re;
        try { re = globRe(r.match.trim()); } catch (e) { bad('match: ' + e.message); return; }
        const store = r.store === undefined ? 'disk' : r.store;
        if (!STORES[store]) { bad('store is "disk", "ram" or "none"'); return; }
        const dur = (k) => {
            if (r[k] === undefined || r[k] === null || r[k] === '') return undefined;
            try { const v = parseDuration(r[k]); if (!(v >= 0)) throw new Error('not a duration'); return v; } catch (e) { bad(k + ': "' + r[k] + '" is not a duration (10s, 5m, 1h, 90d, 5y)'); return undefined; }
        };
        const out = { match: r.match.trim(), re, store, keep: dur('keep'), raw: dur('raw'), minInterval: dur('minInterval'), maxInterval: dur('maxInterval') };
        if (r.deadband !== undefined && r.deadband !== null && r.deadband !== '') {
            if (typeof r.deadband !== 'number' || !(r.deadband >= 0)) bad('deadband is a number (0 or more)'); else out.deadband = r.deadband;
        }
        if (r.max !== undefined) { if (!Number.isInteger(r.max) || r.max < 100) bad('max is a whole number of points (100 or more)'); else out.max = r.max; }
        if (store === 'ram' && out.raw !== undefined) bad('raw is for disk; a ram rule has keep and max');
        if (store === 'disk' && out.max !== undefined) bad('max is for ram; a disk rule has keep and raw');
        if (store === 'ram' && out.keep === undefined) out.keep = 60000;
        rules.push(out);
    });
    return { rules, errors };
}

/** The engine's ordered policy (lib/engine.js opts.policy): the kinds it stores, with their keep. */
function policyOf(rules) {
    return rules.filter((r) => r.store !== 'none').map((r) => {
        const p = { pattern: r.match, store: r.store };
        if (r.keep !== undefined) p.keep = r.keep + 'ms';
        if (r.raw !== undefined) p.raw = r.raw + 'ms';
        if (r.max !== undefined) p.max = r.max;
        return p;
    });
}

class Gate {
    constructor(compiled) { this.tags = new Map(); this.setRules(compiled); }

    /** New rules: every tag is decided again (its last stored value is kept: no rewrite of what is already stored). */
    setRules(compiled) {
        this.rules = (compiled && compiled.rules) || [];
        this.tags.forEach((s, name) => { s.rule = this._ruleOf(name); });
    }

    _ruleOf(name) {
        for (const r of this.rules) if (r.re.test(name)) return r.store === 'none' ? null : r;
        return null;
    }

    _state(name) {
        let s = this.tags.get(name);
        if (!s) { s = { rule: this._ruleOf(name), lastTs: -Infinity, last: undefined, storedTs: -Infinity, stored: undefined, offline: false }; this.tags.set(name, s); }
        return s;
    }

    /** True when (tag, ts, value) is to be written now. */
    offer(name, ts, value) {
        const s = this._state(name);
        if (value === null || value === undefined) return false;
        s.offline = false;
        if (ts >= s.lastTs) { s.lastTs = ts; s.last = value; }
        const r = s.rule;
        if (!r) return false;
        if (ts <= s.storedTs) return false;                       // the engine keeps a tag in time order
        if (s.stored !== undefined) {
            if (value === s.stored) return false;                 // not a change
            if (r.deadband !== undefined && typeof value === 'number' && typeof s.stored === 'number' && Math.abs(value - s.stored) < r.deadband) return false;
            // too soon: the latest one waits, and is written when the interval is over (due), unless a later change comes first
            if (r.minInterval !== undefined && ts - s.storedTs < r.minInterval) { s.pending = [ts, value]; return false; }
        }
        s.stored = value; s.storedTs = ts; s.pending = null;
        return true;
    }

    /** What is due now: a change held back by minInterval whose interval is over; a maxInterval rewrite (nothing stored for that long, not offline). */
    due(now) {
        const out = [];
        this.tags.forEach((s, name) => {
            const r = s.rule;
            if (!r) return;
            if (s.pending && now - s.storedTs >= r.minInterval) {
                const [ts, v] = s.pending;
                s.pending = null;
                if (v !== s.stored) { s.stored = v; s.storedTs = ts; out.push([name, ts, v]); }
                return;
            }
            if (r.maxInterval === undefined || s.offline || s.last === undefined || s.storedTs === -Infinity) return;
            if (now - s.storedTs < r.maxInterval || now <= s.storedTs) return;
            s.stored = s.last; s.storedTs = now;
            out.push([name, now, s.last]);
        });
        return out;
    }

    offline(prefix) {
        const p = prefix.endsWith('/') ? prefix : prefix + '/';
        this.tags.forEach((s, name) => { if (name.startsWith(p)) s.offline = true; });
    }
}

module.exports = { compileRules, policyOf, Gate };
