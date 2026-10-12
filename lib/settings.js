'use strict';
// The settings of the historian service (<home>/historian.json), pure: their shape, the check (what is wrong and where), the older
// shape brought up, what the engine takes, and what a change touches. The service (lib/service.js) reads and writes the file.
//
// {
//   "version": 2,
//   "dir": "<the folder of the data>",                                     (set once; not changed from here)
//   "durability": { "writeEveryMs": 1000, "fsync": true, "checkpointMs": 60000 },
//   "retention":  { "rawDays": 30, "indexDays": 365 },                     (the defaults; a rule's keep / raw comes first)
//   "sparkplug":  { "enabled": false, "url": "mqtt://localhost:1883", "username": "", "password": "", "groups": ["+"], "rebirth": true },
//   "rules":      [ { "match": "Plant1/+/Press1/#", "store": "disk", "keep": "5y", "deadband": 0.5 }, ... ]   (lib/policy.js)
// }
//
//   normalize(raw)           -> { settings, errors: [{ at, message }] }   (missing parts get their defaults)
//   fromOld({ dir, opts })   -> the version 1 file (a database node's options) as version 2: its RAM and disk patterns become rules
//   engineOpts(s)            -> the options of lib/client.js / lib/engine.js
//   publicView(s)            -> for a download: the password is never in it
//   withSecrets(next, cur)   -> an upload without a password keeps the one there is
//   changes(a, b)            -> { engine, sparkplug, rules }: what must start again
const { compileRules, policyOf } = require('./policy');

const DEFAULTS = {
    durability: { writeEveryMs: 1000, fsync: true, checkpointMs: 60000 },
    retention: { rawDays: 30, indexDays: 365 },
    sparkplug: { enabled: false, url: 'mqtt://localhost:1883', username: '', password: '', groups: ['+'], rebirth: true }
};
const TOP = ['version', 'dir', 'durability', 'retention', 'sparkplug', 'rules'];
const clone = (v) => JSON.parse(JSON.stringify(v));
const isObj = (v) => v !== null && typeof v === 'object' && !Array.isArray(v);
const stable = (v) => (Array.isArray(v) ? '[' + v.map(stable).join(',') + ']' : isObj(v) ? '{' + Object.keys(v).sort().filter((k) => v[k] !== undefined).map((k) => JSON.stringify(k) + ':' + stable(v[k])).join(',') + '}' : JSON.stringify(v));

function normalize(raw) {
    const errors = [];
    const bad = (at, message) => errors.push({ at, message });
    if (!isObj(raw)) return { settings: null, errors: [{ at: '', message: 'the settings are a JSON object' }] };
    Object.keys(raw).forEach((k) => { if (TOP.indexOf(k) < 0) bad(k, 'not a setting (' + TOP.join(', ') + ')'); });
    const s = { version: 2, dir: typeof raw.dir === 'string' ? raw.dir : '' };
    for (const part of ['durability', 'retention', 'sparkplug']) {
        const given = raw[part] === undefined ? {} : raw[part];
        if (!isObj(given)) { bad(part, 'an object'); s[part] = clone(DEFAULTS[part]); continue; }
        Object.keys(given).forEach((k) => { if (!(k in DEFAULTS[part])) bad(part + '.' + k, 'not a setting (' + Object.keys(DEFAULTS[part]).join(', ') + ')'); });
        s[part] = Object.assign(clone(DEFAULTS[part]), given);
    }
    const num = (at, v, min) => { if (typeof v !== 'number' || !(v >= min)) bad(at, 'a number, ' + min + ' or more'); };
    num('durability.writeEveryMs', s.durability.writeEveryMs, 10);
    num('durability.checkpointMs', s.durability.checkpointMs, 1000);
    if (typeof s.durability.fsync !== 'boolean') bad('durability.fsync', 'true or false');
    num('retention.rawDays', s.retention.rawDays, 1);
    num('retention.indexDays', s.retention.indexDays, 1);
    const sp = s.sparkplug;
    if (typeof sp.enabled !== 'boolean') bad('sparkplug.enabled', 'true or false');
    if (typeof sp.url !== 'string' || !/^(mqtts?|wss?|tcp|ssl):\/\/./.test(sp.url)) bad('sparkplug.url', 'the broker, e.g. "mqtt://localhost:1883"');
    if (!Array.isArray(sp.groups) || !sp.groups.length || sp.groups.some((g) => typeof g !== 'string' || !g || /[#/]/.test(g))) bad('sparkplug.groups', 'a list of group ids (or "+" for all), e.g. ["Plant1"]');
    if (typeof sp.rebirth !== 'boolean') bad('sparkplug.rebirth', 'true or false');
    for (const k of ['username', 'password']) if (typeof sp[k] !== 'string') bad('sparkplug.' + k, 'text');
    // MQTT has no password without a user name: the broker would never answer (no error, a timeout), so it is said here
    if (sp.password && !sp.username) bad('sparkplug.password', 'a password needs a username');
    s.rules = raw.rules === undefined ? [] : raw.rules;
    const c = compileRules(s.rules);
    c.errors.forEach((e) => errors.push(e));
    return { settings: s, errors };
}

/** Version 1 ({ dir, opts } from a database node): its options become version 2; RAM patterns first, as the engine read them. */
function fromOld(old) {
    const o = (old && old.opts) || {};
    const rules = [];
    const glob = (p) => p || '*';
    (o.ram || []).concat((o.rules || []).filter((r) => r && (r.store === 'memory' || r.store === 'ram'))).forEach((r) => {
        if (!r || !r.pattern) return;
        const x = { match: glob(r.pattern), store: 'ram' };
        if (r.keep) x.keep = String(r.keep);
        if (r.max) x.max = Math.max(100, Math.round(r.max));
        rules.push(x);
    });
    (o.rules || []).filter((r) => r && r.pattern && r.store !== 'memory' && r.store !== 'ram').forEach((r) => {
        const x = { match: glob(r.pattern), store: 'disk' };
        if (r.keep) x.keep = String(r.keep);
        if (r.raw) x.raw = String(r.raw);
        rules.push(x);
    });
    const s = {
        version: 2,
        dir: (old && old.dir) || '',
        durability: { writeEveryMs: o.walFlushMs || 1000, fsync: o.walSync !== false, checkpointMs: o.checkpointMs || 60000 },
        retention: { rawDays: o.rawDays || 30, indexDays: o.indexDays || 365 },
        sparkplug: clone(DEFAULTS.sparkplug),
        rules
    };
    // patterns of an older version written by hand may not pass: they are kept out, the rest is used
    const n = normalize(s);
    if (n.errors.length) { const okRules = []; s.rules.forEach((r) => { if (!compileRules([r]).errors.length) okRules.push(r); }); s.rules = okRules; }
    return s;
}

function engineOpts(s) {
    return {
        walFlushMs: s.durability.writeEveryMs, walSync: s.durability.fsync, checkpointMs: s.durability.checkpointMs,
        rawDays: s.retention.rawDays, indexDays: s.retention.indexDays,
        // the stored kinds of the rules, in order (a tag written by a client that no rule names: on disk, the defaults)
        policy: policyOf(compileRules(s.rules).rules)
    };
}

function publicView(s) {
    const v = clone(s);
    v.sparkplug.password = '';
    return v;
}

function withSecrets(next, cur) {
    if (next && isObj(next.sparkplug) && !next.sparkplug.password && cur && cur.sparkplug && cur.sparkplug.password) next.sparkplug.password = cur.sparkplug.password;
    return next;
}

function changes(a, b) {
    return {
        engine: stable(engineOpts(a)) !== stable(engineOpts(b)),
        sparkplug: stable(a.sparkplug) !== stable(b.sparkplug),
        rules: stable(a.rules) !== stable(b.rules)
    };
}

module.exports = { normalize, fromOld, engineOpts, publicView, withSecrets, changes, DEFAULTS };
