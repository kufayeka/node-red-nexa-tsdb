'use strict';
// The historian service's Sparkplug B listener (a host application that only listens): it subscribes to the groups, keeps what each
// BIRTH says (a metric's alias -> its name), and hands every value on as a tag `group/edge[/device]/metric` with its time.
//
//   const l = new Listener({ url, username, password, clientId, groups: ['Plant1'], rebirth: true }, { onValue(tag, ts, value), onOffline(prefix), log })
//   l.start(); l.status(); await l.stop()
//
// - A DATA metric without a name is read through the aliases of the last BIRTH; an alias that no BIRTH named asks the edge for a rebirth
//   (an NCMD "Node Control/Rebirth", at most once in 30 s an edge, when `rebirth` is on) and the value is not stored.
// - NBIRTH forgets the device births of that edge (they come again after it, as the spec says).
// - NDEATH / DDEATH: onOffline(prefix): the tags under it are not rewritten by a maxInterval rule while they are away.
// - bdSeq and Node Control/* are the protocol's own metrics: not handed on. A null, a DataSet, Bytes, a File or a Template is not a value.
// - The time of a value: the metric's timestamp, else the payload's, else now.
const mqtt = require('mqtt');
const spb = require('./spb');

const REBIRTH_EVERY_MS = 30000;
const own = (name) => name === 'bdSeq' || name.startsWith('Node Control/');

class Listener {
    constructor(cfg, hooks) {
        this.cfg = Object.assign({ groups: ['+'], rebirth: true }, cfg || {});
        this.hooks = hooks || {};
        this.births = new Map();          // "group/edge" or "group/edge/device" -> Map alias -> name
        this.asked = new Map();           // "group/edge" -> the time a rebirth was asked
        this.st = { connected: false, messages: 0, values: 0, unknownAlias: 0, rebirths: 0, badPayloads: 0, lastError: null, since: null };
    }

    log(level, msg) { if (this.hooks.log) this.hooks.log(level, msg); }

    start() {
        const c = this.cfg;
        const groups = (Array.isArray(c.groups) && c.groups.length ? c.groups : ['+']).map(String);
        this.client = mqtt.connect(c.url, {
            username: c.username || undefined, password: c.password || undefined,
            clientId: c.clientId || ('nexa-historian-' + process.pid + '-' + Math.random().toString(16).slice(2, 8)),
            reconnectPeriod: 2000, connectTimeout: 10000, clean: true
        });
        this.client.on('connect', () => {
            this.st.connected = true; this.st.since = Date.now(); this.st.lastError = null;
            this.log('info', 'Sparkplug: connected to ' + c.url + ', listening to ' + groups.join(', '));
            this.client.subscribe(groups.map((g) => 'spBv1.0/' + g + '/#'), { qos: 0 });
        });
        this.client.on('close', () => { if (this.st.connected) this.log('warn', 'Sparkplug: the broker connection closed (trying again)'); this.st.connected = false; });
        this.client.on('error', (e) => { this.st.lastError = e.message; });
        // a broker that never answers gives no error, only a timeout: said so
        this.client.on('offline', () => { if (!this.st.lastError) this.st.lastError = 'the broker does not answer (' + c.url + ')'; });
        this.client.on('message', (topic, payload) => this._message(topic, payload));
    }

    _message(topicText, payload) {
        const t = spb.topic(topicText);
        if (!t || t.type === 'NCMD' || t.type === 'DCMD') return;
        this.st.messages++;
        const edge = t.group + '/' + t.edge;
        const base = t.device ? edge + '/' + t.device : edge;
        if (t.type === 'NDEATH' || t.type === 'DDEATH') {
            if (t.type === 'NDEATH') this.births.forEach((v, k) => { if (k === edge || k.startsWith(edge + '/')) this.births.delete(k); });
            else this.births.delete(base);
            if (this.hooks.onOffline) this.hooks.onOffline(base);
            return;
        }
        let p;
        try { p = spb.decode(payload); } catch (e) { this.st.badPayloads++; this.st.lastError = topicText + ': ' + e.message; return; }
        const birth = t.type === 'NBIRTH' || t.type === 'DBIRTH';
        if (t.type === 'NBIRTH') this.births.forEach((v, k) => { if (k.startsWith(edge + '/')) this.births.delete(k); });
        let aliases = this.births.get(base);
        if (birth) { aliases = new Map(); this.births.set(base, aliases); }
        const now = Date.now();
        for (const m of p.metrics) {
            let name = m.name;
            if (birth && name !== undefined && m.alias !== undefined) aliases.set(m.alias, name);
            if (name === undefined && m.alias !== undefined) name = aliases ? aliases.get(m.alias) : undefined;
            if (name === undefined) { this.st.unknownAlias++; this._rebirth(t.group, t.edge); continue; }
            if (own(name)) continue;
            const v = m.value;
            if (v === null || v === undefined || (typeof v === 'number' && !Number.isFinite(v))) continue;
            const ts = m.timestamp || p.timestamp || now;
            this.st.values++;
            if (this.hooks.onValue) this.hooks.onValue(base + '/' + name, ts, v);
        }
    }

    _rebirth(group, edge) {
        if (!this.cfg.rebirth || !this.client || !this.st.connected) return;
        const key = group + '/' + edge, now = Date.now();
        if (now - (this.asked.get(key) || 0) < REBIRTH_EVERY_MS) return;
        this.asked.set(key, now);
        this.st.rebirths++;
        this.log('info', 'Sparkplug: ' + key + ' sent an alias no BIRTH named: asking it for a rebirth');
        this.client.publish('spBv1.0/' + group + '/NCMD/' + edge, spb.encode({ timestamp: now, metrics: [{ name: 'Node Control/Rebirth', datatype: spb.T.Boolean, value: true }] }), { qos: 0 });
    }

    status() { return Object.assign({ url: this.cfg.url, groups: this.cfg.groups, births: this.births.size }, this.st); }

    stop() {
        return new Promise((resolve) => {
            if (!this.client) return resolve();
            this.client.end(true, {}, () => resolve());
            this.st.connected = false;
        });
    }
}

module.exports = { Listener };
