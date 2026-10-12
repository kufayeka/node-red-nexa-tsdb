'use strict';
// Node-RED's side of the historian service: starts it (lib/service.js, a child process) once per Node-RED process, and starts it
// again when it stops. The database nodes only connect to it (lib/remote.js). A service that another Node-RED already runs on the
// port is used, not doubled: the one that listens first holds the folder.
//
// settings.js (all optional):  tsdbService: { port: 18930, host: "127.0.0.1", home: "<userDir>/historian-service", token: "..." }
// The token is made once and kept in <home>/token: clients of this userDir read it there.
const path = require('path');
const fs = require('fs');
const net = require('net');
const crypto = require('crypto');
const { fork } = require('child_process');

let svc = null;

function settingsOf(RED) {
    const s = (RED && RED.settings && RED.settings.tsdbService) || {};
    const userDir = (RED && RED.settings && RED.settings.userDir) || process.cwd();
    const home = path.resolve(userDir, s.home || 'historian-service');
    fs.mkdirSync(home, { recursive: true });
    let token = s.token;
    if (!token) {
        const f = path.join(home, 'token');
        try { token = fs.readFileSync(f, 'utf8').trim(); } catch (e) { token = ''; }
        if (!token) { token = crypto.randomBytes(24).toString('hex'); fs.writeFileSync(f, token); }
    }
    // the folder of the data when the historian has none yet (its settings can say another one)
    const defaultDir = path.resolve(userDir, s.dir || path.join('tsdb', 'historian'));
    return { host: s.host || '127.0.0.1', port: Number(s.port) || 18930, home, token, defaultDir };
}

const reachable = (host, port) => new Promise((resolve) => {
    const s = net.connect({ host, port });
    const done = (v) => { s.destroy(); resolve(v); };
    s.once('connect', () => done(true));
    s.once('error', () => done(false));
    s.setTimeout(1500, () => done(false));
});

/** The service of this Node-RED process: { host, port, token, home, stop() }. Started on first use. */
function service(RED) {
    if (svc) return svc;
    const cfg = settingsOf(RED);
    const log = (level, msg) => {
        const l = RED && RED.log;
        if (l && l[level]) l[level]('[historian service] ' + msg); else console.log('[historian service] ' + level + ': ' + msg);
    };
    let child = null, stopping = false, delay = 1000, timer = null;

    function start() {
        if (stopping || child) return;
        child = fork(path.join(__dirname, 'service.js'), [JSON.stringify(cfg)], { stdio: ['ignore', 'inherit', 'inherit', 'ipc'], windowsHide: true });
        const me = child;
        me.on('message', (m) => {
            if (m && m.log) log(m.log, m.msg);
            if (m && m.listening) delay = 1000;
        });
        me.on('exit', (code) => {
            if (child === me) child = null;
            if (stopping) return;
            if (code === 3) { watch(5000); return; }            // the port is taken: another service holds it, watch that one
            log('warn', 'stopped (code ' + code + '): starting it again in ' + delay / 1000 + ' s');
            later(delay);
            delay = Math.min(30000, delay * 2);
        });
    }
    // not unref'd: starting the service again is work that must happen (stop() clears it)
    function later(ms) { if (timer) clearTimeout(timer); timer = setTimeout(() => { timer = null; start(); }, ms); }
    // a service of another Node-RED: when it goes, this one takes over
    function watch(ms) {
        if (timer) clearTimeout(timer);
        timer = setTimeout(async () => {
            timer = null;
            if (stopping || child) return;
            if (await reachable(cfg.host, cfg.port)) watch(ms); else start();
        }, ms);
        if (timer.unref) timer.unref();
    }

    // getters stay getters (Object.assign would copy their value once)
    svc = {
        host: cfg.host, port: cfg.port, home: cfg.home, token: cfg.token,
        get pid() { return child ? child.pid : null; },
        get owned() { return !!child; },
        /** Stops the service this process started (tests; Node-RED stopping ends it by itself). */
        stop() {
            stopping = true;
            if (timer) clearTimeout(timer);
            const c = child;
            if (!c) return Promise.resolve();
            return new Promise((resolve) => {
                c.once('exit', () => resolve());
                try { c.send({ op: 'stop' }); } catch (e) { c.kill(); }
                setTimeout(() => { try { c.kill(); } catch (e) { /* gone */ } }, 20000).unref();
            });
        },
        /** Kills the service as a crash would (tests). */
        crash() { if (child) child.kill('SIGKILL'); }
    };
    start();
    return svc;
}

/** Forget the service of this process (tests that start a fresh one). */
function reset() { svc = null; shared = null; }

// ONE client of this Node-RED process for every node (tsdb-query, tsdb-admin, event-capture, the Historian tab): there is no database
// node any more; the historian is the service's.
let shared = null;
function client(RED) {
    if (shared) return shared;
    const s = service(RED);
    const { connectHistorian } = require('./remote');
    shared = connectHistorian({ host: s.host, port: s.port, token: s.token, name: 'node-red' });
    return shared;
}
/** Tests: a stand-in historian ({ query, queryBatch, ... }) for every node of this process. */
function useClient(c) { shared = c; }

module.exports = { service, client, useClient, reset, settingsOf };
