import http from 'http';
import fs from 'fs';
import path from 'path';
import { BehaviorSubject, Subject } from 'rxjs';
import { ServerNode } from '@matter/main';
import { QrCode } from '@matter/main/types';
// Subject already imported above
import { attach as persistAttach } from './associations.js';
import { verifyToken, issueToken, listTokens as listTokensFn, revokeToken as revokeTokenFn } from './tokens.js';

function generateUUID() {
    // Simple UUID generator for example purposes
    return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, function(c) {
        const r = Math.random() * 16 | 0, v = c === 'x' ? r : (r & 0x3 | 0x8);
        return v.toString(16);
    });
}

function generateUniqueId() {
    return generateUUID();
}

const serverNode : BehaviorSubject<ServerNode | null> = new BehaviorSubject<ServerNode | null>(null);
// Bridge instance identifier and start timestamp. Exported so other modules (MQTT/WS)
// can notify connected devices when the server instance changes (restart).
export const BRIDGE_INSTANCE = {
    id: generateUniqueId(),
    startedAt: new Date().toISOString()
};
export function getInstanceInfo() {
    return BRIDGE_INSTANCE;
}
export class CommissioningServer {
    // Actual implementation for commsioning server
    knownDevices: BehaviorSubject<any[]> = new BehaviorSubject(new Array<any>()
    );
    constructor() {
        this.events = new Subject();
    }
    
    async addDevice(DeviceType: any, options?: any): Promise<ServerNode<any>> {
        // Create a new ServerNode (root) and add the endpoint to it.
        // Passing an endpoint class into ServerNode.create previously caused the SDK to try to
        // assign endpoint id 0 to a non-root endpoint which the SDK rejects.
        const node = await (ServerNode as any).create();
        // Sanitize options for the endpoint (do not allow id===0)
        const epOpts = options ? { ...options } : undefined;
        if (epOpts && epOpts.id === 0) delete epOpts.id;
        try {
            if (DeviceType) {
                await node.add(DeviceType, epOpts);
            }
        } catch (e) {
            // If adding the endpoint failed, shut down the node to avoid leaked state
            try { await (node as any).stop(); } catch (_) {}
            throw e;
        }
        this.knownDevices.next([...this.knownDevices.getValue(), node]);
        try {
            // emit device-added event for live clients
            const eps: any[] = [];
            if (typeof (node as any).visit === 'function') {
                (node as any).visit((ep: any) => { eps.push({ id: ep.id, number: ep.maybeNumber ?? ep.number, type: ep.type?.name }); return; });
            }
            (this as any).events.next({ type: 'device-added', nodeId: (node as any).id, endpoints: eps });
        } catch (e) {}
        return node;
    }
    public events: Subject<any>;

    // bridge info (commissioning) storage
    private _bridgeInfo: any = null;
    setBridgeInfo(info: any) { this._bridgeInfo = info; this.events.next({ type: 'bridge-info', info }); }
    getBridgeInfo() { return this._bridgeInfo; }
    public getDevices() {
        return this.knownDevices.getValue();    
    }
}


export function handleAPICall(req : http.IncomingMessage,res: http.ServerResponse, cs: CommissioningServer){
    //
    console.log('API call?', req.url);
    // simple JSON body parser
    function parseJsonBody(): Promise<any> {
        return new Promise((resolve, reject) => {
            let data = '';
            req.on('data', c => data += c);
            req.on('end', () => {
                if (!data) return resolve(undefined);
                try { resolve(JSON.parse(data)); } catch (e) { reject(e); }
            });
            req.on('error', reject);
        });
    }
    if (req.url === '/api/status') {
        const resp: Array<any> = [];
        const devices = cs.getDevices();
        for (const node of devices) {
            // If this is a ServerNode-like object, iterate its endpoints
            try {
                if (node && typeof (node as any).visit === 'function') {
                    (node as any).visit((ep: any) => {
                        try {
                            resp.push({
                                nodeId: (node as any).id,
                                id: ep.id,
                                number: ep.maybeNumber ?? ep.number,
                                type: ep.type?.name,
                                behaviors: Object.keys(ep.behaviors?.supported || {}),
                                state: ep.state || {}
                            });
                        } catch (e) {
                            // ignore per-endpoint errors
                        }
                        return; // visit expects a return
                    });
                } else {
                    // Fallback: node itself may be an endpoint-like object
                    resp.push({ id: (node as any).id ?? null, type: (node as any).type?.name ?? null });
                }
            } catch (e) {
                // ignore and continue
            }
        }
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify(resp));
        return true;
    }

    // Expose bridge instance info so clients can confirm whether they need to re-register
    if (req.url === '/api/instance' && req.method === 'GET') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify(getInstanceInfo()));
        return true;
    }

    // Expose commissioning / bridge info
    if (req.url === '/api/commissioning' && req.method === 'GET') {
        try {
            const info = cs.getBridgeInfo ? cs.getBridgeInfo() : null;
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify(info || {}));
        } catch (e) { res.writeHead(500); res.end(String(e)); }
        return true;
    }

    // Server-Sent Events stream for live updates (device-added, bridge-info, attach)
    if (req.url === '/api/events' && req.method === 'GET') {
        // setup SSE
        res.writeHead(200, {
            'Content-Type': 'text/event-stream',
            'Cache-Control': 'no-cache',
            'Connection': 'keep-alive'
        });
        res.write('\n');
        const sub = cs.events.subscribe((ev: any) => {
            try {
                res.write(`event: ${ev.type || 'message'}\n`);
                res.write(`data: ${JSON.stringify(ev)}\n\n`);
            } catch (e) {}
        });
        // keep-alive ping
        const iv = setInterval(() => { try { res.write(': keep-alive\n\n'); } catch (e) {} }, 20000);
        req.on('close', () => { try { sub.unsubscribe(); clearInterval(iv); } catch (e) {} });
        return true;
    }

    // Token management endpoints (admin)
    if (req.url === '/api/tokens' && req.method === 'GET') {
        try {
            const list = listTokensFn();
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify(list));
        } catch (e) { res.writeHead(500); res.end(String(e)); }
        return true;
    }
    if (req.url === '/api/tokens' && req.method === 'POST') {
        return (async () => {
            try {
                const body = await parseJsonBody();
                const clientId = body?.clientId;
                const meta = body?.meta;
                const rec = issueToken(clientId, meta);
                res.writeHead(201, { 'Content-Type': 'application/json' });
                res.end(JSON.stringify(rec));
            } catch (e) { res.writeHead(500); res.end(String(e)); }
        })();
    }
    if (req.url === '/api/tokens' && req.method === 'DELETE') {
        return (async () => {
            try {
                const body = await parseJsonBody();
                const token = body?.token;
                if (!token) return (res.writeHead(400), res.end('token required'));
                revokeTokenFn(token);
                res.writeHead(200, { 'Content-Type': 'application/json' });
                res.end(JSON.stringify({ ok: true }));
            } catch (e) { res.writeHead(500); res.end(String(e)); }
        })();
    }
    // Register a new endpoint (device) manually or via device call
    if (req.url === '/api/register' && req.method === 'POST') {
        return (async () => {
            try {
                const body = await parseJsonBody();
                if (!body) return (res.writeHead(400), res.end('body required'));
                const template = body.template;
                const id = body.id;
                const options = body.options || {};
                if (id) options.id = id;
                let DeviceType: any = body.deviceType;
                if (!DeviceType && template) {
                    try {
                        const mod = await import(`@matter/main/devices/${template}`);
                        for (const k of Object.keys(mod)) {
                            const v = (mod as any)[k];
                            if (v && typeof v === 'function' && v.deviceType !== undefined) { DeviceType = v; break; }
                        }
                        if (!DeviceType && (mod as any).default) DeviceType = (mod as any).default;
                    } catch (e) { console.error('device import failed', e); }
                }
                if (!DeviceType) return (res.writeHead(400), res.end('device template not found'));
                const node = await cs.addDevice(DeviceType, options);
                // collect endpoints
                const eps: any[] = [];
                if (typeof (node as any).visit === 'function') {
                    (node as any).visit((ep: any) => { eps.push({ id: ep.id, number: ep.maybeNumber ?? ep.number, type: ep.type?.name }); return; });
                }
                res.writeHead(201, { 'Content-Type': 'application/json' });
                res.end(JSON.stringify({ nodeId: (node as any).id, endpoints: eps }));
            } catch (e: any) {
                console.error('register error', e);
                res.writeHead(500, { 'Content-Type': 'application/json' });
                res.end(JSON.stringify({ error: String(e) }));
            }
        })();
    }

    // Attach / associate a connection to a known endpoint (by nodeId + endpoint id)
    if (req.url === '/api/attach' && req.method === 'POST') {
        return (async () => {
            try {
                const body = await parseJsonBody();
                if (!body) return (res.writeHead(400), res.end('body required'));
                const { nodeId, endpointId, method, info, token } = body;
                // If tokens are required, verify token is valid
                if (process.env.REQUIRE_TOKENS && String(process.env.REQUIRE_TOKENS) !== '0') {
                    const ok = token && verifyToken(token);
                    if (!ok) return (res.writeHead(403), res.end('token required or invalid'));
                }
                // find node
                const nodes = cs.getDevices();
                let found: any = null;
                for (const n of nodes) {
                    if ((n as any).id === nodeId) { found = n; break; }
                }
                if (!found) return (res.writeHead(404), res.end('node not found'));
                // record association metadata on the node for quick lookup
                (found as any).__associations = (found as any).__associations || [];
                (found as any).__associations.push({ endpointId, method, info });
                // persist association so MQTT/WS handlers can route messages to this endpoint
                try {
                    const clientId = info && info.clientId ? info.clientId : `admin-${found.id}-${endpointId}-${Date.now()}`;
                    persistAttach(method || 'manual', clientId, found.id, endpointId, method || 'manual', info || {});
                } catch (e) { /* best-effort */ }
                res.writeHead(200, { 'Content-Type': 'application/json' });
                res.end(JSON.stringify({ ok: true }));
            } catch (e: any) {
                console.error('attach error', e);
                res.writeHead(500, { 'Content-Type': 'application/json' });
                res.end(JSON.stringify({ error: String(e) }));
            }
        })();
    }
    return false;
}

