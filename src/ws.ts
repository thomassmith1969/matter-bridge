import { WebSocketServer } from 'ws';
import { Server } from 'http';
import { ServerNode } from '@matter/main';
import { BRIDGE_INSTANCE } from './api.js';
import { attach, detach, findByClient } from './associations.js';

export function createWs(server: Server, node: ServerNode) {
  const wss: any = new WebSocketServer({ server });
  wss.on('connection', (ws: any) => {
    // send bridge instance info on new WS connection so clients can detect restarts
    try { ws.send(JSON.stringify({ type: 'instance', instance: BRIDGE_INSTANCE })); } catch (e) {}
    ws.on('message', async (msg: any) => {
      try {
        const data = JSON.parse(String(msg));
        if (data.type === 'attach') {
          // attach message from client: { clientId?, nodeId?, endpointId?, method?, info?, token? }
          // token enforcement (optional)
          if (process.env.REQUIRE_TOKENS && String(process.env.REQUIRE_TOKENS) !== '0') {
            const { verifyToken } = await import('./tokens.js');
            const ok = data.token && verifyToken(data.token);
            if (!ok) { ws.send(JSON.stringify({ error: 'token required or invalid' })); return; }
          }
          const clientId = data.clientId || (ws._clientId = `ws-${Math.random().toString(36).slice(2,9)}`);
          attach('ws', clientId, data.nodeId, data.endpointId, data.method || 'ws', data.info || {});
          ws.send(JSON.stringify({ type: 'attached', clientId, nodeId: data.nodeId, endpointId: data.endpointId }));
          return;
        }
        if (data.type === 'list') {
          const list: any[] = [];
          node.visit((ep: any) => { list.push({ id: ep.id, number: ep.maybeNumber ?? ep.number, type: ep.type?.name }); });
          ws.send(JSON.stringify({ type: 'list', devices: list }));
          return;
        }
        if (data.type === 'set') {
          // determine target endpoint: explicit id or attached mapping
          let epId = data.id;
          if ((!epId || epId === 'self') && ws._clientId) {
            const assoc = findByClient('ws', ws._clientId);
            if (assoc && assoc.endpointId) epId = assoc.endpointId;
          }
          if (!epId) { ws.send(JSON.stringify({ error: 'no endpoint target' })); return; }
          node.visit((ep: any) => {
            if (ep.id === epId) {
              for (const behaviorId in data.state) {
                const behaviorType = ep.behaviors.supported[behaviorId];
                if (behaviorType) ep.setStateOf(behaviorType, data.state[behaviorId]).catch(console.error);
              }
            }
          });
          return;
        }
      } catch (e) { console.error('ws message error', e); }
    });
    ws.on('close', () => {
      try { if (ws._clientId) detach('ws', ws._clientId); } catch (e) {}
    });
  });
  return wss;
}
