import net from 'net';
import aedesLib from 'aedes';
import { ServerNode } from '@matter/main';
import { BRIDGE_INSTANCE, getInstanceInfo } from './api.js';
import { attach, findByClient, detach } from './associations.js';

export function createMqtt(node: ServerNode) {
  const broker: any = (aedesLib as any)();
  const server = net.createServer(broker.handle);
  const port = Number(process.env.MQTT_PORT || 1883);
  server.listen(port, () => console.log(`MQTT broker listening on mqtt://localhost:${port}`));

  // publish retained bridge instance info so clients can query it even before connecting
  server.on('listening', () => {
    try {
      broker.publish({
        topic: 'matter/bridge/instance',
        payload: JSON.stringify(getInstanceInfo()),
        qos: 0,
        retain: true
      });
    } catch (e) { /* ignore if broker not ready yet */ }
  });

  broker.on('publish', async (packet: any, client: any) => {
    if (!client) return; // ignore retained/system
    const topic = packet.topic || '';
    const parts = topic.split('/');
    // Client attachment message: matter/bridge/attach -> payload: { nodeId, endpointId, method }
    if (parts[0] === 'matter' && parts[1] === 'bridge' && parts[2] === 'attach') {
      try {
        const payload = packet.payload ? packet.payload.toString() : '';
        const body = JSON.parse(payload || '{}');
        // token enforcement (optional)
        if (process.env.REQUIRE_TOKENS && String(process.env.REQUIRE_TOKENS) !== '0') {
          const { verifyToken } = await import('./tokens.js');
          const ok = body.token && verifyToken(body.token);
          if (!ok) { console.error('mqtt attach denied, token missing/invalid'); return; }
        }
        const nodeId = body.nodeId || body.node || undefined;
        const endpointId = body.endpointId || body.endpoint || undefined;
        attach('mqtt', client.id || 'unknown', nodeId, endpointId, body.method || 'mqtt', body.info || {});
      } catch (e) { console.error('mqtt attach error', e); }
      return;
    }
    // expected topic: matter/diy/<endpointId>/set/<behavior>
    if (parts[0] === 'matter' && parts[1] === 'diy' && parts[3] === 'set') {
      // prefer explicit endpoint id, but allow attached client mapping
      let endpointId = parts[2];
      if ((!endpointId || endpointId === 'self') && client) {
        const assoc = findByClient('mqtt', client.id || 'unknown');
        if (assoc && assoc.endpointId) endpointId = assoc.endpointId;
      }
      try {
        const payload = packet.payload ? packet.payload.toString() : '';
        const body = JSON.parse(payload);
        // find endpoint and set behavior state
        node.visit((ep: any) => {
          if (ep.id === endpointId) {
            for (const behaviorId in body) {
              const behaviorType = ep.behaviors.supported[behaviorId];
              if (behaviorType) ep.setStateOf(behaviorType, body[behaviorId]).catch(console.error);
            }
          }
        });
      } catch (e) { console.error('mqtt publish handler error', e); }
    }
  });

  // send welcome message to newly connected clients with current bridge instance id
  broker.on('client', (client: any) => {
    try {
      const welcome = { type: 'welcome', instance: BRIDGE_INSTANCE };
      // publish to a per-client topic they can subscribe to, using their id if available
      const target = `matter/bridge/clients/${client ? client.id || 'unknown' : 'unknown'}`;
      broker.publish({ topic: target, payload: JSON.stringify(welcome), qos: 0, retain: false });
    } catch (e) { /* best-effort */ }
  });

  // detach associations on client disconnect
  broker.on('clientDisconnect', (client: any) => {
    try { if (client && client.id) detach('mqtt', client.id); } catch (e) {}
  });

  return broker;
}
