import fs from 'fs';
import path from 'path';

const associationsFile = path.resolve(process.cwd(), 'data', 'associations.json');

type Assoc = { clientType: string; clientId: string; nodeId?: string; endpointId?: string; method?: string; info?: any };

let store: Assoc[] = [];

function load() {
  try {
    if (fs.existsSync(associationsFile)) {
      store = JSON.parse(fs.readFileSync(associationsFile, 'utf8') || '[]');
    }
  } catch (e) { console.error('failed to load associations', e); store = []; }
}

function save() {
  try {
    if (!fs.existsSync(path.dirname(associationsFile))) fs.mkdirSync(path.dirname(associationsFile), { recursive: true });
    fs.writeFileSync(associationsFile, JSON.stringify(store, null, 2));
  } catch (e) { console.error('failed to save associations', e); }
}

load();

export function listAssociations() { return store.slice(); }

export function attach(clientType: string, clientId: string, nodeId: string|undefined, endpointId: string|undefined, method?: string, info?: any) {
  // replace existing for same client
  store = store.filter(s => !(s.clientType === clientType && s.clientId === clientId));
  const s: Assoc = { clientType, clientId, nodeId, endpointId, method, info };
  store.push(s);
  save();
}

export function detach(clientType: string, clientId: string) {
  const before = store.length;
  store = store.filter(s => !(s.clientType === clientType && s.clientId === clientId));
  if (store.length !== before) save();
}

export function findByClient(clientType: string, clientId: string) {
  return store.find(s => s.clientType === clientType && s.clientId === clientId);
}

export function findByEndpoint(endpointId: string) {
  return store.filter(s => s.endpointId === endpointId || s.nodeId === endpointId);
}

export function clearAll() { store = []; save(); }
