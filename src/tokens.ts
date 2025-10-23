import fs from 'fs';
import path from 'path';

const tokensFile = path.resolve(process.cwd(), 'data', 'tokens.json');

type TokenRecord = { token: string; clientId?: string; createdAt: string; meta?: any };

let store: TokenRecord[] = [];

function load() {
  try {
    if (fs.existsSync(tokensFile)) store = JSON.parse(fs.readFileSync(tokensFile, 'utf8') || '[]');
  } catch (e) { console.error('failed to load tokens', e); store = []; }
}

function save() {
  try {
    if (!fs.existsSync(path.dirname(tokensFile))) fs.mkdirSync(path.dirname(tokensFile), { recursive: true });
    fs.writeFileSync(tokensFile, JSON.stringify(store, null, 2));
  } catch (e) { console.error('failed to save tokens', e); }
}

function generateToken() {
  return Math.random().toString(36).slice(2) + '-' + Math.random().toString(36).slice(2);
}

load();

export function issueToken(clientId?: string, meta?: any) {
  const token = generateToken();
  const rec: TokenRecord = { token, clientId, createdAt: new Date().toISOString(), meta };
  store.push(rec);
  save();
  return rec;
}

export function verifyToken(token: string) {
  if (!token) return null;
  const found = store.find(t => t.token === token);
  return found || null;
}

export function revokeToken(token: string) {
  const before = store.length;
  store = store.filter(t => t.token !== token);
  if (store.length !== before) save();
}

export function listTokens() { return store.slice(); }
