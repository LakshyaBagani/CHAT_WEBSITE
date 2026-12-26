import { createCipheriv, createDecipheriv, createHash, randomBytes } from 'node:crypto';
import WebSocket from 'ws';
import { bytesSource, Client, MemoryStorage, type Crypto, type Files, type Platform, type Session, type Socket, type Source } from './index.ts';

// A phone or a website without views, for tests and for filling the local stack.

export const nodeCrypto: Crypto = {
  random: (n) => new Uint8Array(randomBytes(n)),
  async encrypt(key, nonce, aad, plain) {
    const c = createCipheriv('aes-256-gcm', key, nonce).setAAD(aad);
    return new Uint8Array(Buffer.concat([c.update(plain), c.final(), c.getAuthTag()]));
  },
  async decrypt(key, nonce, aad, sealed) {
    const c = createDecipheriv('aes-256-gcm', key, nonce).setAAD(aad).setAuthTag(sealed.subarray(-16));
    return new Uint8Array(Buffer.concat([c.update(sealed.subarray(0, -16)), c.final()]));
  },
  sha256() { const h = createHash('sha256'); return { update: (b) => void h.update(b), digest: () => new Uint8Array(h.digest()) }; },
};
export class MemoryFiles implements Files {
  readonly data = new Map<string, Uint8Array>();
  async put(id: string, s: Source) { this.data.set(id, await s.read(0, s.size)); }
  async open(id: string) { const b = this.data.get(id); return b ? bytesSource(b) : null; }
  async create(id: string) {
    const parts: Uint8Array[] = [];
    return { write: async (b: Uint8Array) => void parts.push(b), close: async () => void this.data.set(id, new Uint8Array(Buffer.concat(parts))), abort: async () => {} };
  }
  async url(id: string) { return this.data.has(id) ? `memory:${id}` : null; }
  async rename(a: string, b: string) { const d = this.data.get(a); if (d) { this.data.set(b, d); this.data.delete(a); } }
  async remove(id: string) { this.data.delete(id); }
  async clear() { this.data.clear(); }
}

export const gateway = process.env.CHAT_GATEWAY ?? 'http://localhost:18080';
const codesAt = process.env.CHAT_CODES ?? 'http://localhost:19106/dev/otp';

export function testPlatform(kind: Session['kind'], origin = 'http://localhost:3000'): Platform & { files: MemoryFiles; storage: MemoryStorage } {
  let session: Session | null = null;
  const cookies = new Map<string, string>();
  const cookie = () => [...cookies].map(([k, v]) => `${k}=${v}`).join('; ');
  return {
    kind, gateway, version: 'test', storage: new MemoryStorage(), files: new MemoryFiles(), crypto: nodeCrypto,
    session: { load: async () => session, save: async (s) => { session = s; }, clear: async () => { session = null; cookies.clear(); } },
    // Node keeps no cookies, so a website keeps them here.
    fetch: kind === 'phone' ? undefined : async (url, init) => {
      const r = await fetch(url, { ...init, headers: { ...(init?.headers as object), Cookie: cookie() } });
      for (const c of r.headers.getSetCookie()) { const [pair = ''] = c.split(';'), i = pair.indexOf('='); cookies.set(pair.slice(0, i), pair.slice(i + 1)); }
      return r;
    },
    connect(url, headers, on): Socket {
      const s = new WebSocket(url, { headers: kind === 'web' ? { Cookie: cookie(), Origin: origin } : headers });
      s.on('open', () => on.open());
      s.on('message', (d) => on.message(d.toString()));
      s.on('close', (code, reason) => on.close(code, reason.toString()));
      s.on('error', () => {});
      return { send: (t) => s.send(t), close: () => s.close() };
    },
  };
}
export const newNumber = () => `+1415${String(2_000_000 + Math.floor(Math.random() * 7_999_999))}`;
/** The code that would come by SMS. Only the local stack has this page. */
export async function readCode(phone: string): Promise<string> {
  for (let i = 0; i < 50; i++) {
    const r = await fetch(`${codesAt}?phone=${encodeURIComponent(phone)}`);
    const code = r.ok ? /\b\d{6}\b/.exec(await r.text())?.[0] : undefined;
    if (code) return code;
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error('no login code');
}
export async function until(what: string, f: () => unknown, ms = 15_000): Promise<void> {
  const end = Date.now() + ms;
  while (!(await f())) {
    if (Date.now() > end) throw new Error(`waited too long for ${what}`);
    await new Promise((r) => setTimeout(r, 25));
  }
}
/** A new person with a phone that is online. */
export async function newPhone(name: string, phone = newNumber()): Promise<Client & { number: string }> {
  const c = new Client(testPlatform('phone'));
  await c.start();
  const patient = async <T,>(f: () => Promise<T>): Promise<T> => {
    for (let i = 0; ; i++) try { return await f(); } catch (e: any) { if (e.code !== 'rate_limited' || i > 40) throw e; await new Promise((r) => setTimeout(r, 300)); }
  };
  const { challenge, demoCode } = await patient(() => c.requestCode(phone));
  const code = demoCode ?? await readCode(phone);
  await patient(() => c.verifyCode(challenge, code, 'Test phone', false));
  await until('the connection', () => c.store.get().status === 'online');
  await c.updateMe({ display_name: name });
  return Object.assign(c, { number: phone });
}
export async function newWebsite(phone: Client): Promise<Client> {
  const web = new Client(testPlatform('web'));
  await web.start();
  const link = await web.startLink('Test browser');
  const waiting = web.waitForLink(link, new AbortController().signal);
  await phone.approveLink(link.code);
  if (!(await waiting)) throw new Error('not linked');
  await until('the website to connect', () => web.store.get().status === 'online');
  return web;
}
