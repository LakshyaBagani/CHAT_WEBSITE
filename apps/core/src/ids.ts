import type { ChatRef, Position } from './protocol.ts';

/** "direct:<user>" or "group:<group>". */
export type ChatKey = string;
export const chatKey = (c: ChatRef): ChatKey => `${c.kind}:${c.id}`;
export const chatRef = (k: ChatKey): ChatRef => {
  const i = k.indexOf(':');
  return { kind: k.slice(0, i) as ChatRef['kind'], id: k.slice(i + 1) };
};

export function comparePosition(a: Position | undefined, b: Position | undefined): number {
  if (!a || !b) return a ? 1 : b ? -1 : 0;
  if (a.saved_at_ms !== b.saved_at_ms) return a.saved_at_ms - b.saved_at_ms;
  return a.message_id < b.message_id ? -1 : a.message_id > b.message_id ? 1 : 0;
}

const hex = (b: Uint8Array) => Array.from(b, (x) => x.toString(16).padStart(2, '0')).join('');
const dashed = (h: string) => `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;

let lastMs = 0;
let counter = 0;

/** A UUIDv7. Ids from one device always grow, also within a millisecond. */
export function newId(random: (n: number) => Uint8Array, now = Date.now()): string {
  const b = random(16);
  if (now > lastMs) {
    lastMs = now;
    counter = ((b[6]! & 0x07) << 8) | b[7]!;
  } else if (++counter > 0xfff) {
    lastMs++;
    counter = 0;
  }
  for (let i = 5, t = lastMs; i >= 0; i--, t = Math.floor(t / 256)) b[i] = t % 256;
  b[6] = 0x70 | (counter >> 8);
  b[7] = counter & 0xff;
  b[8] = 0x80 | (b[8]! & 0x3f);
  return dashed(hex(b));
}

/** A UUIDv4, for idempotency keys and install ids. */
export function randomId(random: (n: number) => Uint8Array): string {
  const b = random(16);
  b[6] = 0x40 | (b[6]! & 0x0f);
  b[8] = 0x80 | (b[8]! & 0x3f);
  return dashed(hex(b));
}

/** The time inside a UUIDv7, or undefined for other ids. */
export function idTime(id: string): number | undefined {
  return id[14] === '7' ? parseInt(id.slice(0, 8) + id.slice(9, 13), 16) : undefined;
}

const alphabet = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/';
export function toBase64(b: Uint8Array): string {
  let s = '';
  for (let i = 0; i < b.length; i += 3) {
    const n = (b[i]! << 16) | ((b[i + 1] ?? 0) << 8) | (b[i + 2] ?? 0);
    s += alphabet[n >> 18]! + alphabet[(n >> 12) & 63]! + (i + 1 < b.length ? alphabet[(n >> 6) & 63] : '=') + (i + 2 < b.length ? alphabet[n & 63] : '=');
  }
  return s;
}
export function fromBase64(s: string): Uint8Array {
  const clean = s.replace(/=+$/, '');
  const out = new Uint8Array(Math.floor((clean.length * 3) / 4));
  let n = 0, bits = 0, o = 0;
  for (const c of clean) {
    n = ((n << 6) | alphabet.indexOf(c)) & 0xffffff;
    bits += 6;
    if (bits >= 8) out[o++] = (n >> (bits -= 8)) & 0xff;
  }
  return out;
}
