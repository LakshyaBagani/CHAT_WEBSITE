import type { CallMedia, Crypto, Platform, Session } from '@chat/core';
import { sha256 } from '@noble/hashes/sha2.js';
import { BrowserFiles } from './files.ts';
import { BrowserStorage } from './storage.ts';

const tag = 128;
const known = new WeakMap<Uint8Array, Promise<CryptoKey>>();
const keyOf = (k: Uint8Array): Promise<CryptoKey> => {
  let key = known.get(k);
  if (!key) known.set(k, key = crypto.subtle.importKey('raw', k as BufferSource, 'AES-GCM', false, ['encrypt', 'decrypt']));
  return key;
};
const how = (iv: Uint8Array, aad: Uint8Array): AesGcmParams => ({ name: 'AES-GCM', iv: iv as BufferSource, additionalData: aad as BufferSource, tagLength: tag });
export const browserCrypto: Crypto = {
  random: (n) => crypto.getRandomValues(new Uint8Array(n)),
  encrypt: async (key, nonce, aad, plain) => new Uint8Array(await crypto.subtle.encrypt(how(nonce, aad), await keyOf(key), plain as BufferSource)),
  decrypt: async (key, nonce, aad, sealed) => new Uint8Array(await crypto.subtle.decrypt(how(nonce, aad), await keyOf(key), sealed as BufferSource)),
  // The browser can only hash a whole file at once.
  sha256: () => { const h = sha256.create(); return { update: (b) => void h.update(b), digest: () => h.digest() }; },
};

/** Who is logged in. The tokens are in cookies that scripts cannot read, and are never saved here. */
const session: Platform['session'] = {
  async load() { const s = localStorage.getItem('session'); return s ? JSON.parse(s) as Session : null; },
  async save({ kind, user_id, device_id, access_expires_at_ms }) { localStorage.setItem('session', JSON.stringify({ kind, user_id, device_id, access_expires_at_ms })); },
  async clear() { localStorage.removeItem('session'); },
};

export const browserPlatform = (): Platform & { files: BrowserFiles } => ({
  kind: 'web', gateway: '', version: '0.1.0', session, storage: new BrowserStorage(), files: new BrowserFiles(), crypto: browserCrypto,
  connect(url, _headers, on) {
    const s = new WebSocket(new URL(url, location.href.replace(/^http/, 'ws')));
    s.onopen = () => on.open();
    s.onmessage = (e) => on.message(e.data as string);
    s.onclose = (e) => on.close(e.code, e.reason);
    return { send: (t) => s.send(t), close: () => s.close() };
  },
});

export const browserCalls: CallMedia = {
  peer: (config) => new RTCPeerConnection(config),
  capture: ({ audio, video }) => navigator.mediaDevices.getUserMedia({ audio: audio && { echoCancellation: true, noiseSuppression: true }, video: video && { width: { ideal: 1280 }, height: { ideal: 720 } } }),
  stream: (tracks) => new MediaStream(tracks),
  // The library for group calls is large, so it is loaded with the first one.
  room: async () => (await import('@chat/core/livekit')).liveKitRoom((tracks) => new MediaStream(tracks)),
};

export function deviceName(): string {
  const u = navigator.userAgent;
  const browser = /Edg\//.test(u) ? 'Edge' : /OPR\//.test(u) ? 'Opera' : /Firefox\//.test(u) ? 'Firefox' : /Chrome\//.test(u) ? 'Chrome' : /Safari\//.test(u) ? 'Safari' : 'Browser';
  const system = /Android/.test(u) ? 'Android' : /iPhone|iPad/.test(u) ? 'iOS' : /Mac/.test(u) ? 'Mac' : /Windows/.test(u) ? 'Windows' : /CrOS/.test(u) ? 'ChromeOS' : /Linux/.test(u) ? 'Linux' : '';
  return system ? `${browser} on ${system}` : browser;
}
