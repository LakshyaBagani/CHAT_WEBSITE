import QuickCrypto from 'react-native-quick-crypto';
import type { Crypto } from '@chat/core';

const tag = 16;
const bytes = (b: ArrayBufferView): Uint8Array => new Uint8Array(b.buffer as ArrayBuffer, b.byteOffset, b.byteLength);

export const deviceCrypto: Crypto = {
  random: (n) => new Uint8Array(bytes(QuickCrypto.randomBytes(n))),
  async encrypt(key, nonce, aad, plain) {
    const c = QuickCrypto.createCipheriv('aes-256-gcm', key, nonce);
    c.setAAD(aad as never);
    const text = bytes(c.update(plain as never) as never), end = bytes(c.final() as never);
    const out = new Uint8Array(plain.length + tag);
    out.set(text);
    out.set(end, text.length);
    out.set(bytes(c.getAuthTag() as never), plain.length);
    return out;
  },
  async decrypt(key, nonce, aad, sealed) {
    const c = QuickCrypto.createDecipheriv('aes-256-gcm', key, nonce);
    c.setAAD(aad as never);
    c.setAuthTag(sealed.slice(-tag) as never);
    const text = bytes(c.update(sealed.slice(0, -tag) as never) as never), end = bytes(c.final() as never);
    if (!end.length) return text;
    const out = new Uint8Array(text.length + end.length);
    out.set(text);
    out.set(end, text.length);
    return out;
  },
  sha256() {
    const h = QuickCrypto.createHash('sha256');
    return { update: (b) => { h.update(b as never); }, digest: () => new Uint8Array(bytes(h.digest() as never)) };
  },
};
