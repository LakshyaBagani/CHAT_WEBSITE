import type { SessionAnswer } from './protocol.ts';
import type { Storage } from './storage.ts';

// What each platform (browser, phone, test) gives to the core.

export interface Session {
  kind: 'phone' | 'web';
  user_id: string; device_id: string; access_expires_at_ms: number;
  /** A website has its tokens in cookies. Its access token is kept in memory only. */
  access_token?: string; refresh_token?: string;
}
export const sessionOf = (kind: Session['kind'], a: SessionAnswer): Session => ({
  kind, user_id: a.user_id, device_id: a.device_id, access_expires_at_ms: a.access_expires_at_ms,
  access_token: a.access_token || undefined, refresh_token: a.refresh_token,
});

export interface SocketEvents { open(): void; message(text: string): void; close(code: number, reason: string): void }
export interface Socket { send(text: string): void; close(): void }

export interface Hash { update(b: Uint8Array): void; digest(): Uint8Array | Promise<Uint8Array> }
export interface Crypto {
  random(n: number): Uint8Array;
  /** AES-256-GCM. The 16 byte tag is at the end of the encrypted text. */
  encrypt(key: Uint8Array, nonce: Uint8Array, aad: Uint8Array, plain: Uint8Array): Promise<Uint8Array>;
  decrypt(key: Uint8Array, nonce: Uint8Array, aad: Uint8Array, sealed: Uint8Array): Promise<Uint8Array>;
  sha256(): Hash;
}

export interface Source { size: number; read(offset: number, length: number): Promise<Uint8Array> }
export interface Sink { write(b: Uint8Array): Promise<void>; close(): Promise<void>; abort(): Promise<void> }
/** Decrypted files on this device, by id. */
export interface Files {
  put(id: string, source: Source, mime: string): Promise<void>;
  open(id: string): Promise<Source | null>;
  create(id: string, mime: string): Promise<Sink>;
  /** An address that the platform can show, or null if the file is not here. */
  url(id: string): Promise<string | null>;
  rename(from: string, to: string): Promise<void>;
  remove(id: string): Promise<void>;
  clear(): Promise<void>;
}

export interface Platform {
  kind: Session['kind'];
  /** The gateway, such as http://localhost:18080, or "" for the same address as the page. */
  gateway: string;
  version: string;
  session: { load(): Promise<Session | null>; save(s: Session): Promise<void>; clear(): Promise<void> };
  storage: Storage;
  files: Files;
  crypto: Crypto;
  connect(url: string, headers: Record<string, string>, on: SocketEvents): Socket;
  fetch?: typeof fetch;
}
