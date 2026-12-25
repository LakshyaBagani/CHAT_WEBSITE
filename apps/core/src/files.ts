import { ApiError, type Api } from './api.ts';
import { fromBase64, randomId, toBase64 } from './ids.ts';
import type { Platform, Source } from './platform.ts';

// The format of an encrypted file: chunks of 1 MiB, each sealed with AES-256-GCM.
// The nonce is the number of the chunk, which is safe because every file has its
// own key. The first byte of the extra data marks the last chunk, so a file that
// was cut off does not open.

export const chunkSize = 1 << 20;
const tag = 16;
const plainChunk = chunkSize - tag;

export const sealedSize = (plain: number): number => plain + tag * Math.max(1, Math.ceil(plain / plainChunk));
export const plainSize = (sealed: number): number => Math.max(0, sealed - tag * Math.ceil(sealed / chunkSize));

const nonce = (i: number): Uint8Array => { const n = new Uint8Array(12); new DataView(n.buffer).setUint32(8, i); return n; };
const last = (is: boolean): Uint8Array => new Uint8Array([is ? 1 : 0]);

/** The encrypted bytes of the chunks from..to of a file. */
export async function seal(p: Platform, key: Uint8Array, s: Source, from: number, to: number): Promise<Uint8Array> {
  const chunks = Math.max(1, Math.ceil(s.size / plainChunk));
  const out = new Uint8Array(sealedSize(s.size) - from * chunkSize < (to - from) * chunkSize ? sealedSize(s.size) - from * chunkSize : (to - from) * chunkSize);
  for (let i = from; i < Math.min(to, chunks); i++) {
    const plain = await s.read(i * plainChunk, Math.min(plainChunk, s.size - i * plainChunk));
    out.set(await p.crypto.encrypt(key, nonce(i), last(i === chunks - 1), plain), (i - from) * chunkSize);
  }
  return out;
}
export const openChunk = (p: Platform, key: Uint8Array, i: number, isLast: boolean, sealed: Uint8Array): Promise<Uint8Array> =>
  p.crypto.decrypt(key, nonce(i), last(isLast), sealed);

export const bytesSource = (b: Uint8Array): Source => ({ size: b.length, read: async (o, n) => b.slice(o, o + n) });
export const newKey = (p: Platform): string => toBase64(p.crypto.random(32));

export class FileGone extends Error { constructor() { super('This file is no longer on the server.'); } }

/** PUT with progress where the platform has XMLHttpRequest. */
export function put(url: string, body: Uint8Array, progress?: (sent: number) => void): Promise<void> {
  if (typeof XMLHttpRequest === 'undefined') {
    return fetch(url, { method: 'PUT', body: body as BodyInit }).then((r) => { if (!r.ok) throw new Error(`The upload failed (${r.status}).`); });
  }
  return new Promise((resolve, reject) => {
    const x = new XMLHttpRequest();
    x.open('PUT', url);
    if (navigator.product === 'ReactNative') x.setRequestHeader('Content-Type', 'application/octet-stream'); // Android sends no body without it
    x.timeout = 300_000;
    x.upload.onprogress = (e) => progress?.(e.loaded);
    x.onload = () => (x.status < 300 ? resolve() : reject(new Error(`The upload failed (${x.status}).`)));
    x.onerror = x.ontimeout = () => reject(new Error('The upload was interrupted.'));
    x.send(body as XMLHttpRequestBodyInit);
  });
}
export async function putAgain(url: string, body: Uint8Array, progress?: (sent: number) => void): Promise<void> {
  for (let i = 0; ; i++) {
    try { return await put(url, body, progress); } catch (e) {
      if (i >= 3) throw e;
      await new Promise((r) => setTimeout(r, 1000 * 2 ** i));
    }
  }
}

export interface UploadState { key: string; file_id?: string; part_size?: number; part_count?: number }

/**
 * Uploads a file, and goes on where it stopped if the state has a file_id.
 * Without a key the file is not encrypted (profile photos).
 */
export async function upload(
  p: Platform, api: Api, kind: string, s: Source, key: string | null, state: UploadState,
  save: (s: UploadState) => Promise<void>, progress: (part: number) => void,
): Promise<{ file_id: string; sha256: string; size: number }> {
  const size = key ? sealedSize(s.size) : s.size;
  for (let round = 0; ; round++) {
    if (!state.file_id) {
      const a = await api.post('/v1/media', { kind, size_bytes: size }, { headers: { 'Idempotency-Key': state.key } });
      state = { ...state, file_id: a.file_id, part_size: a.part_size, part_count: a.part_count };
      await save(state);
    }
    const { file_id, part_size = chunkSize, part_count = 1 } = state;
    let done: { state: string; uploaded: number[] | null };
    try { done = await api.get(`/v1/media/${file_id}/parts`); } catch (e) {
      if (!(e instanceof ApiError) || (e.status !== 404 && e.status !== 410) || round > 2) throw e;
      state = { key: randomId(p.crypto.random) }; // it took too long and was deleted
      continue;
    }
    const have = new Set(done.uploaded ?? []);
    const hash = p.crypto.sha256();
    const k = key ? fromBase64(key) : null;
    for (let n = 1; n <= part_count; n++) {
      const from = (n - 1) * part_size, length = Math.min(part_size, size - from);
      const body = k ? await seal(p, k, s, from / chunkSize, (from + part_size) / chunkSize) : await s.read(from, length);
      hash.update(body);
      if (done.state !== 'ready' && !have.has(n)) {
        const a = await api.post(`/v1/media/${file_id}/parts`, { parts: [n] });
        await putAgain(a.urls[0].url, body, (sent) => progress((from + sent) / size));
      }
      progress((from + length) / size);
    }
    try {
      if (done.state !== 'ready') await api.post(`/v1/media/${file_id}/complete`);
    } catch (e) {
      if (e instanceof ApiError && e.code === 'parts_missing' && round < 3) continue;
      throw e;
    }
    return { file_id: file_id!, sha256: toBase64(await hash.digest()), size };
  }
}

const pieceSize = 4 * chunkSize;

/** Downloads a file into the files of this device. */
export async function download(p: Platform, api: Api, fileId: string, saveAs: string, key: string | null, mime: string, progress: (part: number) => void): Promise<void> {
  let a: { url: string; size_bytes: number };
  try { a = await api.get(`/v1/media/${fileId}/download`); } catch (e) {
    if (e instanceof ApiError && (e.status === 410 || e.status === 404)) throw new FileGone();
    throw e;
  }
  const sink = await p.files.create(saveAs, mime);
  try {
    const k = key ? fromBase64(key) : null;
    for (let from = 0; from < a.size_bytes; from += pieceSize) {
      const to = Math.min(from + pieceSize, a.size_bytes);
      const piece = await fetchRange(a.url, from, to, a.size_bytes);
      if (!k) await sink.write(piece);
      else for (let o = 0; o < piece.length; o += chunkSize) {
        const end = Math.min(o + chunkSize, piece.length);
        await sink.write(await openChunk(p, k, (from + o) / chunkSize, from + end === a.size_bytes, piece.subarray(o, end)));
      }
      progress(to / a.size_bytes);
    }
    await sink.close();
  } catch (e) {
    await sink.abort();
    throw e;
  }
}
async function fetchRange(url: string, from: number, to: number, size: number): Promise<Uint8Array> {
  for (let i = 0; ; i++) {
    try {
      const r = await fetch(url, from === 0 && to === size ? {} : { headers: { Range: `bytes=${from}-${to - 1}` } });
      if (r.status === 404) throw new FileGone();
      if (!r.ok) throw new Error(`The download failed (${r.status}).`);
      const b = new Uint8Array(await r.arrayBuffer());
      if (b.length !== to - from) throw new Error('The download was cut off.');
      return b;
    } catch (e) {
      if (i >= 3 || e instanceof FileGone) throw e;
      await new Promise((done) => setTimeout(done, 1000 * 2 ** i));
    }
  }
}
