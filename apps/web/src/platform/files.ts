import type { Files, Sink, Source } from '@chat/core';
import { done } from './storage.ts';

export const blobSource = (b: Blob): Source => ({ size: b.size, read: async (o, n) => new Uint8Array(await b.slice(o, o + n).arrayBuffer()) });

/** Opened files. The browser keeps the large ones on disk and not in memory. */
export class BrowserFiles implements Files {
  private db: Promise<IDBDatabase> | null = null;
  private urls = new Map<string, string>();

  private database(): Promise<IDBDatabase> {
    return (this.db ??= (() => {
      const r = indexedDB.open('chat-files', 1);
      r.onupgradeneeded = () => r.result.createObjectStore('files');
      return done(r);
    })());
  }
  private async files(mode: IDBTransactionMode = 'readonly'): Promise<IDBObjectStore> { return (await this.database()).transaction('files', mode).objectStore('files'); }
  async blob(id: string): Promise<Blob | null> { return (await done((await this.files()).get(id))) ?? null; }
  private async save(id: string, b: Blob): Promise<void> { this.forget(id); await done((await this.files('readwrite')).put(b, id)); }
  private forget(id: string): void { const u = this.urls.get(id); if (u) URL.revokeObjectURL(u); this.urls.delete(id); }

  async put(id: string, s: Source, mime: string): Promise<void> {
    const sink = await this.create(id, mime);
    for (let o = 0; o < s.size; o += 8 << 20) await sink.write(await s.read(o, Math.min(8 << 20, s.size - o)));
    await sink.close();
  }
  async open(id: string): Promise<Source | null> { const b = await this.blob(id); return b && blobSource(b); }
  async create(id: string, mime: string): Promise<Sink> {
    let parts: Blob[] = [];
    return {
      write: async (b) => void parts.push(new Blob([b as BlobPart])),
      close: () => this.save(id, new Blob(parts, { type: mime })),
      abort: async () => { parts = []; },
    };
  }
  async url(id: string): Promise<string | null> {
    const known = this.urls.get(id);
    if (known) return known;
    const b = await this.blob(id);
    if (!b) return null;
    if (!this.urls.has(id)) this.urls.set(id, URL.createObjectURL(b));
    return this.urls.get(id)!;
  }
  async rename(from: string, to: string): Promise<void> {
    const b = await this.blob(from);
    if (!b) return;
    const s = await this.files('readwrite');
    s.put(b, to);
    await done(s.delete(from));
    // The picture on the screen keeps its address.
    const u = this.urls.get(from);
    if (u) { this.urls.delete(from); this.urls.set(to, u); }
  }
  async remove(id: string): Promise<void> { this.forget(id); await done((await this.files('readwrite')).delete(id)); }
  async clear(): Promise<void> { for (const id of [...this.urls.keys()]) this.forget(id); await done((await this.files('readwrite')).clear()); }
}
