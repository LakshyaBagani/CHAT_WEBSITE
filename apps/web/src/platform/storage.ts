import { byPlace, searchText, tables, type ChatKey, type Message, type Position, type Storage, type Table, type Tables, type Write } from '@chat/core';
import MiniSearch from 'minisearch';

export const done = <T>(r: IDBRequest<T>): Promise<T> => new Promise((resolve, reject) => { r.onsuccess = () => resolve(r.result); r.onerror = () => reject(r.error); });

interface Found { id: string; chat: ChatKey; at: number; text: string }

/** The chats of one user in IndexedDB. A small index in memory finds the words of messages. */
export class BrowserStorage implements Storage {
  private db: IDBDatabase | null = null;
  private index: Promise<MiniSearch<Found>> | null = null;

  async open(userId: string): Promise<void> {
    if (this.db?.name === `chat-${userId}`) return;
    this.db?.close();
    this.index = null;
    const r = indexedDB.open(`chat-${userId}`, 1);
    r.onupgradeneeded = () => {
      for (const t of tables) {
        const s = r.result.createObjectStore(t);
        if (t !== 'messages') continue;
        s.createIndex('chat', ['chat', 'at', 'id']);
        s.createIndex('time', ['at', 'id']);
      }
    };
    const db = await done(r);
    db.onversionchange = () => db.close(); // another tab deletes the database
    this.db = db;
  }
  private table(t: Table): IDBObjectStore {
    if (!this.db) throw new Error('the database is closed');
    return this.db.transaction(t).objectStore(t);
  }
  get<T extends Table>(t: T, key: string): Promise<Tables[T] | undefined> { return done(this.table(t).get(key)); }
  all<T extends Table>(t: T): Promise<Tables[T][]> { return done(this.table(t).getAll()); }
  async entries<T extends Table>(t: T): Promise<[string, Tables[T]][]> {
    const s = this.table(t);
    const [keys, values] = await Promise.all([done(s.getAllKeys()), done(s.getAll())]);
    return keys.map((k, i) => [k as string, values[i] as Tables[T]]);
  }
  messages(chat: ChatKey | null, before: Position | null, limit: number): Promise<Message[]> {
    const s = this.table('messages'), place = before && [before.saved_at_ms, before.message_id];
    // In IndexedDB a list comes after every number and every text, so [chat, []] is the end of a chat.
    const range = chat ? IDBKeyRange.bound([chat], place ? [chat, ...place] : [chat, []], false, true) : place ? IDBKeyRange.upperBound(place, true) : null;
    return new Promise((resolve, reject) => {
      const out: Message[] = [];
      const r = s.index(chat ? 'chat' : 'time').openCursor(range, 'prev');
      r.onerror = () => reject(r.error);
      r.onsuccess = () => {
        if (r.result) out.push(r.result.value as Message);
        if (r.result && out.length < limit) r.result.continue(); else resolve(out.reverse());
      };
    });
  }
  async search(words: string, chat: ChatKey | null, limit: number): Promise<Message[]> {
    const index = await (this.index ??= this.makeIndex());
    const found = (index.search(words, { filter: chat ? (r) => r.chat === chat : undefined }) as unknown as Found[])
      .sort((a, b) => byPlace(b, a)).slice(0, limit);
    const list = await Promise.all(found.map((f) => this.get('messages', f.id)));
    return list.filter((m) => !!m);
  }
  private async makeIndex(): Promise<MiniSearch<Found>> {
    const index = new MiniSearch<Found>({ fields: ['text'], storeFields: ['id', 'chat', 'at'], searchOptions: { prefix: true, combineWith: 'AND' } });
    for (const m of await this.all('messages')) addTo(index, m.id, m);
    return index;
  }
  async commit(writes: Write[]): Promise<void> {
    if (!this.db) throw new Error('the database is closed');
    const t = this.db.transaction([...new Set(writes.map((w) => w.table))], 'readwrite');
    const finished = new Promise<void>((resolve, reject) => {
      t.oncomplete = () => resolve();
      t.onerror = t.onabort = () => reject(t.error ?? new Error('the database did not save'));
    });
    try {
      for (const w of writes) { const s = t.objectStore(w.table); if (w.value === undefined) s.delete(w.key); else s.put(w.value, w.key); }
    } catch (e) {
      finished.catch(() => {});
      t.abort(); // or the browser would save the rows before the bad one
      throw e;
    }
    await finished;
    const index = await this.index;
    if (index) for (const w of writes) if (w.table === 'messages') addTo(index, w.key, w.value as Message | undefined);
  }
  async destroy(): Promise<void> {
    const name = this.db?.name;
    this.db?.close();
    this.db = null;
    this.index = null;
    if (name) await done(indexedDB.deleteDatabase(name));
  }
}
function addTo(index: MiniSearch<Found>, id: string, m: Message | undefined): void {
  if (index.has(id)) index.discard(id);
  const text = m ? searchText(m) : '';
  if (m && text) index.add({ id, chat: m.chat, at: m.at, text });
}
