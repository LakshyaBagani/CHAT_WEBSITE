import {
  byPlace, searchText, type ChatKey, type Message, type Position, type Storage, type Table, type Tables, type Write,
} from '@chat/core';

/** The few things that the storage needs from SQLite. */
export interface Sql {
  exec(sql: string): Promise<void>;
  run(sql: string, params: (string | number)[]): Promise<void>;
  all<T>(sql: string, params: (string | number | null)[]): Promise<T[]>;
  /** All or nothing. */
  transaction(f: () => Promise<void>): Promise<void>;
  /** Closes the database and deletes its file. */
  remove(): Promise<void>;
}

const schema = `
pragma journal_mode = wal;
pragma synchronous = normal;
create table if not exists rows (name text not null, key text not null, value text not null, primary key (name, key)) without rowid;
create table if not exists messages (n integer primary key, id text not null unique, chat text not null, at integer not null, value text not null);
create index if not exists messages_by_chat on messages (chat, at, id);
create index if not exists messages_by_time on messages (at, id);
create virtual table if not exists words using fts5 (body, tokenize = "unicode61 remove_diacritics 2");
`;
const parse = <T>(rows: { value: string }[]): T[] => rows.map((r) => JSON.parse(r.value) as T);

/** The chats of one user in SQLite, with full text search. */
export class SqliteStorage implements Storage {
  private db: Sql | null = null;
  private user = '';
  private connect: (userId: string) => Promise<Sql>;
  constructor(connect: (userId: string) => Promise<Sql>) { this.connect = connect; }

  private get sql(): Sql { if (!this.db) throw new Error('The database is not open.'); return this.db; }
  async open(userId: string): Promise<void> {
    if (this.db && this.user === userId) return;
    const db = await this.connect(userId);
    await db.exec(schema);
    this.db = db;
    this.user = userId;
  }

  async get<T extends Table>(table: T, key: string): Promise<Tables[T] | undefined> {
    const rows = table === 'messages'
      ? await this.sql.all<{ value: string }>('select value from messages where id = ?', [key])
      : await this.sql.all<{ value: string }>('select value from rows where name = ? and key = ?', [table, key]);
    return parse<Tables[T]>(rows)[0];
  }
  async all<T extends Table>(table: T): Promise<Tables[T][]> { return (await this.entries(table)).map(([, v]) => v); }
  async entries<T extends Table>(table: T): Promise<[string, Tables[T]][]> {
    const rows = table === 'messages'
      ? await this.sql.all<{ key: string; value: string }>('select id as key, value from messages', [])
      : await this.sql.all<{ key: string; value: string }>('select key, value from rows where name = ?', [table]);
    return rows.map((r) => [r.key, JSON.parse(r.value) as Tables[T]]);
  }
  async messages(chat: ChatKey | null, before: Position | null, limit: number): Promise<Message[]> {
    const where = [chat ? 'chat = ?' : '', before ? '(at, id) < (?, ?)' : ''].filter(Boolean).join(' and ');
    const params = [...(chat ? [chat] : []), ...(before ? [before.saved_at_ms, before.message_id] : []), limit];
    return parse<Message>(await this.sql.all(`select value from messages ${where && `where ${where}`} order by at desc, id desc limit ?`, params)).reverse();
  }
  async search(words: string, chat: ChatKey | null, limit: number): Promise<Message[]> {
    const parts = words.match(/[\p{L}\p{N}\p{M}]+/gu);
    if (!parts) return [];
    // Every word, also when only its beginning was typed.
    const query = parts.map((p) => `"${p}"*`).join(' ');
    return parse<Message>(await this.sql.all(
      `select m.value from words w join messages m on m.n = w.rowid where words match ? ${chat ? 'and m.chat = ?' : ''} order by m.at desc, m.id desc limit ?`,
      [query, ...(chat ? [chat] : []), limit],
    )).sort((a, b) => byPlace(b, a));
  }

  async commit(writes: Write[]): Promise<void> {
    // Each kind of change is one statement over a JSON list, which is much faster than a statement for each row.
    const put: unknown[] = [], gone: unknown[] = [], messages: unknown[] = [], ids: string[] = [], goneIds: string[] = [];
    for (const w of new Map(writes.map((w) => [`${w.table}/${w.key}`, w])).values()) {
      if (w.table === 'messages') {
        ids.push(w.key);
        const m = w.value as Message | undefined;
        if (m) messages.push([w.key, m.chat, m.at, JSON.stringify(m), searchText(m)]); else goneIds.push(w.key);
      } else if (w.value === undefined) gone.push([w.table, w.key]);
      else put.push([w.table, w.key, JSON.stringify(w.value)]);
    }
    const db = this.sql;
    await db.transaction(async () => {
      if (gone.length) await db.run('delete from rows where (name, key) in (select value ->> 0, value ->> 1 from json_each(?))', [JSON.stringify(gone)]);
      if (put.length) await db.run(`insert into rows (name, key, value) select value ->> 0, value ->> 1, value ->> 2 from json_each(?) where true
        on conflict (name, key) do update set value = excluded.value`, [JSON.stringify(put)]);
      if (ids.length) await db.run('delete from words where rowid in (select n from messages where id in (select value from json_each(?)))', [JSON.stringify(ids)]);
      if (goneIds.length) await db.run('delete from messages where id in (select value from json_each(?))', [JSON.stringify(goneIds)]);
      if (messages.length) {
        const list = JSON.stringify(messages);
        await db.run(`insert into messages (id, chat, at, value) select value ->> 0, value ->> 1, value ->> 2, value ->> 3 from json_each(?) where true
          on conflict (id) do update set chat = excluded.chat, at = excluded.at, value = excluded.value`, [list]);
        await db.run(`insert into words (rowid, body) select m.n, j.value ->> 4 from json_each(?) j join messages m on m.id = j.value ->> 0 where j.value ->> 4 <> ''`, [list]);
      }
    });
  }
  async destroy(): Promise<void> {
    const db = this.db;
    this.db = null;
    await db?.remove();
  }
}
