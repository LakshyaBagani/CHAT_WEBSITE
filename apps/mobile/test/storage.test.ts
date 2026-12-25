import Database from 'better-sqlite3';
import { beforeEach, describe, expect, it } from 'vitest';
import type { Message, Write } from '@chat/core';
import { SqliteStorage, type Sql } from '../src/platform/storage.ts';

function memory(): Sql {
  const db = new Database(':memory:');
  return {
    exec: async (sql) => void db.exec(sql),
    run: async (sql, params) => void db.prepare(sql).run(...params),
    all: async (sql, params) => db.prepare(sql).all(...params) as never,
    async transaction(f) { db.exec('begin'); try { await f(); db.exec('commit'); } catch (e) { db.exec('rollback'); throw e; } },
    remove: async () => void db.close(),
  };
}
const message = (id: string, chat: string, at: number, text: string): Message => ({ id, chat, sender: 'u1', at, content: { text: { text } } });
const put = (m: Message): Write => ({ table: 'messages', key: m.id, value: m });

describe('the database of the phone', () => {
  let s: SqliteStorage, connections: number;
  beforeEach(async () => { connections = 0; s = new SqliteStorage(async () => { connections++; return memory(); }); await s.open('me'); });

  it('keeps, changes and removes rows', async () => {
    await s.commit([{ table: 'chats', key: 'direct:a', value: { key: 'direct:a', latest: {}, read: {} } }, { table: 'known', key: 'm1', value: 5 }, { table: 'meta', key: 'flag', value: false }]);
    expect(await s.get('known', 'm1')).toBe(5);
    expect(await s.get('meta', 'flag')).toBe(false);
    await s.commit([{ table: 'known', key: 'm1', value: 6 }, { table: 'chats', key: 'direct:a', value: undefined }]);
    expect(await s.entries('known')).toEqual([['m1', 6]]);
    expect(await s.all('chats')).toEqual([]);
    expect(await s.get('chats', 'direct:a')).toBeUndefined();
  });
  it('gives messages page by page, the oldest first', async () => {
    await s.commit([put(message('c', 'g', 2, 'three')), put(message('a', 'g', 1, 'one')), put(message('b', 'g', 2, 'two')), put(message('x', 'other', 3, 'x'))]);
    expect((await s.messages('g', null, 2)).map((m) => m.id)).toEqual(['b', 'c']);
    expect((await s.messages('g', { saved_at_ms: 2, message_id: 'c' }, 10)).map((m) => m.id)).toEqual(['a', 'b']);
    expect((await s.messages(null, null, 10)).map((m) => m.id)).toEqual(['a', 'b', 'c', 'x']);
  });
  it('finds every word by its beginning, without accents', async () => {
    await s.commit([put(message('a', 'g', 1, 'Dinner at the café, 7 pm')), put(message('b', 'h', 2, 'dinner is ready'))]);
    const found = async (words: string, chat: string | null = null) => (await s.search(words, chat, 10)).map((m) => m.id);
    expect(await found('din')).toEqual(['b', 'a']);
    expect(await found('cafe DINNER')).toEqual(['a']);
    expect(await found('dinner', 'h')).toEqual(['b']);
    expect(await found('dinner tomorrow')).toEqual([]);
    expect(await found('" OR * -')).toEqual([]);
  });
  it('forgets the words of edited and deleted messages', async () => {
    await s.commit([put(message('a', 'g', 1, 'monday')), put(message('b', 'g', 2, 'monday too'))]);
    await s.commit([put(message('a', 'g', 1, 'friday')), put({ ...message('b', 'g', 2, ''), content: undefined, deleted: 'sender' })]);
    expect(await s.search('monday', null, 10)).toEqual([]);
    expect((await s.search('friday', null, 10)).map((m) => m.id)).toEqual(['a']);
    await s.commit([{ table: 'messages', key: 'a', value: undefined }]);
    expect(await s.search('friday', null, 10)).toEqual([]);
    expect(await s.get('messages', 'a')).toBeUndefined();
  });
  it('saves all or nothing', async () => {
    await expect(s.commit([{ table: 'known', key: 'k', value: 1 }, put({ ...message('a', 'g', 1, 'x'), at: null as never })])).rejects.toThrow();
    expect(await s.get('known', 'k')).toBeUndefined();
  });
  it('saves the last of two changes of one row', async () => {
    await s.commit([put(message('a', 'g', 1, 'old')), put(message('a', 'g', 1, 'new'))]);
    expect((await s.search('new', null, 10)).length).toBe(1);
    expect(await s.search('old', null, 10)).toEqual([]);
  });
  it('is empty after it was destroyed', async () => {
    await s.commit([{ table: 'known', key: 'k', value: 1 }]);
    await s.open('me');
    expect(connections).toBe(1);
    await s.destroy();
    await s.open('me');
    expect(await s.entries('known')).toEqual([]);
  });
  it('saves a part of a history copy fast', async () => {
    const start = Date.now();
    await s.commit(Array.from({ length: 5000 }, (_, i) => put(message(`m${i}`, 'g', i, `message number ${i}`))));
    expect((await s.messages('g', null, 1))[0]!.id).toBe('m4999');
    expect(Date.now() - start).toBeLessThan(3000);
  });
});
