import 'fake-indexeddb/auto';
import { IDBFactory } from 'fake-indexeddb';
import { beforeEach, describe, expect, test } from 'vitest';
import { bytesSource, type Message, type Storage } from '@chat/core';
import { nodeCrypto } from '@chat/core/testing';
import { BrowserFiles } from '../../src/platform/files.ts';
import { browserCrypto } from '../../src/platform/index.ts';
import { BrowserStorage } from '../../src/platform/storage.ts';

beforeEach(() => { globalThis.indexedDB = new IDBFactory(); });
const m = (id: string, at: number, text: string, chat = 'direct:a'): Message => ({ id, at, chat, sender: 'a', content: { text: { text } } });
const save = (s: Storage, ...list: Message[]) => s.commit(list.map((x) => ({ table: 'messages', key: x.id, value: x })));
const ids = async (p: Promise<Message[]>) => (await p).map((x) => x.id);

describe('the database', () => {
  test('gives the newest messages before a place, the oldest first', async () => {
    const s = new BrowserStorage();
    await s.open('u');
    await save(s, m('1', 10, 'a'), m('2', 20, 'b'), m('3', 20, 'c'), m('4', 30, 'd'), m('5', 25, 'other', 'direct:b'));
    expect(await ids(s.messages('direct:a', null, 2))).toEqual(['3', '4']);
    expect(await ids(s.messages('direct:a', { saved_at_ms: 20, message_id: '3' }, 10))).toEqual(['1', '2']);
    expect(await ids(s.messages(null, null, 10))).toEqual(['1', '2', '3', '5', '4']);
    expect(await ids(s.messages(null, { saved_at_ms: 25, message_id: '5' }, 2))).toEqual(['2', '3']);
    expect(await ids(s.messages('direct:c', null, 2))).toEqual([]);
  });
  test('finds words, and follows edits and deletes', async () => {
    const s = new BrowserStorage();
    await s.open('u');
    await save(s, m('1', 10, 'The train leaves at noon'), m('2', 20, 'Training on Monday'), m('3', 30, 'train', 'direct:b'));
    expect(await ids(s.search('train', null, 10))).toEqual(['3', '2', '1']);
    expect(await ids(s.search('TRAIN noon', 'direct:a', 10))).toEqual(['1']);
    await save(s, m('1', 10, 'The bus leaves at noon'), { ...m('2', 20, ''), content: undefined, deleted: 'sender' });
    expect(await ids(s.search('train', 'direct:a', 10))).toEqual([]);
    expect(await ids(s.search('bus', null, 10))).toEqual(['1']);
  });
  test('saves all of a change or nothing', async () => {
    const s = new BrowserStorage();
    await s.open('u');
    await expect(s.commit([{ table: 'users', key: 'a', value: { user_id: 'a' } }, { table: 'chats', key: 'b', value: { cannot: () => {} } }])).rejects.toThrow();
    expect(await s.all('users')).toEqual([]);
  });
  test('keeps users apart and deletes everything of one', async () => {
    const s = new BrowserStorage();
    await s.open('u');
    await save(s, m('1', 10, 'hello'));
    await s.open('v');
    expect(await s.all('messages')).toEqual([]);
    await s.open('u');
    expect(await s.entries('messages')).toHaveLength(1);
    await s.destroy();
    await s.open('u');
    expect(await s.all('messages')).toEqual([]);
  });
});

test('files are written in pieces, renamed and removed', async () => {
  const f = new BrowserFiles();
  const sink = await f.create('a', 'text/plain');
  await sink.write(new Uint8Array([1, 2]));
  await sink.write(new Uint8Array([3]));
  expect(await f.open('a')).toBeNull();
  await sink.close();
  await f.rename('a', 'b');
  expect(await f.open('a')).toBeNull();
  const s = (await f.open('b'))!;
  expect([s.size, [...await s.read(1, 2)]]).toEqual([3, [2, 3]]);
  await f.put('c', bytesSource(new Uint8Array(3)), 'x/y');
  await f.remove('b');
  expect(await f.url('b')).toBeNull();
  await f.clear();
  expect(await f.open('c')).toBeNull();
});

test('the browser and the phone encrypt in the same way', async () => {
  const key = browserCrypto.random(32), nonce = new Uint8Array(12), aad = new Uint8Array([1]), plain = browserCrypto.random(1000);
  const sealed = await browserCrypto.encrypt(key, nonce, aad, plain);
  expect(Buffer.from(sealed)).toEqual(Buffer.from(await nodeCrypto.encrypt(key, nonce, aad, plain)));
  expect(Buffer.from(await browserCrypto.decrypt(key, nonce, aad, sealed))).toEqual(Buffer.from(plain));
  await expect(browserCrypto.decrypt(key, nonce, new Uint8Array([0]), sealed)).rejects.toThrow();
  const a = browserCrypto.sha256(), b = nodeCrypto.sha256();
  for (const h of [a, b]) { h.update(plain); h.update(sealed); }
  expect(Buffer.from(await a.digest())).toEqual(Buffer.from(await b.digest()));
});
