import { describe, expect, it } from 'vitest';
import { changed } from '../../src/client.ts';
import { bytesSource, openChunk, plainSize, seal, sealedSize, chunkSize } from '../../src/files.ts';
import { comparePosition, fromBase64, idTime, newId, toBase64 } from '../../src/ids.ts';
import { Outbox } from '../../src/outbox.ts';
import type { Content, LogMessage } from '../../src/protocol.ts';
import { emptyState, tickOf } from '../../src/state.ts';
import type { Message } from '../../src/storage.ts';
import { nodeCrypto, testPlatform } from '../../src/testing.ts';

const say = (text: string): Content => ({ text: { text } });
const chat = 'direct:bob';

describe('ids', () => {
  it('makes growing ids with the time in them', () => {
    const now = Date.now(), ids = Array.from({ length: 5000 }, () => newId(nodeCrypto.random, now));
    expect([...ids].sort()).toEqual(ids);
    expect(new Set(ids).size).toBe(ids.length);
    expect(ids[0]).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
    expect(Math.abs(idTime(ids[0]!)! - now)).toBeLessThan(50);
  });
  it('turns bytes into base64 and back', () => {
    for (let n = 0; n < 40; n++) {
      const b = nodeCrypto.random(n);
      expect(toBase64(b)).toBe(Buffer.from(b).toString('base64'));
      expect(fromBase64(toBase64(b))).toEqual(b);
    }
  });
  it('orders by time, then by id', () => {
    expect(comparePosition({ saved_at_ms: 1, message_id: 'b' }, { saved_at_ms: 2, message_id: 'a' })).toBeLessThan(0);
    expect(comparePosition({ saved_at_ms: 1, message_id: 'b' }, { saved_at_ms: 1, message_id: 'a' })).toBeGreaterThan(0);
    expect(comparePosition(undefined, { saved_at_ms: 1, message_id: 'a' })).toBeLessThan(0);
  });
});

describe('outbox', () => {
  it('chains the messages of a chat', () => {
    const o = new Outbox();
    o.add('1', chat, say('a'), 1); o.add('2', chat, say('b'), 2); o.add('3', 'direct:eve', say('c'), 3);
    expect(o.next(0).map((m) => [m.id, m.prev])).toEqual([['1', null], ['2', '1'], ['3', null]]);
    expect(o.next(1)).toEqual([]);
    o.saved('1');
    expect(o.add('4', chat, say('d'), 4).prev).toBe('2');
  });
  it('sends at most 16 at once', () => {
    const o = new Outbox();
    for (let i = 0; i < 20; i++) o.add(String(i), chat, say('x'), i);
    expect(o.next(0)).toHaveLength(16);
    o.saved('0');
    expect(o.next(0).map((m) => m.id)).toEqual(['16']);
  });
  it('takes a refused message out of the chain', () => {
    const o = new Outbox();
    o.add('1', chat, say('a'), 1); o.add('2', chat, say('b'), 2); o.add('3', chat, say('c'), 3);
    o.saved('1'); o.drop('2');
    expect(o.get('3')!.prev).toBe('1');
    o.drop('3');
    expect(o.lastOf(chat)).toBe('1');
  });
  it('sends again without an answer, and after a new connection at once', () => {
    const o = new Outbox();
    o.add('1', chat, say('a'), 1);
    o.next(0);
    expect(o.next(10_000)).toEqual([]);
    expect(o.next(11_001).map((m) => m.id)).toEqual(['1']);
    o.disconnected();
    expect(o.next(11_002)).toHaveLength(1);
  });
  it('follows the server after prev_missing, but not for ever', () => {
    const o = new Outbox();
    o.restore([{ id: '5', chat, content: say('a'), prev: '4', order: 1 }], { [chat]: '5' });
    o.next(0);
    expect(o.repoint('5', '2', 0)).toBe(true);
    expect(o.next(1)[0]!.prev).toBe('2');
    for (let i = 0; i < 9; i++) o.repoint('5', '2', 0);
    expect(o.repoint('5', '2', 0)).toBe(false);
  });
});

describe('changes of a message', () => {
  const m: Message = { id: 'm', chat, sender: 'bob', at: 10, content: say('one') };
  const by = (id: string, at: number, content: Content, sender_id = 'bob'): LogMessage => ({ message_id: id, chat: { kind: 'direct', id: 'bob' }, sender_id, sender_device_id: 'd', saved_at_ms: at, content });
  const edit = (id: string, at: number, text: string) => by(id, at, { edit: { target_id: 'm', text } });
  it('keeps the later edit in any order', () => {
    const a = edit('a', 20, 'two'), b = edit('b', 30, 'three');
    expect(changed(changed(m, a), b).content!.text!.text).toBe('three');
    expect(changed(changed(m, b), a).content!.text!.text).toBe('three');
  });
  it('lets a delete win over a later edit', () => {
    const d = by('d', 20, { delete: { target_id: 'm' } });
    expect(changed(changed(m, d), edit('b', 30, 'x'))).toMatchObject({ deleted: 'sender' });
    expect(changed(m, by('d', 20, { delete: { target_id: 'm', by_admin: true } }, 'eve')).deleted).toBe('admin');
  });
  it('keeps one reaction for each person', () => {
    const r = (id: string, at: number, emoji: string) => by(id, at, { reaction: { target_id: 'm', emoji } }, 'eve');
    expect(changed(changed(m, r('b', 30, '')), r('a', 20, '👍')).reactions!.eve!.emoji).toBe('');
    expect(changed(m, r('a', 20, '👍')).reactions!.eve!.emoji).toBe('👍');
  });
});

describe('ticks', () => {
  it('counts in a group only when every current member has the message', () => {
    const s = { ...emptyState(), userId: 'me' }, at = (n: number) => ({ saved_at_ms: n, message_id: 'z' });
    s.groups = { g: { group_id: 'g', members: [{ user_id: 'me', role: 'admin' }, { user_id: 'a', role: 'member' }, { user_id: 'b', role: 'member' }] } as any };
    const m: Message = { id: 'm', chat: 'group:g', sender: 'me', at: 10, content: say('x') };
    expect(tickOf(s, m)).toBe('sent');
    s.ticks = { 'group:g|a|read': at(10), 'group:g|b|delivered': at(11) };
    expect(tickOf(s, m)).toBe('delivered');
    s.ticks['group:g|b|read'] = at(9);
    expect(tickOf(s, m)).toBe('delivered');
    s.groups.g!.members.pop(); // b has left
    expect(tickOf(s, m)).toBe('read');
  });
});

describe('encrypted files', () => {
  const p = testPlatform('phone'), key = nodeCrypto.random(32);
  it.each([0, 1, chunkSize - 16, chunkSize - 15, 2 * chunkSize + 5])('opens what it has sealed (%i bytes)', async (n) => {
    const file = nodeCrypto.random(n), chunks = sealedSize(n) / chunkSize;
    const sealed = await seal(p, key, bytesSource(file), 0, Math.ceil(chunks));
    expect(sealed.length).toBe(sealedSize(n));
    expect(plainSize(sealed.length)).toBe(n);
    const out: Uint8Array[] = [];
    for (let i = 0; i < chunks; i++) out.push(await openChunk(p, key, i, i + 1 >= chunks, sealed.subarray(i * chunkSize, (i + 1) * chunkSize)));
    expect(Buffer.concat(out).equals(Buffer.from(file))).toBe(true);
  });
  it('does not open a file that was cut off', async () => {
    const sealed = await seal(p, key, bytesSource(nodeCrypto.random(2 * chunkSize)), 0, 3);
    await expect(openChunk(p, key, 1, true, sealed.subarray(chunkSize, 2 * chunkSize))).rejects.toThrow();
  });
});
