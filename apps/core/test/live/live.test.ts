import { afterAll, describe, expect, it } from 'vitest';
import { chatList, describe as line, tickOf, bytesSource, type Client, type Message } from '../../src/index.ts';
import { newPhone, newWebsite, nodeCrypto, until, type MemoryFiles } from '../../src/testing.ts';

// These need the local stack: make up.

const open: Client[] = [];
const phone = async (name: string) => { const c = await newPhone(name); open.push(c); return c; };
afterAll(async () => { await Promise.all(open.map((c) => c.close())); });

const me = (c: Client) => c.store.get().userId;
const direct = (c: Client) => `direct:${me(c)}`;
const saved = (c: Client, id: string): Promise<Message | undefined> => c.platform.storage.get('messages', id);
const arrives = async (c: Client, id: string) => { await until('a message', () => saved(c, id)); return (await saved(c, id))!; };
const tick = async (c: Client, id: string) => tickOf(c.store.get(), (await saved(c, id))!);

describe('messages', () => {
  it('sends, ticks, edits, reacts, replies and deletes', async () => {
    const [a, b] = await Promise.all([phone('Asha'), phone('Bilal')]);
    const id = await a.sendText(direct(b), 'Hello');
    expect((await arrives(b, id)).content!.text!.text).toBe('Hello');
    await until('the double tick', async () => (await tick(a, id)) === 'delivered');
    expect(await tick(a, id)).toBe('delivered');
    await b.openChat(direct(a));
    await until('the blue tick', async () => (await tick(a, id)) === 'read');
    await until('the name', () => chatList(b.store.get())[0] && b.store.get().users[me(a)]?.display_name === 'Asha');

    await a.edit((await saved(a, id))!, 'Hello there');
    await until('the edit', async () => (await saved(b, id))!.content!.text!.text === 'Hello there' && (await saved(b, id))!.edited);
    await b.react((await saved(b, id))!, '👍');
    await until('the reaction', async () => (await saved(a, id))!.reactions?.[me(b)]?.emoji === '👍');
    expect(a.store.get().pending).toEqual({});
    const reply = await b.sendText(direct(a), 'Hi', { reply: (await saved(b, id))! });
    expect((await arrives(a, reply)).content!.reply_to).toMatchObject({ message_id: id, snippet: 'Hello there' });
    expect((await a.search('hel ther')).map((m) => m.id)).toEqual([id]);

    await a.remove((await saved(a, id))!);
    await until('the delete', async () => (await saved(b, id))!.deleted === 'sender');
    expect(line(b.store.get(), (await saved(b, id))!)).toBe('This message was deleted');
    expect(await a.search('hello')).toEqual([]);
  });

  it('keeps the order of messages that were written offline', async () => {
    const [a, b] = await Promise.all([phone('Asha'), phone('Bilal')]);
    a.connection.stop();
    const ids: string[] = [];
    for (let i = 0; i < 25; i++) ids.push(await a.sendText(direct(b), `Message ${i}`));
    expect(await tick(a, ids[0]!)).toBe('sending');
    a.connection.start();
    await until('all of them', async () => (await b.platform.storage.messages(direct(a), null, 100)).length === 25);
    expect((await b.platform.storage.messages(direct(a), null, 100)).map((m) => m.id)).toEqual(ids);
    await until('all answers', async () => (await a.platform.storage.all('outbox')).length === 0);
    expect((await a.platform.storage.messages(direct(b), null, 100)).map((m) => m.id)).toEqual(ids);
  });

  it('receives what came while it was away, after a restart from its database', async () => {
    const [a, b] = await Promise.all([phone('Asha'), phone('Bilal')]);
    const first = await a.sendText(direct(b), 'one');
    await arrives(b, first);
    await b.close();
    const second = await a.sendText(direct(b), 'two');
    await b.start();
    await arrives(b, second);
    expect((await b.platform.storage.messages(direct(a), null, 10)).map((m) => m.content!.text!.text)).toEqual(['one', 'two']);
  });

  it('blocks, mutes, deletes a chat and shows typing', async () => {
    const [a, b] = await Promise.all([phone('Asha'), phone('Bilal')]);
    await arrives(b, await a.sendText(direct(b), 'hi'));
    await b.openChat(direct(a));
    await until('her presence', () => b.store.get().presence[me(a)]?.online);
    await a.openChat(direct(b));
    a.sendTyping(direct(b), 'text');
    await until('typing', () => b.store.get().typing[direct(a)]?.[me(a)]);
    await b.mute(direct(a), 'always');
    expect(b.store.get().chats[direct(a)]!.mutedUntil).toBe(-1);
    await b.block(me(a), true);
    const lost = await a.sendText(direct(b), 'are you there?');
    await until('a single tick', async () => (await tick(a, lost)) === 'sent');
    const refused = await b.sendText(direct(a), 'no');
    await until('the refusal', async () => (await tick(b, refused)) === 'failed');
    expect((await saved(b, refused))!.reason).toBe('you_blocked_user');
    await b.block(me(a), false);
    await b.retry((await saved(b, refused))!);
    await arrives(a, refused);
    expect(await saved(b, lost)).toBeUndefined();
    await until('the answer', async () => (await tick(b, refused)) !== 'sending');
    await b.deleteChat(direct(a));
    expect(await b.platform.storage.messages(direct(a), null, 10)).toEqual([]);
    expect(await saved(a, refused)).toBeDefined();
  });
});

describe('groups', () => {
  it('creates, changes and leaves a group', async () => {
    const [a, b, c] = await Promise.all([phone('Asha'), phone('Bilal'), phone('Chitra')]);
    const key = await a.createGroup('Trip', 'Tents', [me(b)]), id = key.slice(6);
    await until('the group', () => b.store.get().groups[id]?.members.length === 2);
    const hello = await b.sendText(key, `@Asha hi`, { mentions: [me(a)] });
    expect((await arrives(a, hello)).content!.mentions).toEqual([me(a)]);
    await a.addMembers(id, [me(c)]);
    await until('the new member', () => c.store.get().groups[id]?.members.length === 3 && b.store.get().groups[id]?.members.length === 3);
    const all = await a.sendText(key, 'Welcome');
    await Promise.all([arrives(b, all), arrives(c, all)]);
    await until('the ticks of both', async () => (await tick(a, all)) === 'delivered');
    await a.updatePolicies(id, { send_policy: 'admins' });
    const no = await b.sendText(key, 'may I?');
    await until('the refusal', async () => (await saved(b, no))!.reason === 'admins_only');
    await a.setRole(id, me(b), 'admin');
    await a.updateGroup(id, { name: 'Himachal trip' });
    await until('the new name', () => c.store.get().groups[id]?.name === 'Himachal trip');
    await a.removeMember(id, me(c));
    await until('the removal', () => c.store.get().groups[id]?.left);
    await b.leaveGroup(id);
    await until('him to be gone', () => a.store.get().groups[id]?.members.length === 1);
    const events = async () => (await a.platform.storage.messages(key, null, 50)).filter((m) => m.event).map((m) => line(a.store.get(), m));
    await until('the line about him', async () => (await events()).includes('Bilal left'));
    expect(await events()).toContain('You added Chitra');
  });
});

describe('files', () => {
  it('sends an encrypted file in parts and opens it', async () => {
    const [a, b] = await Promise.all([phone('Asha'), phone('Bilal')]);
    const file = nodeCrypto.random(9_500_000);
    const id = await a.sendFile(direct(b), { kind: 'document', source: bytesSource(file), mime: 'application/pdf', name: 'report.pdf', caption: 'read this' });
    const m = await arrives(b, id);
    expect(m.content!.media).toMatchObject({ file_name: 'report.pdf', caption: 'read this' });
    const url = await b.file(m);
    expect(Buffer.from((b.platform.files as MemoryFiles).data.get(url.slice(7))!).equals(Buffer.from(file))).toBe(true);
    expect((await b.search('report')).length).toBe(1);
    await b.forward(m, [direct(a)]);
    await until('the forwarded file', async () => (await a.platform.storage.messages(direct(b), null, 10)).some((x) => x.content?.forwarded));
    const photo = nodeCrypto.random(3000);
    await a.setAvatar(photo);
    b.needUsers([me(a)], true);
    await until('the photo', () => { b.needUsers([me(a)], true); return b.store.get().users[me(a)]?.avatar_file_id; });
    expect(await b.avatar(b.store.get().users[me(a)]!.avatar_file_id!)).toContain('avatar-');
  });
});

describe('devices', () => {
  it('links a website, copies the chats and asks the phone for an old file', async () => {
    const [a, b] = await Promise.all([phone('Asha'), phone('Bilal')]);
    const old = await b.sendText(direct(a), 'before the website');
    await arrives(a, old);
    await a.matchContacts([{ name: 'Bilal from work', phone: b.number }]);
    const web = await newWebsite(a);
    open.push(web);
    await until('the old chat', () => saved(web, old));
    await until('the end of the copy', () => web.store.get().transfer?.state === 'finished' && a.store.get().transfer?.state === 'finished');
    expect(web.store.get().contacts[me(b)]?.name).toBe('Bilal from work');
    const fresh = await web.sendText(direct(b), 'from the website');
    await Promise.all([arrives(b, fresh), arrives(a, fresh)]);
    await b.openChat(direct(a));
    const reply = await b.sendText(direct(a), 'to both');
    await Promise.all([arrives(web, reply), arrives(a, reply)]);
    await web.openChat(direct(b));
    await until('read on the phone too', () => a.store.get().chats[direct(b)]?.read[me(b)]?.message_id === reply);

    // A file that only the phone has.
    const bytes = nodeCrypto.random(2000), lost = nodeCrypto.random(1), mid = await a.sendFile(direct(b), { kind: 'photo', source: bytesSource(bytes), mime: 'image/jpeg', name: 'p.jpg' });
    await until('the photo to be sent', async () => (await tick(a, mid)) !== 'uploading' && (await tick(a, mid)) !== 'sending');
    const m = structuredClone(await arrives(web, mid)), gone = `00000000-0000-4000-8000-0000000000${lost[0]!.toString(16).padStart(2, '0')}`;
    const real = m.content!.media!.file_id;
    (a.platform.files as MemoryFiles).data.set(gone, bytes);
    await a.platform.storage.commit([{ table: 'messages', key: mid, value: { ...m, content: { media: { ...m.content!.media!, file_id: gone } } } }]);
    m.content!.media!.file_id = gone;
    expect(real).not.toBe(gone);
    const url = await web.file(m);
    expect(Buffer.from((web.platform.files as MemoryFiles).data.get(url.slice(7))!).equals(Buffer.from(bytes))).toBe(true);

    await a.loadDevices();
    await a.removeDevice(web.store.get().deviceId);
    await until('the website to be logged out', () => web.store.get().phase === 'signed_out');
    expect(web.store.get().ended).toBe('removed');
  });
});

describe('calls', () => {
  it('rings, answers and ends a direct call, and notes a missed one', async () => {
    const [a, b] = await Promise.all([phone('Asha'), phone('Bilal')]);
    await a.calls.start(direct(b), false);
    await until('the ringing', () => b.store.get().call?.incoming && a.store.get().call?.heard);
    await b.calls.accept();
    expect(b.store.get().call?.phase).toBe('connecting');
    a.calls.hangUp();
    await until('the end', () => b.store.get().call?.phase === 'ended');
    await until('the screen to close', () => !a.store.get().call && !b.store.get().call);
    await a.calls.start(direct(b), true);
    await until('the second call', () => b.store.get().call?.video);
    a.calls.hangUp();
    await until('the missed call', async () => (await b.platform.storage.messages(direct(a), null, 10)).some((m) => m.missed?.video));
    expect(b.store.get().calls[0]!.outcome).toBe('missed');
    await until('quiet', () => !a.store.get().call && !b.store.get().call);
    await b.calls.start(direct(a), false);
    await until('it to ring', () => a.store.get().call?.incoming);
    a.calls.decline();
    await until('the answer', () => b.store.get().call?.text === 'Call declined');
  });
});
