import { useEffect, useMemo, useState } from 'react';
import { FlatList, ScrollView, Switch, View } from 'react-native';
import { useNavigation } from '@react-navigation/native';
import type { NativeStackScreenProps } from '@react-navigation/native-stack';
import { chatRef, firstName, isMuted, mayDo, roleIn, userName, type ChatKey, type Policies, type Policy } from '@chat/core';
import { useChat, useClient } from '@chat/core/react';
import { ask, attempt } from '../ask.ts';
import { dayAndTime, showNumber, toNumber, whileTyping, homePrefix } from '../format.ts';
import { showChat, type Pages } from '../nav.ts';
import { Icon } from '../ui/icons.tsx';
import { Action, Button, Card, ChatFace, Choices, Empty, Face, Field, IconButton, Page, Round, Row, SearchBox, Sheet, Tap, Txt, type Choice } from '../ui/parts.tsx';
import { useColors } from '../ui/theme.ts';
import { ContactRow, muteChoices, seenText } from '../ui/rows.tsx';

type Props<K extends keyof Pages> = NativeStackScreenProps<Pages, K>;

export function Info({ route: { params: { chat } }, navigation }: Props<'Info'>) {
  const { kind, id } = chatRef(chat);
  const client = useClient(), [mute, setMute] = useState(false);
  const until = useChat((st) => st.chats[chat]?.mutedUntil ?? 0), muted = useChat((st) => isMuted(st.chats[chat]));
  const about = useChat((st) => ({ mine: kind === 'direct' && id === st.userId, left: kind === 'group' && st.groups[id]?.left }));
  const removeChat = () => ask('Delete this chat?', 'Its messages are deleted from all your devices. Other people keep theirs.', 'Delete', () => void attempt(() => client.deleteChat(chat)).then((ok) => { if (ok) navigation.popToTop(); }));
  return (
    <Page title={kind === 'group' ? 'Group info' : 'Contact info'} right={kind === 'group' ? <EditButton group={id} /> : null}>
      <ScrollView>
        {kind === 'group' ? <GroupTop group={id} /> : <PersonTop user={id} />}
        {about.left ? null : <Card pad={false}><Action icon={muted ? 'mute' : 'bell'} title={muted ? 'Unmute' : 'Mute'} note={muted ? (until < 0 ? 'Muted' : `Muted until ${dayAndTime(until).replace(/^today at /, '')}`) : undefined} onPress={() => (muted ? void attempt(() => client.mute(chat, null)) : setMute(true))} /></Card>}
        {kind === 'group' ? <GroupPeople group={id} /> : null}
        <Card pad={false}>
          {kind === 'direct' ? <BlockLine user={id} /> : about.left ? null : <Action icon="out" title="Leave group" bad onPress={() => ask('Leave this group?', 'You will not get its messages any more. The chat stays on your phone.', 'Leave', () => void attempt(() => client.leaveGroup(id)))} />}
          <Action icon="del" title="Delete chat" bad onPress={removeChat} />
        </Card>
      </ScrollView>
      <Sheet open={mute} onClose={() => setMute(false)}><Choices list={muteChoices(client, chat)} onClose={() => setMute(false)} /></Sheet>
    </Page>
  );
}
function PersonTop({ user }: { user: string }) {
  const c = useColors(), client = useClient(), nav = useNavigation(), chat = `direct:${user}`;
  const v = useChat((st) => ({ name: userName(st, user), about: st.users[user]?.about, phone: st.contacts[user]?.phone, own: st.users[user]?.display_name, seen: seenText(st.presence[user]) }));
  useEffect(() => client.needUsers([user], true), [client, user]);
  const act = (icon: 'chats' | 'calls' | 'video', title: string, f: () => void) => <Tap accessibilityLabel={title} onPress={f} style={{ alignItems: 'center', gap: 5, width: 82, paddingVertical: 10, borderRadius: 10, backgroundColor: c.field }}><Icon name={icon} color={c.accent} /><Txt size={13} color={c.accent}>{title}</Txt></Tap>;
  return (
    <>
      <Card>
        <View style={{ alignItems: 'center', gap: 4 }}>
          <Face user={user} size={132} />
          <Txt size={22} bold style={{ marginTop: 12, textAlign: 'center' }}>{v.name}</Txt>
          {v.own && v.own !== v.name ? <Txt soft>{v.own}</Txt> : null}
          {v.seen ? <Txt soft>{v.seen}</Txt> : null}
          <View style={{ flexDirection: 'row', gap: 10, marginTop: 14 }}>
            {act('chats', 'Message', () => showChat(chat))}{act('calls', 'Call', () => void client.calls.start(chat, false))}{act('video', 'Video', () => void client.calls.start(chat, true))}
          </View>
        </View>
      </Card>
      {v.about ? <Card title="About"><Txt style={{ lineHeight: 21 }}>{v.about}</Txt></Card> : null}
      {v.phone ? <Card title="Phone number"><Txt selectable>{showNumber(v.phone)}</Txt></Card> : <Card pad={false}><Action icon="addPerson" title="Add to contacts" note="You need their phone number" onPress={() => nav.navigate('AddContact')} /></Card>}
    </>
  );
}
function BlockLine({ user }: { user: string }) {
  const client = useClient(), v = useChat((st) => ({ blocked: !!st.blocked[user], name: firstName(st, user) }));
  return v.blocked ? <Action icon="block" title={`Unblock ${v.name}`} onPress={() => void attempt(() => client.block(user, false))} />
    : <Action icon="block" title={`Block ${v.name}`} bad onPress={() => ask(`Block ${v.name}?`, 'They cannot message or call you any more, and they are not told.', 'Block', () => void attempt(() => client.block(user, true)))} />;
}

// ---- Groups ----

function EditButton({ group }: { group: string }) {
  const nav = useNavigation(), may = useChat((st) => mayDo(st.groups[group], st.userId, 'edit_info_policy'));
  return may ? <IconButton icon="edit" label="Edit group" onPress={() => nav.navigate('EditGroup', { group })} /> : null;
}
function GroupTop({ group }: { group: string }) {
  const nav = useNavigation(), client = useClient(), c = useColors();
  const v = useChat((st) => { const g = st.groups[group]; return { name: g?.name ?? 'Group', text: g?.description, n: g?.members.length ?? 0, left: g?.left, admin: !g?.left && roleIn(g, st.userId) === 'admin' }; });
  useEffect(() => { void client.loadGroup(group).catch(() => {}); }, [client, group]);
  return (
    <>
      <Card>
        <View style={{ alignItems: 'center', gap: 4 }}>
          <ChatFace chat={`group:${group}`} size={112} />
          <Txt size={22} bold style={{ marginTop: 12, textAlign: 'center' }}>{v.name}</Txt>
          <Txt soft>{v.left ? 'You are no longer in this group' : `Group, ${v.n} ${v.n === 1 ? 'member' : 'members'}`}</Txt>
        </View>
      </Card>
      {v.text ? <Card title="Description"><Txt style={{ lineHeight: 21, color: c.ink }}>{v.text}</Txt></Card> : null}
      {v.admin ? <Card pad={false}><Action icon="settings" title="Group settings" note="Who may write, edit and add people" onPress={() => nav.navigate('GroupRules', { group })} /></Card> : null}
    </>
  );
}
function GroupPeople({ group }: { group: string }) {
  const c = useColors(), nav = useNavigation(), client = useClient(), [who, setWho] = useState<string | null>(null), [open, setOpen] = useState(false);
  const g = useChat((st) => st.groups[group]), me = useChat((st) => st.userId), names = useChat((st) => Object.fromEntries((st.groups[group]?.members ?? []).map((m) => [m.user_id, userName(st, m.user_id)])));
  if (!g || g.left) return null;
  const admin = roleIn(g, me) === 'admin';
  const rank = (m: { user_id: string; role: string }) => (m.user_id === me ? 0 : m.role === 'admin' ? 1 : 2);
  const people = [...g.members].sort((a, b) => rank(a) - rank(b) || (names[a.user_id] ?? '').localeCompare(names[b.user_id] ?? ''));
  const role = who ? roleIn(g, who) : undefined, name = who ? names[who] : '';
  const list: Choice[] = who ? [
    { icon: 'chats', title: `Message ${name}`, onPress: () => showChat(`direct:${who}`) },
    { icon: 'contacts', title: 'Contact info', onPress: () => nav.navigate('Info', { chat: `direct:${who}` }) },
    ...(admin ? [
      { icon: 'lock' as const, title: role === 'admin' ? 'Remove as admin' : 'Make admin', onPress: () => void attempt(() => client.setRole(group, who, role === 'admin' ? 'member' : 'admin')) },
      { icon: 'out' as const, title: 'Remove from group', bad: true, onPress: () => ask(`Remove ${name}?`, 'They will not get new messages of this group.', 'Remove', () => void attempt(() => client.removeMember(group, who))) },
    ] : []),
  ] : [];
  return (
    <Card title={`${g.members.length} ${g.members.length === 1 ? 'member' : 'members'}`} pad={false}>
      {mayDo(g, me, 'add_members_policy') ? <Action icon="addPerson" title="Add members" onPress={() => nav.navigate('AddMembers', { group })} /> : null}
      {people.map((m) => <ContactRow key={m.user_id} user={m.user_id} onPress={() => { if (m.user_id !== me) { setWho(m.user_id); setOpen(true); } }}
        right={m.role === 'admin' ? <View style={{ backgroundColor: c.tint, borderRadius: 4, paddingHorizontal: 7, paddingVertical: 2 }}><Txt size={12} color={c.accent}>Admin</Txt></View> : null} />)}
      <Sheet open={open} onClose={() => setOpen(false)}><Choices list={list} onClose={() => setOpen(false)} /></Sheet>
    </Card>
  );
}
export function EditGroup({ route: { params: { group } }, navigation }: Props<'EditGroup'>) {
  const client = useClient(), g = useChat((st) => st.groups[group]);
  const [name, setName] = useState(g?.name ?? ''), [text, setText] = useState(g?.description ?? ''), [busy, setBusy] = useState(false);
  return (
    <Page title="Edit group">
      <ScrollView keyboardShouldPersistTaps="handled"><Card><View style={{ gap: 16 }}>
        <Field label="Name" value={name} onChangeText={setName} maxLength={100} />
        <Field label="Description" value={text} onChangeText={setText} maxLength={500} multiline style={{ minHeight: 90 }} />
        <Button title="Save" busy={busy} disabled={!name.trim()} onPress={async () => { setBusy(true); const ok = await attempt(() => client.updateGroup(group, { name: name.trim(), description: text.trim() })); setBusy(false); if (ok) navigation.goBack(); }} />
      </View></Card></ScrollView>
    </Page>
  );
}
export function GroupRules({ route: { params: { group } } }: Props<'GroupRules'>) {
  const c = useColors(), client = useClient(), g = useChat((st) => st.groups[group]), [busy, setBusy] = useState(false);
  const line = (key: keyof Policies, title: string, note: string) => (
    <Action icon={key === 'send_policy' ? 'chats' : key === 'edit_info_policy' ? 'edit' : 'addPerson'} title={title} note={note}
      right={<Switch accessibilityLabel={title} disabled={busy} value={g?.[key] === 'admins'} trackColor={{ true: c.accent }} onValueChange={async (on) => { setBusy(true); await attempt(() => client.updatePolicies(group, { [key]: (on ? 'admins' : 'all') as Policy })); setBusy(false); }} />} />
  );
  return (
    <Page title="Group settings">
      <Card title="Only admins can" pad={false}>
        {line('send_policy', 'Send messages', 'Others can only read')}
        {line('edit_info_policy', 'Edit the group info', 'Name and description')}
        {line('add_members_policy', 'Add members', 'Others cannot add people')}
      </Card>
    </Page>
  );
}

/** People that can be picked: contacts and everyone with a direct chat. */
function usePeople(find: string, without: string[] = []): string[] {
  const names = useChat((st) => Object.fromEntries([...new Set([...Object.keys(st.contacts), ...Object.keys(st.chats).filter((k) => k.startsWith('direct:')).map((k) => chatRef(k).id)])].filter((u) => u !== st.userId && !st.blocked[u]).map((u) => [u, userName(st, u)])));
  const word = find.trim().toLowerCase(), skip = without.join();
  return useMemo(() => Object.entries(names).filter(([u, n]) => !skip.includes(u) && n.toLowerCase().includes(word)).sort((a, b) => a[1].localeCompare(b[1])).map(([u]) => u), [names, word, skip]);
}
function PickPeople({ picked, setPicked, without }: { picked: string[]; setPicked: (p: string[]) => void; without?: string[] }) {
  const c = useColors(), nav = useNavigation(), [find, setFind] = useState(''), people = usePeople(find, without);
  return (
    <>
      <View style={{ backgroundColor: c.bg, padding: 12, paddingBottom: 8, gap: 10 }}>
        <SearchBox value={find} onChange={setFind} />
        {picked.length ? <ScrollView horizontal showsHorizontalScrollIndicator={false} contentContainerStyle={{ gap: 14 }}>{picked.map((u) => <Chip key={u} user={u} onPress={() => setPicked(picked.filter((x) => x !== u))} />)}</ScrollView> : null}
      </View>
      <FlatList style={{ backgroundColor: c.bg }} data={people} keyExtractor={(u) => u} keyboardShouldPersistTaps="handled" extraData={picked}
        renderItem={({ item: u }) => <ContactRow user={u} right={<Round on={picked.includes(u)} />} onPress={() => setPicked(picked.includes(u) ? picked.filter((x) => x !== u) : [...picked, u])} />}
        ListEmptyComponent={<Empty>{find ? 'Nothing found.' : 'Nobody to add yet.'}</Empty>} ListFooterComponent={<Action icon="addPerson" title="Add someone by phone number" onPress={() => nav.navigate('AddContact')} />} />
    </>
  );
}
function Chip({ user, onPress }: { user: string; onPress: () => void }) {
  const c = useColors(), name = useChat((st) => firstName(st, user));
  return (
    <Tap accessibilityLabel={`Remove ${name}`} onPress={onPress} style={{ alignItems: 'center', width: 54, gap: 3 }}>
      <Face user={user} size={44} /><View style={{ position: 'absolute', right: 0, top: 28, backgroundColor: c.soft, borderRadius: 9, padding: 2, borderWidth: 1.5, borderColor: c.bg }}><Icon name="x" size={11} width={2.6} color={c.bg} /></View><Txt size={12} numberOfLines={1}>{name}</Txt>
    </Tap>
  );
}
export function NewGroup({ navigation }: Props<'NewGroup'>) {
  const c = useColors(), client = useClient(), [step, setStep] = useState(0), [picked, setPicked] = useState<string[]>([]), [name, setName] = useState(''), [text, setText] = useState(''), [busy, setBusy] = useState(false);
  const create = async () => {
    setBusy(true);
    let chat: ChatKey | undefined;
    if (await attempt(async () => { chat = await client.createGroup(name.trim(), text.trim(), picked); })) showChat(chat!);
    setBusy(false);
  };
  if (!step) return (
    <Page title="New group" right={<Tap disabled={!picked.length} onPress={() => setStep(1)} hitSlop={8} style={{ paddingHorizontal: 10 }}><Txt color={c.accent} bold size={16}>Next</Txt></Tap>}><PickPeople picked={picked} setPicked={setPicked} /></Page>
  );
  return (
    <Page title="New group">
      <ScrollView keyboardShouldPersistTaps="handled">
        <Card><View style={{ gap: 16 }}>
          <Field label="Group name" value={name} onChangeText={setName} maxLength={100} autoFocus />
          <Field label="Description" value={text} onChangeText={setText} maxLength={500} multiline placeholder="You can leave this empty" />
          <Button title="Create group" busy={busy} disabled={!name.trim()} onPress={create} />
          <Button title="Change members" plain onPress={() => setStep(0)} />
        </View></Card>
        <Card title={`You and ${picked.length} ${picked.length === 1 ? 'person' : 'people'}`} pad={false}>{picked.map((u) => <ContactRow key={u} user={u} onPress={() => navigation.navigate('Info', { chat: `direct:${u}` })} />)}</Card>
      </ScrollView>
    </Page>
  );
}
export function AddMembers({ route: { params: { group } }, navigation }: Props<'AddMembers'>) {
  const c = useColors(), client = useClient(), there = useChat((st) => (st.groups[group]?.members ?? []).map((m) => m.user_id)), [picked, setPicked] = useState<string[]>([]), [busy, setBusy] = useState(false);
  const add = async () => { setBusy(true); const ok = await attempt(() => client.addMembers(group, picked)); setBusy(false); if (ok) navigation.goBack(); };
  return <Page title="Add members" right={<Tap disabled={!picked.length || busy} onPress={add} hitSlop={8} style={{ paddingHorizontal: 10 }}><Txt color={c.accent} bold size={16}>Add</Txt></Tap>}><PickPeople picked={picked} setPicked={setPicked} without={there} /></Page>;
}

export function AddContact({ navigation }: Props<'AddContact'>) {
  const client = useClient(), [name, setName] = useState(''), [phone, setPhone] = useState(homePrefix), [busy, setBusy] = useState(false), [error, setError] = useState<string | null>(null);
  const number = toNumber(phone);
  const add = async () => {
    setBusy(true); setError(null);
    await attempt(async () => {
      if (number === client.store.get().me?.phone) return setError('This is your own number.');
      if (await client.addContact(name.trim(), number!)) navigation.goBack(); else setError('Nobody with this number uses the app.');
    });
    setBusy(false);
  };
  return (
    <Page title="Add a contact" close>
      <ScrollView keyboardShouldPersistTaps="handled"><Card><View style={{ gap: 16 }}>
        <Field label="Name" value={name} onChangeText={setName} maxLength={100} autoFocus autoComplete="off" textContentType="none" />
        <Field label="Phone number" value={phone} onChangeText={(t) => { setError(null); setPhone(whileTyping(t)); }} keyboardType="phone-pad" error={error} autoComplete="off" textContentType="none" />
        <Button title="Add contact" busy={busy} disabled={!name.trim() || !number} onPress={add} />
        <Txt size={13.5} soft>The name stays on your phone and your linked browsers.</Txt>
      </View></Card></ScrollView>
    </Page>
  );
}

export function Forward({ route: { params: { chat, message } }, navigation }: Props<'Forward'>) {
  const c = useColors(), client = useClient(), [picked, setPicked] = useState<ChatKey[]>([]), [find, setFind] = useState(''), [busy, setBusy] = useState(false);
  const m = useChat((st) => st.windows[chat]?.messages.find((x) => x.id === message));
  const chats = useChat((st) => { // chats first, then contacts without a chat
    const keys = [...Object.values(st.chats).filter((x) => x.last).sort((a, b) => b.last!.at - a.last!.at).map((x) => x.key), ...Object.keys(st.groups).map((g) => `group:${g}`), ...Object.keys(st.contacts).map((u) => `direct:${u}`)];
    return [...new Set(keys)].filter((k) => { const r = chatRef(k); return r.kind === 'group' ? mayDo(st.groups[r.id], st.userId, 'send_policy') : !st.blocked[r.id]; });
  });
  const names = useChat((st) => Object.fromEntries(chats.map((k) => { const r = chatRef(k); return [k, r.kind === 'group' ? st.groups[r.id]?.name ?? 'Group' : userName(st, r.id)]; })));
  const send = async () => {
    if (!m) return;
    setBusy(true);
    const ok = await attempt(() => client.forward(m, picked));
    setBusy(false);
    if (ok) { if (picked.length === 1) showChat(picked[0]!); else navigation.goBack(); }
  };
  return (
    <Page title="Forward to" close right={<Tap disabled={!picked.length || busy || !m} onPress={send} hitSlop={8} style={{ paddingHorizontal: 10 }}><Txt color={c.accent} bold size={16}>{busy ? 'Sending…' : 'Send'}</Txt></Tap>}>
      <View style={{ backgroundColor: c.bg, padding: 12 }}><SearchBox value={find} onChange={setFind} /></View>
      <FlatList style={{ backgroundColor: c.bg }} data={chats.filter((k) => names[k]!.toLowerCase().includes(find.trim().toLowerCase()))} keyExtractor={(k) => k} extraData={picked} keyboardShouldPersistTaps="handled"
        renderItem={({ item: k }) => <Row left={<ChatFace chat={k} size={44} />} title={names[k]!} right={<Round on={picked.includes(k)} />} onPress={() => setPicked(picked.includes(k) ? picked.filter((x) => x !== k) : picked.length < 5 ? [...picked, k] : picked)} />}
        ListEmptyComponent={<Empty>Nothing found.</Empty>} />
    </Page>
  );
}
