import { useEffect, useMemo, useState } from 'react';
import { FlatList, Linking, ScrollView, StyleSheet, View } from 'react-native';
import { useSafeAreaInsets } from 'react-native-safe-area-context';
import { useNavigation } from '@react-navigation/native';
import { chatList, chatName, chatRef, clock, describe, firstName, isMuted, tickOf, type CallRow, type ChatKey, type Message } from '@chat/core';
import { useChat, useClient } from '@chat/core/react';
import { attempt, ask } from '../ask.ts';
import { syncContacts } from '../contacts.ts';
import { dayAndTime, shortTime } from '../format.ts';
import { showChat } from '../nav.ts';
import { Icon } from '../ui/icons.tsx';
import { afterSheet, Button, ChatFace, Choices, Empty, IconButton, Row, s, SearchBox, Sheet, Tap, Txt, type Choice } from '../ui/parts.tsx';
import { useColors } from '../ui/theme.ts';
import { ContactRow, mediaIcon, muteChoices, State } from '../ui/rows.tsx';
import { Settings } from './Settings.tsx';

const tabs = [['chats', 'Chats'], ['calls', 'Calls'], ['contacts', 'Contacts'], ['settings', 'Settings']] as const;
type Tab = (typeof tabs)[number][0];

export function Home() {
  const c = useColors(), edge = useSafeAreaInsets();
  const [tab, setTab] = useState<Tab>('chats');
  return (
    <View style={[s.grow, { backgroundColor: c.bg }]}>
      <StatusLine />
      <View style={s.grow}>{tab === 'chats' ? <Chats /> : tab === 'calls' ? <CallList /> : tab === 'contacts' ? <Contacts /> : <Settings />}</View>
      <View style={[p.tabs, { borderColor: c.line, backgroundColor: c.bg, paddingBottom: Math.max(edge.bottom - 6, 8) }]}>
        {tabs.map(([k, label]) => (
          <Tap key={k} accessibilityRole="tab" accessibilityLabel={label} accessibilityState={{ selected: tab === k }} onPress={() => setTab(k)} style={p.tab}>
            <Icon name={k} size={25} color={tab === k ? c.accent : c.soft} />
            <Txt size={11} bold={tab === k} color={tab === k ? c.accent : c.soft} maxFontSizeMultiplier={1.2}>{label}</Txt>
          </Tap>
        ))}
      </View>
    </View>
  );
}

/** Says when the app is not connected, and how far a copy to another device is. */
function StatusLine() {
  const c = useColors(), top = useSafeAreaInsets().top, client = useClient();
  const status = useChat((st) => st.status), t = useChat((st) => st.transfer);
  const [late, setLate] = useState(false);
  useEffect(() => {
    if (status === 'online') return setLate(false);
    const timer = setTimeout(() => setLate(true), 2500); // a short gap is not worth a line
    return () => clearTimeout(timer);
  }, [status]);
  useEffect(() => {
    if (t?.role !== 'sending' || (t.state !== 'finished' && t.state !== 'cancelled')) return;
    const timer = setTimeout(() => client.store.set({ transfer: null }), 4000);
    return () => clearTimeout(timer);
  }, [t, client]);
  const text = t?.role === 'sending' ? (t.state === 'finished' ? 'Your chats were copied to the new device' : t.state === 'cancelled' ? 'The copy to the new device was stopped' : `Copying your chats to the new device, part ${t.done || 1}`)
    : late ? (status === 'replaced' ? 'The app is open on another connection' : 'Connecting…') : null;
  return <View style={{ paddingTop: top, backgroundColor: text ? c.tint : c.bg }}>{text ? <Txt size={13.5} color={c.accent} bold="medium" style={{ textAlign: 'center', paddingVertical: 6 }}>{text}</Txt> : null}</View>;
}

function Top({ title, find, setFind, right, children, label }: { title: string; find?: string; setFind?: (t: string) => void; right?: React.ReactNode; children?: React.ReactNode; label?: string }) {
  return (
    <View style={{ paddingHorizontal: 16, paddingTop: 6, paddingBottom: 8, gap: 10 }}>
      <View style={[s.line, { minHeight: 42 }]}><Txt accessibilityRole="header" size={29} style={{ fontWeight: '700', letterSpacing: -0.4, flex: 1 }}>{title}</Txt>{right}</View>
      {setFind ? <SearchBox value={find ?? ''} onChange={setFind} label={label} /> : null}
      {children}
    </View>
  );
}

// ---- Chats ----

function Chats() {
  const c = useColors(), nav = useNavigation(), client = useClient();
  const [find, setFind] = useState(''), [filter, setFilter] = useState<'all' | 'groups'>('all'), [found, setFound] = useState<Message[]>([]), [menu, setMenu] = useState<ChatKey | null>(null);
  const chats = useChat((st) => chatList(st).map((x) => x.key));
  const names = useChat((st) => Object.fromEntries(chatList(st).map((x) => [x.key, chatName(st, x.key).toLowerCase()])));
  const word = find.trim().toLowerCase();
  const shown = chats.filter((k) => (filter === 'all' || k.startsWith('group:')) && (!word || names[k]?.includes(word)));
  useEffect(() => {
    if (!word) return setFound([]);
    let live = true;
    const t = setTimeout(() => { void client.search(word).then((r) => { if (live) setFound(r); }); }, 150);
    return () => { live = false; clearTimeout(t); };
  }, [word, client]);
  const inGroups = filter === 'groups' ? found.filter((m) => m.chat.startsWith('group:')) : found;
  const rows: ({ chat: ChatKey } | { title: string } | { message: Message })[] = [
    ...(word && shown.length ? [{ title: 'Chats' }] : []), ...shown.map((chat) => ({ chat })),
    ...(inGroups.length ? [{ title: 'Messages' }, ...inGroups.map((message) => ({ message }))] : []),
  ];
  return (
    <>
      <Top title="Chats" find={find} setFind={setFind} label="Search chats and messages" right={<><IconButton icon="group" label="New group" onPress={() => nav.navigate('NewGroup')} /><IconButton icon="addPerson" label="Add a contact" onPress={() => nav.navigate('AddContact')} /></>}>
        <View style={{ flexDirection: 'row', gap: 7 }}>
          {(['all', 'groups'] as const).map((f) => (
            <Tap key={f} accessibilityState={{ selected: filter === f }} onPress={() => setFilter(f)} style={{ borderRadius: 16, paddingHorizontal: 13, paddingVertical: 5, backgroundColor: filter === f ? c.tint : c.field }}>
              <Txt size={13.5} bold={filter === f ? 'medium' : undefined} color={filter === f ? c.accent : c.soft}>{f === 'all' ? 'All' : 'Groups'}</Txt>
            </Tap>
          ))}
        </View>
      </Top>
      <FlatList data={rows} keyboardShouldPersistTaps="handled" keyboardDismissMode="on-drag"
        keyExtractor={(r) => ('chat' in r ? r.chat : 'message' in r ? r.message.id : r.title)}
        renderItem={({ item: r }) => ('chat' in r ? <ChatRow id={r.chat} onLongPress={() => setMenu(r.chat)} /> : 'message' in r ? <FoundRow m={r.message} /> : <Txt size={13.5} soft bold="medium" style={{ paddingHorizontal: 16, paddingTop: 14, paddingBottom: 4 }}>{r.title}</Txt>)}
        ListEmptyComponent={<Empty>{word ? 'Nothing found.' : filter === 'groups' ? 'You are in no groups yet.' : 'No chats yet. Pick someone in Contacts to write the first message.'}</Empty>} />
      <ChatMenu chat={menu} onClose={() => setMenu(null)} />
    </>
  );
}

function ChatRow({ id, onLongPress }: { id: ChatKey; onLongPress: () => void }) {
  const c = useColors(), chat = useChat((st) => st.chats[id]); // a new group has no row yet
  const m = chat?.last, group = id.startsWith('group:');
  const v = useChat((st) => {
    const typing = Object.entries(st.typing[id] ?? {})[0];
    return {
      name: chatName(st, id), at: m?.at ?? st.groups[chatRef(id).id]?.created_at_ms ?? 0, tick: m && m.sender === st.userId && m.content && !m.deleted ? tickOf(st, m) : null,
      typing: typing ? `${group ? `${firstName(st, typing[0])} is ` : ''}${typing[1].kind === 'voice' ? 'recording…' : 'typing…'}` : null,
      text: m ? `${group && m.content && m.sender !== st.userId ? `${firstName(st, m.sender)}: ` : ''}${describe(st, m)}` : group ? st.groups[chatRef(id).id]?.description || 'New group' : '',
    };
  });
  const missed = !!m?.missed;
  return (
    <Row left={<ChatFace chat={id} size={50} />} title={v.name} label={`${v.name}, ${v.typing ?? v.text}`} onPress={() => showChat(id)} onLongPress={onLongPress}
      top={v.at ? <Txt size={12.5} soft>{shortTime(v.at)}</Txt> : null}
      sub={(
        <View style={[s.line, { marginTop: 2, gap: 4 }]}>
          {v.typing ? <Txt size={14.5} color={c.accent} bold="medium" numberOfLines={1} style={s.grow}>{v.typing}</Txt>
            : chat?.draft ? <Txt size={14.5} numberOfLines={1} soft style={s.grow}><Txt size={14.5} color={c.end}>Draft: </Txt>{chat.draft}</Txt>
              : <>{v.tick ? <State tick={v.tick} /> : null}{m?.content?.media && !m.deleted ? <Icon name={mediaIcon[m.content.media.kind]!} size={16} color={c.soft} /> : null}
                <Txt size={14.5} numberOfLines={1} color={missed ? c.end : c.soft} style={s.grow}>{v.text.replace(/\s+/g, ' ')}</Txt></>}
          {isMuted(chat) ? <Icon name="mute" size={16} color={c.soft} /> : null}
        </View>
      )} />
  );
}
function FoundRow({ m }: { m: Message }) {
  const v = useChat((st) => ({ name: chatName(st, m.chat), text: `${m.sender === st.userId ? 'You: ' : m.chat.startsWith('group:') ? `${firstName(st, m.sender)}: ` : ''}${describe(st, m)}` }));
  return <Row left={<ChatFace chat={m.chat} size={44} />} title={v.name} sub={v.text.replace(/\s+/g, ' ')} top={<Txt size={12.5} soft>{shortTime(m.at)}</Txt>} onPress={() => showChat(m.chat, m.id)} />;
}
function ChatMenu({ chat, onClose }: { chat: ChatKey | null; onClose: () => void }) {
  const client = useClient(), nav = useNavigation(), [last, setLast] = useState<ChatKey | null>(null), [mute, setMute] = useState(false);
  useEffect(() => { if (chat) setLast(chat); }, [chat]);
  const muted = useChat((st) => !!last && isMuted(st.chats[last]));
  if (!last) return null;
  const list: Choice[] = [
    muted ? { icon: 'bell', title: 'Unmute', onPress: () => void attempt(() => client.mute(last, null)) } : { icon: 'mute', title: 'Mute', onPress: () => setMute(true) },
    { icon: last.startsWith('group:') ? 'group' : 'contacts', title: last.startsWith('group:') ? 'Group info' : 'Contact info', onPress: () => nav.navigate('Info', { chat: last }) },
    { icon: 'del', title: 'Delete chat', bad: true, onPress: () => ask('Delete this chat?', 'Its messages are deleted from all your devices. Other people keep theirs.', 'Delete', () => void attempt(() => client.deleteChat(last))) },
  ];
  return (
    <>
      <Sheet open={!!chat} onClose={onClose}><Choices list={list} onClose={onClose} /></Sheet>
      <Sheet open={mute} onClose={() => setMute(false)}><Choices list={muteChoices(client, last)} onClose={() => setMute(false)} /></Sheet>
    </>
  );
}

// ---- Calls ----

const outcomes: Record<string, string> = { missed: 'Missed', declined: 'Declined', answered_elsewhere: 'Answered on another device', busy: 'Busy', no_answer: 'No answer', cancelled: 'Cancelled', failed: 'Failed' };
function CallList() {
  const calls = useChat((st) => st.calls);
  return (
    <>
      <Top title="Calls" />
      <FlatList data={calls} keyExtractor={(r) => r.id} renderItem={({ item }) => <CallLine r={item} />} ListEmptyComponent={<Empty>No calls yet. Start one from a chat.</Empty>} />
    </>
  );
}
function CallLine({ r }: { r: CallRow }) {
  const c = useColors(), client = useClient();
  const v = useChat((st) => ({ name: chatName(st, r.chat), mine: r.caller === st.userId }));
  const missed = !v.mine && r.outcome === 'missed';
  return (
    <Row left={<ChatFace chat={r.chat} size={46} />} title={v.name} titleColor={missed ? c.end : undefined} onPress={() => showChat(r.chat)}
      sub={<View style={[s.line, { marginTop: 2, gap: 4 }]}><Icon name={v.mine ? 'outgoing' : 'incoming'} size={14} color={missed ? c.end : c.soft} /><Txt size={14} soft numberOfLines={1} style={s.grow}>{[outcomes[r.outcome] ?? (v.mine ? 'Outgoing' : 'Incoming'), dayAndTime(r.at), r.seconds ? clock(r.seconds) : ''].filter(Boolean).join(', ')}</Txt></View>}
      right={<IconButton icon={r.video ? 'video' : 'calls'} label={`${r.video ? 'Video call' : 'Call'} ${v.name}`} onPress={() => void client.calls.start(r.chat, r.video)} />} />
  );
}

// ---- Contacts ----

function Contacts() {
  const nav = useNavigation(), client = useClient();
  const [find, setFind] = useState(''), [allowed, setAllowed] = useState<boolean | null>(null), [busy, setBusy] = useState(false);
  const contacts = useChat((st) => st.contacts);
  const list = useMemo(() => Object.values(contacts).filter((x) => !find.trim() || x.name.toLowerCase().includes(find.trim().toLowerCase()) || x.phone.includes(find.trim())).sort((a, b) => a.name.localeCompare(b.name)), [contacts, find]);
  useEffect(() => { syncContacts(client, false).then(setAllowed, () => setAllowed(true)); }, [client]);
  const sync = async () => {
    setBusy(true);
    await attempt(async () => { const ok = await syncContacts(client, true); setAllowed(ok); if (!ok) afterSheet(() => void Linking.openSettings()); });
    setBusy(false);
  };
  return (
    <>
      <Top title="Contacts" find={find} setFind={setFind} right={<IconButton icon="addPerson" label="Add a contact" onPress={() => nav.navigate('AddContact')} />} />
      <FlatList data={list} keyExtractor={(x) => x.user_id} keyboardShouldPersistTaps="handled" keyboardDismissMode="on-drag" renderItem={({ item }) => <ContactRow user={item.user_id} />}
        ListEmptyComponent={allowed === null || find ? <Empty>{find ? 'Nothing found.' : ''}</Empty> : <Empty>{allowed ? 'None of your contacts use the app yet. You can add someone by phone number.' : 'Find people from your address book, or add someone by phone number.'}</Empty>}
        ListFooterComponent={allowed === false && !find ? <ScrollView contentContainerStyle={{ padding: 24 }}><Button title="Use my contacts" onPress={sync} busy={busy} /><Txt size={13.5} soft style={{ textAlign: 'center', marginTop: 10 }}>Phone numbers are checked on the server. Names stay on this phone.</Txt></ScrollView> : undefined} />
    </>
  );
}
const p = StyleSheet.create({
  tabs: { flexDirection: 'row', borderTopWidth: StyleSheet.hairlineWidth, paddingTop: 7 },
  tab: { flex: 1, alignItems: 'center', gap: 2 },
});
