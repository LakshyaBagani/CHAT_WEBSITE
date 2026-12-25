import { memo, useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { ActivityIndicator, FlatList, Keyboard, KeyboardAvoidingView, Platform, ScrollView, StyleSheet, TextInput, View } from 'react-native';
import { useSafeAreaInsets } from 'react-native-safe-area-context';
import { useNavigation } from '@react-navigation/native';
import type { NativeStackScreenProps } from '@react-navigation/native-stack';
import * as Clipboard from 'expo-clipboard';
import * as Haptics from 'expo-haptics';
import { RecordingPresets, requestRecordingPermissionsAsync, useAudioRecorder, useAudioRecorderState } from 'expo-audio';
import { chatRef, clock, describe, firstName, mayChange, mayDo, refusal, userName, withPending, type ChatKey, type Message } from '@chat/core';
import { useChat, useClient } from '@chat/core/react';
import { ask, attempt } from '../ask.ts';
import { dayOf, sameDay } from '../format.ts';
import { forget, pickDocuments, pickMedia, recorded, takePhoto } from '../media.ts';
import type { Pages } from '../nav.ts';
import { forPlaying, forRecording } from '../sound.ts';
import { Icon } from '../ui/icons.tsx';
import { afterSheet, Button, ChatFace, Choices, Face, IconButton, s, Sheet, Tap, Txt, type Choice } from '../ui/parts.tsx';
import { useColors } from '../ui/theme.ts';
import { Bubble, Quote } from './Bubble.tsx';
import { seenText } from '../ui/rows.tsx';

const emojis = ['👍', '❤️', '😂', '😮', '🙏'];
interface Line { m: Message; first: boolean; day: string | null }

export function ChatPage({ route: { params: { chat, at } } }: NativeStackScreenProps<Pages, 'Chat'>) {
  const c = useColors(), client = useClient(), nav = useNavigation(), list = useRef<FlatList<Line>>(null);
  const [chosen, setChosen] = useState<Message | null>(null), [menu, setMenu] = useState(false), [reply, setReply] = useState<Message | null>(null), [editing, setEditing] = useState<Message | null>(null);
  const [marked, setMarked] = useState<string | null>(null), [far, setFar] = useState(false);
  const group = chat.startsWith('group:');
  const w = useChat((st) => st.windows[chat]), pending = useChat((st) => st.pending);

  useEffect(() => {
    void client.openChat(chat);
    return () => { if (client.store.get().open === chat) void client.openChat(null); };
  }, [client, chat]);

  // The list is upside down: the newest message is the first line.
  const lines = useMemo(() => {
    const st = client.store.get(), out: Line[] = [];
    let before: Message | undefined;
    for (const x of w?.messages ?? []) {
      const m = pending[x.id] ? withPending(st, x) : x, day = !before || !sameDay(before.at, m.at) ? dayOf(m.at) : null;
      out.push({ m, day, first: !!day || !before?.content && !before?.deleted || before.sender !== m.sender });
      before = x;
    }
    return out.reverse();
  }, [w, pending, client]);
  const now = useRef(lines);
  now.current = lines;

  const jump = useCallback(async (id: string) => {
    if (!(await client.loadUntil(chat, id))) return client.notify('This message is not on this phone.');
    setTimeout(() => {
      const index = now.current.findIndex((l) => l.m.id === id);
      if (index < 0) return;
      list.current?.scrollToIndex({ index, viewPosition: 0.5, animated: true });
      setMarked(id);
      setTimeout(() => setMarked(null), 1600);
    }, 60);
  }, [client, chat]);
  const jumped = useRef(false);
  useEffect(() => { if (at && w && !jumped.current) { jumped.current = true; void jump(at); } }, [at, w, jump]);

  // What I just sent is always shown, also when I was reading older messages.
  const own = lines[0]?.m.status && lines[0].m.status !== 'failed' ? lines[0].m.id : null;
  useEffect(() => { if (own) list.current?.scrollToOffset({ offset: 0, animated: true }); }, [own]);

  const choose = useCallback((m: Message) => { void Haptics.impactAsync(Haptics.ImpactFeedbackStyle.Light).catch(() => {}); setChosen(m); setMenu(true); }, []);
  const stop = useCallback(() => { setReply(null); setEditing(null); }, []);

  return (
    <KeyboardAvoidingView behavior="padding" style={[s.grow, { backgroundColor: c.ground }]}>
      <Head chat={chat} />
      <View style={s.grow}>
        <FlatList ref={list} inverted data={lines} keyExtractor={(l) => l.m.id} contentContainerStyle={{ paddingHorizontal: 12, paddingVertical: 8, flexGrow: 1 }}
          renderItem={({ item: l }) => <LineView l={l} group={group} marked={marked === l.m.id} onChoose={choose} onJump={jump} />}
          onEndReached={() => { if (w?.more) void client.loadOlder(chat); }} onEndReachedThreshold={0.6} initialNumToRender={18} windowSize={11} keyboardShouldPersistTaps="handled" keyboardDismissMode="interactive"
          maintainVisibleContentPosition={far ? { minIndexForVisible: 1 } : undefined} onScroll={(e) => setFar(e.nativeEvent.contentOffset.y > 260)} scrollEventThrottle={100}
          onScrollToIndexFailed={({ index, averageItemLength }) => { list.current?.scrollToOffset({ offset: index * averageItemLength, animated: false }); setTimeout(() => list.current?.scrollToIndex({ index, viewPosition: 0.5, animated: false }), 120); }}
          ListHeaderComponent={<Typing chat={chat} />}
          ListEmptyComponent={w ? <View style={{ transform: [Platform.OS === 'android' ? { scale: -1 } : { scaleY: -1 }], alignItems: 'center', paddingTop: 40 }}><Note>No messages here yet</Note></View> : undefined}
          ListFooterComponent={w?.more ? <ActivityIndicator color={c.soft} style={{ padding: 14 }} /> : undefined} />
        {far ? <Tap accessibilityLabel="Go to the newest message" onPress={() => list.current?.scrollToOffset({ offset: 0, animated: true })} style={[p.jump, { backgroundColor: c.bg }]}><Icon name="down" color={c.soft} /></Tap> : null}
      </View>
      <Foot chat={chat} reply={reply} editing={editing} stop={stop} />
      <MessageMenu m={chosen} open={menu} onClose={() => setMenu(false)} onReply={(m) => { setEditing(null); setReply(m); }} onEdit={(m) => { setReply(null); setEditing(m); }} onForward={(m) => nav.navigate('Forward', { chat, message: m.id })} />
    </KeyboardAvoidingView>
  );
}

function Head({ chat }: { chat: ChatKey }) {
  const c = useColors(), top = useSafeAreaInsets().top, nav = useNavigation(), client = useClient(), { kind, id } = chatRef(chat);
  const v = useChat((st) => {
    const typing = Object.entries(st.typing[chat] ?? {})[0], g = kind === 'group' ? st.groups[id] : undefined;
    const doing = typing ? `${g ? `${firstName(st, typing[0])} is ` : ''}${typing[1].kind === 'voice' ? 'recording…' : 'typing…'}` : null;
    return {
      name: g?.name ?? (kind === 'group' ? 'Group' : userName(st, id)), doing, canCall: kind === 'direct' ? !st.blocked[id] : !!g && !g.left,
      sub: doing ?? (g ? g.members.map((m) => (m.user_id === st.userId ? 'You' : firstName(st, m.user_id))).join(', ') : seenText(st.presence[id])), call: g && !g.left && !st.call ? st.groupCalls[id] : undefined,
    };
  });
  return (
    <View style={{ backgroundColor: c.bg }}>
      <View style={[p.head, { paddingTop: top, height: 54 + top, borderColor: c.line }]}>
        <IconButton icon="back" label="Back" onPress={() => nav.goBack()} style={{ width: 34 }} />
        <Tap accessibilityLabel={`${v.name}, info`} onPress={() => nav.navigate('Info', { chat })} style={[s.grow, s.line, { gap: 10 }]}>
          <ChatFace chat={chat} size={38} />
          <View style={s.grow}><Txt size={16.5} bold numberOfLines={1} maxFontSizeMultiplier={1.2}>{v.name}</Txt>{v.sub ? <Txt size={12.5} numberOfLines={1} color={v.doing ? c.accent : c.soft} maxFontSizeMultiplier={1.2}>{v.sub}</Txt> : null}</View>
        </Tap>
        {v.canCall ? <><IconButton icon="video" label="Video call" size={25} onPress={() => void client.calls.start(chat, true)} /><IconButton icon="calls" label="Call" onPress={() => void client.calls.start(chat, false)} /></> : null}
      </View>
      {v.call ? (
        <View style={[s.line, { gap: 10, paddingHorizontal: 16, paddingVertical: 8, borderBottomWidth: StyleSheet.hairlineWidth, borderColor: c.line }]}>
          <Icon name={v.call.video ? 'video' : 'calls'} size={18} color={c.accent} /><Txt style={s.grow}>Group call</Txt>
          <Tap onPress={() => void client.calls.join(id)} style={{ backgroundColor: c.accent, borderRadius: 16, paddingHorizontal: 16, paddingVertical: 6 }}><Txt size={14} bold color={c.accentInk}>Join</Txt></Tap>
        </View>
      ) : null}
    </View>
  );
}

function Note({ children }: { children: string }) {
  const c = useColors();
  return <View style={[p.note, { backgroundColor: c.in }]}><Txt size={12.5} soft style={{ textAlign: 'center' }}>{children}</Txt></View>;
}
const LineView = memo(function LineView({ l, group, marked, onChoose, onJump }: { l: Line; group: boolean; marked: boolean; onChoose: (m: Message) => void; onJump: (id: string) => void }) {
  const c = useColors(), text = useChat((st) => (l.m.event || l.m.missed ? describe(st, l.m) : ''));
  return (
    <View>
      {l.day ? <Note>{l.day}</Note> : null}
      <View style={marked ? { backgroundColor: c.tint, marginHorizontal: -12, paddingHorizontal: 12 } : undefined}>{text ? <Note>{text}</Note> : <Bubble m={l.m} first={l.first} group={group} onChoose={onChoose} onJump={onJump} />}</View>
    </View>
  );
}, (a, b) => a.l.m === b.l.m && a.l.first === b.l.first && a.l.day === b.l.day && a.marked === b.marked && a.group === b.group && a.onChoose === b.onChoose && a.onJump === b.onJump);

function Typing({ chat }: { chat: ChatKey }) {
  const c = useColors(), who = useChat((st) => Object.keys(st.typing[chat] ?? {}));
  if (!who.length) return null;
  return (
    <View accessible accessibilityLabel="Typing" style={{ flexDirection: 'row', gap: 6, marginTop: 8, alignItems: 'flex-end' }}>
      {chat.startsWith('group:') ? who.slice(0, 3).map((u) => <Face key={u} user={u} size={26} />) : null}
      <View style={{ backgroundColor: c.in, borderRadius: 8, borderTopLeftRadius: 0, paddingHorizontal: 13, paddingVertical: 11, flexDirection: 'row', gap: 4 }}>{[0.9, 0.6, 0.35].map((o) => <View key={o} style={{ width: 7, height: 7, borderRadius: 4, backgroundColor: c.soft, opacity: o }} />)}</View>
    </View>
  );
}

function MessageMenu({ m, open, onClose, onReply, onEdit, onForward }: { m: Message | null; open: boolean; onClose: () => void; onReply: (m: Message) => void; onEdit: (m: Message) => void; onForward: (m: Message) => void }) {
  const c = useColors(), client = useClient();
  const mine = useChat((st) => (m ? st.windows[m.chat]?.messages.find((x) => x.id === m.id)?.reactions?.[st.userId]?.emoji : undefined));
  if (!m) return null;
  const st = client.store.get(), may = mayChange(st, m), text = m.content?.text?.text ?? m.content?.media?.caption;
  const failed = m.status === 'failed', sent = !m.status;
  const list: Choice[] = [
    ...(failed ? [{ icon: 'send' as const, title: 'Send again', onPress: () => void attempt(() => client.retry(m)) }] : []),
    ...(sent ? [{ icon: 'reply' as const, title: 'Reply', onPress: () => onReply(m) }, { icon: 'forward' as const, title: 'Forward', onPress: () => onForward(m) }] : []),
    ...(text ? [{ icon: 'copy' as const, title: 'Copy', onPress: () => void Clipboard.setStringAsync(text) }] : []),
    ...(may.edit ? [{ icon: 'edit' as const, title: 'Edit', onPress: () => onEdit(m) }] : []),
    ...(may.remove ? [{ icon: 'del' as const, title: 'Delete for everyone', bad: true, onPress: () => ask('Delete this message?', 'It is deleted for everyone in this chat.', 'Delete', () => void attempt(() => client.remove(m))) }] : []),
    ...(!sent ? [{ icon: 'del' as const, title: failed ? 'Delete' : 'Do not send', bad: true, onPress: () => void attempt(() => client.discard(m)) }] : []),
  ];
  return (
    <Sheet open={open} onClose={onClose}>
      {failed ? <Txt color={c.end} style={{ paddingHorizontal: 22, paddingVertical: 8 }}>{refusal(m.reason)}</Txt> : null}
      {sent ? (
        <View style={{ flexDirection: 'row', justifyContent: 'space-around', paddingHorizontal: 12, paddingBottom: 8, marginBottom: 4, borderBottomWidth: StyleSheet.hairlineWidth, borderColor: c.line }}>
          {emojis.map((e) => <Tap key={e} accessibilityLabel={mine === e ? `Remove ${e}` : `React with ${e}`} onPress={() => { onClose(); void client.react(m, mine === e ? '' : e); }} style={{ padding: 8, borderRadius: 24, backgroundColor: mine === e ? c.tint : 'transparent' }}><Txt size={28} allowFontScaling={false}>{e}</Txt></Tap>)}
        </View>
      ) : null}
      <Choices list={list} onClose={onClose} />
    </Sheet>
  );
}

// ---- Writing ----

function Foot({ chat, reply, editing, stop }: { chat: ChatKey; reply: Message | null; editing: Message | null; stop: () => void }) {
  const c = useColors(), client = useClient(), { kind, id } = chatRef(chat), bottom = useSafeAreaInsets().bottom;
  const why = useChat((st) => (kind === 'direct' ? (st.blocked[id] ? 'blocked' : null) : !st.groups[id] ? null : st.groups[id].left ? 'left' : mayDo(st.groups[id], st.userId, 'send_policy') ? null : 'admins'));
  if (!why) return <Composer key={chat} chat={chat} reply={reply} editing={editing} stop={stop} />;
  return (
    <View style={{ backgroundColor: c.rail, borderTopWidth: StyleSheet.hairlineWidth, borderColor: c.line, paddingTop: 12, paddingBottom: bottom + 12, paddingHorizontal: 20 }}>
      <Txt soft style={{ textAlign: 'center' }}>{why === 'blocked' ? 'You blocked this contact.' : why === 'left' ? 'You are no longer in this group.' : 'Only admins can send messages here.'}</Txt>
      {why === 'blocked' ? <Button title="Unblock" plain onPress={() => void attempt(() => client.block(id, false))} /> : null}
    </View>
  );
}

/** True while the keyboard is there. On Android it can go away while the field keeps the focus. */
function useKeyboard(): boolean {
  const [open, setOpen] = useState(false);
  useEffect(() => {
    const when = Platform.OS === 'ios' ? 'Will' : 'Did';
    const on = [Keyboard.addListener(`keyboard${when}Show`, () => setOpen(true)), Keyboard.addListener(`keyboard${when}Hide`, () => setOpen(false))];
    return () => on.forEach((x) => x.remove());
  }, []);
  return open;
}

function Composer({ chat, reply, editing, stop }: { chat: ChatKey; reply: Message | null; editing: Message | null; stop: () => void }) {
  const c = useColors(), client = useClient(), nav = useNavigation(), bottom = useSafeAreaInsets().bottom, box = useRef<React.ComponentRef<typeof TextInput>>(null);
  const [text, setText] = useState(() => client.store.get().chats[chat]?.draft ?? ''), [attach, setAttach] = useState(false), [recording, setRecording] = useState(false), open = useKeyboard();
  const mentioned = useRef(new Map<string, string>()), saved = useRef(''), latest = useRef(text);
  latest.current = text;

  useEffect(() => {
    if (!editing) return;
    saved.current = latest.current;
    setText(editing.content?.text?.text ?? '');
    for (const u of editing.content?.mentions ?? []) mentioned.current.set(u, client.store.get().users[u]?.display_name ?? '');
    afterSheet(() => box.current?.focus());
    return () => setText(saved.current);
  }, [editing, client]);
  useEffect(() => { if (reply) afterSheet(() => box.current?.focus()); }, [reply]);
  // Keeps what was typed, also when the app is closed.
  useEffect(() => { if (editing) return; const t = setTimeout(() => void client.setDraft(chat, text), 500); return () => clearTimeout(t); }, [text, editing, chat, client]);
  useEffect(() => () => { client.sendTyping(chat, 'stopped'); void client.setDraft(chat, latest.current); }, [chat, client]);

  // "@" and the beginning of a name offers the members of the group.
  const at = /(^|\s)@([\p{L}\p{N}]*)$/u.exec(text);
  const people = useChat((st) => (!at || !chat.startsWith('group:') ? [] : (st.groups[chatRef(chat).id]?.members ?? []).map((m) => m.user_id).filter((u) => u !== st.userId && st.users[u]?.display_name && `${userName(st, u)} ${st.users[u].display_name}`.toLowerCase().includes(at[2]!.toLowerCase())).slice(0, 5)));
  const mention = (u: string) => {
    const name = client.store.get().users[u]!.display_name;
    mentioned.current.set(u, name);
    setText(text.slice(0, text.length - at![2]!.length) + `${name} `);
  };
  const send = () => {
    const t = text.trim();
    if (!t) return;
    const mentions = [...mentioned.current].filter(([, name]) => name && t.includes(`@${name}`)).map(([u]) => u);
    if (editing) {
      if (t !== editing.content?.text?.text) void client.edit(editing, t, mentions);
      return stop();
    }
    void client.sendText(chat, t, { reply: reply ?? undefined, mentions });
    client.sendTyping(chat, 'stopped');
    mentioned.current.clear();
    setText('');
    stop();
  };
  const files = async (f: () => ReturnType<typeof pickMedia>) => {
    let r: Awaited<ReturnType<typeof pickMedia>> = [];
    await attempt(async () => { r = await f(); });
    if (r.length) { nav.navigate('SendFiles', { chat, files: r, reply: reply?.id }); stop(); }
  };
  const documents = () => attempt(async () => { for (const d of await pickDocuments()) await client.sendFile(chat, d, reply ?? undefined); stop(); });
  const about = editing ?? reply;
  if (recording) return <Recorder chat={chat} onClose={() => setRecording(false)} reply={reply} stop={stop} />;
  return (
    <View style={{ backgroundColor: c.rail, borderTopWidth: StyleSheet.hairlineWidth, borderColor: c.line, paddingBottom: open ? 7 : Math.max(bottom, 7) }}>
      {people.length ? <ScrollView keyboardShouldPersistTaps="handled" style={{ maxHeight: 210, backgroundColor: c.bg }}>{people.map((u) => <Person key={u} user={u} onPress={() => mention(u)} />)}</ScrollView> : null}
      {about ? <View style={[s.line, { paddingLeft: 12, paddingTop: 8, paddingRight: 4 }]}><View style={s.grow}><Quote chat={chat} sender={about.sender} text={describe(client.store.get(), about)} title={editing ? 'Edit message' : undefined} /></View><IconButton icon="x" label="Cancel" color={c.soft} onPress={stop} /></View> : null}
      <View style={{ flexDirection: 'row', alignItems: 'flex-end', gap: 2, paddingHorizontal: 6, paddingTop: 7 }}>
        {editing ? <View style={{ width: 8 }} /> : <IconButton icon="plus" size={26} label="Attach" onPress={() => setAttach(true)} />}
        <TextInput ref={box} accessibilityLabel="Message" placeholder="Message" placeholderTextColor={c.soft} value={text} multiline maxLength={4096} maxFontSizeMultiplier={1.4}
          onChangeText={(t) => { setText(t); if (!editing) client.sendTyping(chat, t ? 'text' : 'stopped'); }} style={[p.input, { backgroundColor: c.bg, color: c.ink, borderColor: c.line }]} />
        {text.trim() ? <Tap accessibilityLabel={editing ? 'Save' : 'Send'} onPress={send} style={[p.send, { backgroundColor: c.accent }]}><Icon name={editing ? 'check' : 'send'} size={20} color={c.accentInk} /></Tap>
          : <IconButton icon="mic" size={25} label="Record a voice message" onPress={() => setRecording(true)} />}
      </View>
      <Sheet open={attach} onClose={() => setAttach(false)}><Choices onClose={() => setAttach(false)} list={[
        { icon: 'photo', title: 'Photos and videos', onPress: () => void files(pickMedia) }, { icon: 'camera', title: 'Camera', onPress: () => void files(takePhoto) }, { icon: 'doc', title: 'Document', onPress: () => void documents() },
      ]} /></Sheet>
    </View>
  );
}
function Person({ user, onPress }: { user: string; onPress: () => void }) {
  const name = useChat((st) => userName(st, user));
  return <Tap accessibilityLabel={`Mention ${name}`} onPress={onPress} style={[s.line, { gap: 11, paddingHorizontal: 14, paddingVertical: 7 }]}><Face user={user} size={30} /><Txt>{name}</Txt></Tap>;
}

function Recorder({ chat, onClose, reply, stop }: { chat: ChatKey; onClose: () => void; reply: Message | null; stop: () => void }) {
  const c = useColors(), client = useClient(), bottom = useSafeAreaInsets().bottom;
  const recorder = useAudioRecorder({ ...RecordingPresets.HIGH_QUALITY, numberOfChannels: 1, sampleRate: 44100, bitRate: 64000 }), now = useAudioRecorderState(recorder, 200);
  const done = useRef(false), length = useRef(0), close = useRef(onClose);
  close.current = onClose;
  if (now.durationMillis) length.current = now.durationMillis;
  useEffect(() => {
    let live = true;
    void attempt(async () => {
      if (!(await requestRecordingPermissionsAsync()).granted) { close.current(); throw new Error('Allow the microphone in your settings to record.'); }
      await forRecording();
      await recorder.prepareToRecordAsync();
      if (live) recorder.record();
    });
    const typing = setInterval(() => client.sendTyping(chat, 'voice'), 1000);
    return () => { live = false; clearInterval(typing); client.sendTyping(chat, 'stopped'); void forPlaying().catch(() => {}); };
  }, [recorder, client, chat]);
  const finish = async (send: boolean) => {
    if (done.current) return;
    done.current = true;
    if (!send) onClose(); // at once, even when the microphone has not started yet
    await attempt(async () => {
      const ms = Math.max(length.current, recorder.currentTime * 1000);
      await recorder.stop();
      const uri = recorder.uri;
      if (send && uri && ms > 500) { await client.sendFile(chat, recorded(uri, ms), reply ?? undefined); stop(); }
      if (uri) forget(uri);
    });
    if (send) onClose();
  };
  return (
    <View style={{ backgroundColor: c.rail, borderTopWidth: StyleSheet.hairlineWidth, borderColor: c.line, paddingTop: 7, paddingHorizontal: 6, paddingBottom: Math.max(bottom, 7), flexDirection: 'row', alignItems: 'center', gap: 8 }}>
      <IconButton icon="del" label="Cancel the recording" color={c.end} onPress={() => void finish(false)} />
      <View style={{ width: 9, height: 9, borderRadius: 5, backgroundColor: now.isRecording ? c.end : c.soft }} />
      <Txt size={17} style={[s.grow, { fontVariant: ['tabular-nums'] }]}>{clock(now.durationMillis / 1000)}</Txt>
      <Tap accessibilityLabel="Send the voice message" onPress={() => void finish(true)} style={[p.send, { backgroundColor: c.accent }]}><Icon name="send" size={20} color={c.accentInk} /></Tap>
    </View>
  );
}

const p = StyleSheet.create({
  head: { flexDirection: 'row', alignItems: 'center', gap: 2, paddingLeft: 4, paddingRight: 6, borderBottomWidth: StyleSheet.hairlineWidth },
  note: { alignSelf: 'center', borderRadius: 7, paddingHorizontal: 11, paddingVertical: 4, marginVertical: 8, maxWidth: '86%' },
  jump: { position: 'absolute', right: 14, bottom: 12, width: 40, height: 40, borderRadius: 20, alignItems: 'center', justifyContent: 'center', shadowColor: '#000', shadowOpacity: 0.18, shadowRadius: 6, shadowOffset: { width: 0, height: 2 }, elevation: 4 },
  input: { flex: 1, borderRadius: 20, borderWidth: StyleSheet.hairlineWidth, minHeight: 40, maxHeight: 130, paddingHorizontal: 14, paddingTop: Platform.OS === 'ios' ? 10 : 8, paddingBottom: Platform.OS === 'ios' ? 10 : 8, fontSize: 16, lineHeight: 20 },
  send: { width: 40, height: 40, borderRadius: 20, alignItems: 'center', justifyContent: 'center', marginHorizontal: 2 },
});
