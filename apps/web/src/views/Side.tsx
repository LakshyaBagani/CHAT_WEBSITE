import { chatKey, chatList, chatName, chatRef, clock, describe, firstName, isMuted, tickOf, userName, withPending, type CallRow, type ChatKey, type Message } from '@chat/core';
import { useChat, useClient } from '@chat/core/react';
import { useEffect, useMemo, useState } from 'react';
import { Icon } from './icons.tsx';
import { NewGroup } from './Group.tsx';
import { Settings } from './Settings.tsx';
import { shortTime, when } from './time.ts';
import { ChatFace, Dialog, Face, Line, Name, Search, Tick, useChatName, usePeople, useUi } from './ui.tsx';

export type Tab = 'chats' | 'calls' | 'contacts' | 'settings';
export const tabs: { id: Tab; name: string }[] = [{ id: 'chats', name: 'Chats' }, { id: 'calls', name: 'Calls' }, { id: 'contacts', name: 'Contacts' }, { id: 'settings', name: 'Settings' }];

export function Side({ tab, setTab }: { tab: Tab; setTab(t: Tab): void }) {
  return <section className="side" aria-label={tabs.find((t) => t.id === tab)!.name}>
    <Transfer />
    <Connection />
    {tab === 'chats' && <Chats toContacts={() => setTab('contacts')} />}
    {tab === 'calls' && <CallList />}
    {tab === 'contacts' && <Contacts />}
    {tab === 'settings' && <Settings />}
  </section>;
}

function Connection() {
  const status = useChat((s) => s.status);
  const [late, setLate] = useState(false);
  useEffect(() => { setLate(false); if (status === 'online') return; const t = setTimeout(() => setLate(true), 1500); return () => clearTimeout(t); }, [status]);
  if (status === 'online' || !late) return null;
  return <p className="strip" role="status">{navigator.onLine ? 'Connecting…' : 'No internet connection'}<small>Messages are sent when you are back online.</small></p>;
}
function Transfer() {
  const t = useChat((s) => s.transfer);
  const [hidden, setHidden] = useState('');
  useEffect(() => { if (t?.state !== 'finished') return; const x = setTimeout(() => setHidden(t.id), 4000); return () => clearTimeout(x); }, [t?.id, t?.state]);
  if (!t || hidden === t.id || t.state === 'waiting') return null;
  if (t.state === 'cancelled') return <p className="strip" role="status">Some chats were not copied<small>Link this browser again to copy them.</small><button className="ib" onClick={() => setHidden(t.id)} aria-label="Close"><Icon name="x" /></button></p>;
  return <p className="strip" role="status">{t.state === 'finished' ? 'Your chats are here' : 'Copying your chats…'}<small>{t.state === 'finished' ? '' : 'Keep the app open on your phone.'}</small>
    <progress value={t.state === 'finished' ? 1 : t.total ? t.done / t.total : undefined} /></p>;
}

function Chats({ toContacts }: { toContacts(): void }) {
  const client = useClient(), ui = useUi();
  const [find, setFind] = useState(''), [filter, setFilter] = useState<'all' | 'groups'>('all'), [group, setGroup] = useState(false);
  const [found, setFound] = useState<Message[]>([]);
  const keys = useChat((s) => {
    const f = find.trim().toLowerCase();
    return chatList(s).filter((c) => (filter === 'all' || c.key.startsWith('group:')) && chatName(s, c.key).toLowerCase().includes(f)).map((c) => c.key);
  });
  const others = usePeople(find).filter((p) => find.trim() && filter === 'all' && !keys.includes(`direct:${p}`));
  useEffect(() => {
    if (!find.trim()) return setFound([]);
    let on = true;
    const t = setTimeout(() => { void client.search(find).then((r) => { if (on) setFound(r); }); }, 120);
    return () => { on = false; clearTimeout(t); };
  }, [client, find]);
  const messages = found.filter((m) => filter === 'all' || m.chat.startsWith('group:'));
  return (
    <>
      <header>
        <div className="line"><h1 className="grow">Chats</h1>
          <button className="ib" onClick={() => setGroup(true)} aria-label="New group" title="New group"><Icon name="group" /></button>
          <button className="ib" onClick={toContacts} aria-label="New chat" title="New chat"><Icon name="newChat" /></button></div>
        <Search value={find} onChange={setFind} label="Search chats and messages" />
        <div className="chips">{(['all', 'groups'] as const).map((f) => <button key={f} aria-pressed={filter === f} onClick={() => setFilter(f)}>{f === 'all' ? 'All' : 'Groups'}</button>)}</div>
      </header>
      <div className="list">
        {keys.map((k) => <ChatRow key={k} chat={k} />)}
        {others.length > 0 && <h2 className="part">Contacts</h2>}
        {others.map((p) => <Line key={p} face={<Face user={p} size={48} />} name={<Name user={p} />} onClick={() => ui.open(`direct:${p}`)} />)}
        {messages.length > 0 && <h2 className="part">Messages</h2>}
        {messages.map((m) => <Found key={m.id} m={m} words={find} />)}
        {!keys.length && !others.length && !messages.length && (find ? <p className="empty">No results for “{find}”</p>
          : <p className="empty">{filter === 'groups' ? 'You are not in a group yet.' : 'Your chats will be here.'}<br /><button className="txt" onClick={() => (filter === 'groups' ? setGroup(true) : toContacts())}>{filter === 'groups' ? 'Create a group' : 'Start a chat'}</button></p>)}
      </div>
      {group && <NewGroup onClose={() => setGroup(false)} />}
    </>
  );
}
function ChatRow({ chat }: { chat: ChatKey }) {
  const ui = useUi(), name = useChatName(chat);
  const r = useChat((s) => {
    const c = s.chats[chat], last = c?.last && withPending(s, c.last), group = chat.startsWith('group:'), typing = Object.entries(s.typing[chat] ?? {})[0];
    return {
      open: s.open === chat, muted: isMuted(c), draft: s.open === chat ? undefined : c?.draft, at: last?.at,
      typing: typing && `${group ? `${firstName(s, typing[0])} is ` : ''}${typing[1].kind === 'voice' ? 'recording…' : 'typing…'}`,
      tick: last?.content && last.sender === s.userId ? tickOf(s, last) : null,
      text: last ? `${group && last.content && last.sender !== s.userId ? `${firstName(s, last.sender)}: ` : ''}${describe(s, last)}` : group ? s.groups[chatRef(chat).id]?.description || 'New group' : '',
    };
  });
  return (
    <button className="row" onClick={() => ui.open(chat)} aria-current={r.open || undefined} data-chat={chat}>
      <ChatFace chat={chat} size={48} />
      <span className="in"><span className="grow">
        <span className="line"><span className="name grow cut">{name}</span>{r.at && <time>{shortTime(r.at)}</time>}</span>
        <span className="line sub">
          {r.typing ? <span className="ty grow cut">{r.typing}</span>
            : r.draft ? <span className="grow cut"><b className="draft">Draft:</b> {r.draft}</span>
            : <>{r.tick && <Tick state={r.tick} />}<span className="grow cut">{r.text}</span></>}
          {r.muted && <Icon name="mute" label="Muted" />}
        </span>
      </span></span>
    </button>
  );
}
function Found({ m, words }: { m: Message; words: string }) {
  const ui = useUi(), name = useChatName(m.chat);
  const text = useChat((s) => `${m.sender === s.userId ? 'You: ' : m.chat.startsWith('group:') ? `${firstName(s, m.sender)}: ` : ''}${around(describe(s, m), words)}`);
  return <Line face={<ChatFace chat={m.chat} size={48} />} name={name} sub={<><span className="grow cut">{text}</span><time>{shortTime(m.at)}</time></>} onClick={() => ui.open(m.chat, m.id)} />;
}
/** The part of a long text where the first word is. */
function around(text: string, words: string): string {
  const i = text.toLowerCase().indexOf(words.trim().split(/\s+/)[0]!.toLowerCase());
  return i > 30 ? `…${text.slice(i - 15)}` : text;
}

export const callText = (c: CallRow, me: string): string => {
  const out = c.caller === me;
  if (c.outcome === 'answered') return `${out ? 'Outgoing' : 'Incoming'}, ${clock(c.seconds)}`;
  return out ? ({ declined: 'Declined', busy: 'Busy', no_answer: 'No answer' }[c.outcome] ?? 'Not answered') : c.outcome === 'answered_elsewhere' ? 'Answered on another device' : c.outcome === 'declined' ? 'Declined' : 'Missed';
};
function CallList() {
  const client = useClient();
  const { calls, me } = useChat((s) => ({ calls: s.calls, me: s.userId }));
  const [find, setFind] = useState('');
  const names = useChat((s) => s.calls.map((c) => chatName(s, c.chat)));
  const shown = useMemo(() => calls.filter((_, i) => names[i]?.toLowerCase().includes(find.trim().toLowerCase())).slice(0, 200), [calls, names, find]);
  return (
    <>
      <header><h1>Calls</h1><Search value={find} onChange={setFind} label="Search calls" /></header>
      <div className="list">
        {shown.map((c) => {
          const text = callText(c, me);
          return <Line key={c.id} face={<ChatFace chat={c.chat} size={48} />} name={<span className={text === 'Missed' ? 'missed' : ''}><ChatName chat={c.chat} /></span>} sub={`${text}, ${when(c.at)}`}
            end={<button className="ib" onClick={() => void client.calls.start(c.chat, c.video)} aria-label={c.video ? 'Video call' : 'Voice call'}><Icon name={c.video ? 'video' : 'calls'} /></button>} />;
        })}
        {!shown.length && <p className="empty">{find ? 'No results' : 'Your calls will be here.'}</p>}
      </div>
    </>
  );
}
const ChatName = ({ chat }: { chat: ChatKey }) => <>{useChatName(chat)}</>;

function Contacts() {
  const ui = useUi();
  const [find, setFind] = useState('');
  const people = usePeople(find);
  return (
    <>
      <header><h1>Contacts</h1><Search value={find} onChange={setFind} label="Search contacts" /></header>
      <div className="list">
        {people.map((p) => <Contact key={p} user={p} onClick={() => ui.open(chatKey({ kind: 'direct', id: p }))} />)}
        {!people.length && <p className="empty">{find ? 'No results' : 'Your contacts come from your phone.'}</p>}
      </div>
    </>
  );
}
function Contact({ user, onClick }: { user: string; onClick(): void }) {
  const { name, about } = useChat((s) => ({ name: userName(s, user), about: s.users[user]?.about || s.contacts[user]?.phone || '' }));
  return <Line face={<Face user={user} size={44} />} name={name} sub={<span className="cut">{about}</span>} onClick={onClick} />;
}

export function Forward({ m, onClose }: { m: Message; onClose(): void }) {
  const client = useClient(), ui = useUi();
  const [find, setFind] = useState(''), [to, setTo] = useState<ChatKey[]>([]), [busy, setBusy] = useState(false);
  const chats = useChat((s) => {
    const list = chatList(s).map((c) => c.key), f = find.trim().toLowerCase();
    const people = Object.keys(s.contacts).map((u) => `direct:${u}`).filter((k) => !list.includes(k) && k !== `direct:${s.userId}`);
    return [...list.filter((k) => !k.startsWith('group:') || !s.groups[chatRef(k).id]?.left), ...people].filter((k) => chatName(s, k).toLowerCase().includes(f));
  });
  return (
    <Dialog title="Forward to" onClose={onClose}>
      <div className="pad"><Search value={find} onChange={setFind} label="Search chats" /></div>
      <div className="list pick">
        {chats.map((k) => <label key={k} className="row"><ChatFace chat={k} size={40} /><span className="in"><span className="grow name cut"><ChatName chat={k} /></span>
          <input type="checkbox" checked={to.includes(k)} onChange={() => setTo(to.includes(k) ? to.filter((x) => x !== k) : [...to, k])} /></span></label>)}
        {!chats.length && <p className="empty">No results</p>}
      </div>
      <footer><button className="btn" disabled={!to.length || busy} onClick={async () => {
        setBusy(true);
        try { await client.forward(m, to); onClose(); if (to.length === 1) ui.open(to[0]!); else ui.toast(`Forwarded to ${to.length} chats`); } catch (e) { setBusy(false); ui.toast((e as Error).message); }
      }}>{busy ? 'Sending…' : 'Forward'}</button></footer>
    </Dialog>
  );
}
