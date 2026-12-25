import { chatRef, describe, firstName, mayDo, userName, type ChatKey, type Message } from '@chat/core';
import { useChat, useClient } from '@chat/core/react';
import { useCallback, useEffect, useLayoutEffect, useRef, useState } from 'react';
import { Bubble, Viewer } from './Bubble.tsx';
import { Composer, FilesDialog } from './Composer.tsx';
import { Icon } from './icons.tsx';
import { Forward } from './Side.tsx';
import { dayName, sameDay, when } from './time.ts';
import { ChatFace, Face, useChatName, useTry, useUi } from './ui.tsx';

export interface Actions {
  menu: string | null; setMenu(id: string | null): void;
  reply(m: Message): void; edit(m: Message): void; forward(m: Message): void; view(m: Message): void; jump(id: string): void;
}

export function Conversation({ chat, target, info, setInfo, back }: { chat: ChatKey; target: { id: string } | null; info: boolean; setInfo(on: boolean): void; back(): void }) {
  const client = useClient(), ui = useUi();
  const list = useChat((s) => s.windows[chat]);
  const me = useChat((s) => s.userId);
  const group = chat.startsWith('group:');
  const [menu, setMenu] = useState<string | null>(null);
  const [reply, setReply] = useState<Message | null>(null), [editing, setEditing] = useState<Message | null>(null);
  const [forward, setForward] = useState<Message | null>(null), [view, setView] = useState<Message | null>(null);
  const [files, setFiles] = useState<File[]>([]), [over, setOver] = useState(false);
  const [away, setAway] = useState(false), [mark, setMark] = useState('');
  const box = useRef<HTMLDivElement>(null), inner = useRef<HTMLDivElement>(null);
  const stick = useRef(true), first = useRef<string | undefined>(undefined), height = useRef(0), loading = useRef(false);

  // Stays at the newest message, or at the same message when older ones are added above.
  useLayoutEffect(() => {
    const e = box.current!, top = list?.messages[0]?.id;
    if (stick.current) e.scrollTop = e.scrollHeight;
    else if (first.current && top !== first.current) e.scrollTop += e.scrollHeight - height.current;
    first.current = top;
    height.current = e.scrollHeight;
  }, [list]);
  useEffect(() => {
    const o = new ResizeObserver(() => { const e = box.current!; if (stick.current) e.scrollTop = e.scrollHeight; height.current = e.scrollHeight; });
    o.observe(inner.current!);
    o.observe(box.current!);
    return () => o.disconnect();
  }, []);
  const onScroll = () => {
    const e = box.current!, bottom = e.scrollHeight - e.scrollTop - e.clientHeight;
    stick.current = bottom < 40;
    setAway(bottom > 400);
    if (e.scrollTop < 600 && list?.more && !loading.current) { loading.current = true; void client.loadOlder(chat).finally(() => { loading.current = false; }); }
  };
  const down = () => { stick.current = true; box.current!.scrollTo({ top: box.current!.scrollHeight }); };
  const jump = useCallback(async (id: string) => {
    if (!(await client.loadUntil(chat, id))) return ui.toast('This message is not on this device.');
    requestAnimationFrame(() => {
      stick.current = false; // here, because the scrolling of the last frame has set it again
      document.getElementById(`m-${id}`)?.scrollIntoView({ block: 'center' });
      setMark(id);
      setTimeout(() => setMark((x) => (x === id ? '' : x)), 1800);
    });
  }, [client, chat, ui]);
  useEffect(() => { if (target) void jump(target.id); }, [target, jump]);
  useEffect(() => {
    if (!menu) return;
    const close = (e: Event) => { if (!(e.target as Element).closest?.('.menu, .more')) setMenu(null); };
    const key = (e: KeyboardEvent) => { if (e.key === 'Escape') { e.stopPropagation(); setMenu(null); } };
    addEventListener('pointerdown', close);
    addEventListener('keydown', key, true);
    return () => { removeEventListener('pointerdown', close); removeEventListener('keydown', key, true); };
  }, [menu]);

  const actions = useRef<Actions>(null!);
  actions.current = { menu, setMenu, reply: (m) => { setEditing(null); setReply(m); }, edit: (m) => { setReply(null); setEditing(m); }, forward: setForward, view: setView, jump: (id) => void jump(id) };
  const messages = list?.messages ?? [];

  return (
    <section className="chat" aria-label="Conversation"
      onDragOver={(e) => { if (e.dataTransfer.types.includes('Files')) { e.preventDefault(); setOver(true); } }}
      onDragLeave={(e) => { if (!e.currentTarget.contains(e.relatedTarget as Node)) setOver(false); }}
      onDrop={(e) => { e.preventDefault(); setOver(false); setFiles([...e.dataTransfer.files]); }}>
      <Head chat={chat} onInfo={() => setInfo(!info)} back={back} />
      {group && <Running group={chatRef(chat).id} />}
      <div className="msgs" ref={box} onScroll={onScroll} tabIndex={-1}>
        <div className="msgs-in" ref={inner} role="log" aria-label="Messages">
          {list && !messages.length && <p className="day">No messages here yet</p>}
          {messages.map((m, i) => {
            const prev = messages[i - 1], newDay = !prev || !sameDay(prev.at, m.at);
            const line = !m.content && !m.deleted;
            const begins = newDay || !!prev?.event || !!prev?.missed || prev?.sender !== m.sender || m.at - prev.at > 10 * 60_000;
            return (
              <div key={m.id} id={`m-${m.id}`} className={`slot ${mark === m.id ? 'mark' : ''}`}>
                {newDay && <p className="day">{dayName(m.at)}</p>}
                {line ? <Event m={m} /> : <Bubble m={m} mine={m.sender === me} first={begins} group={group} open={menu === m.id} actions={actions} up={i >= messages.length - 3 && messages.length > 4} />}
              </div>
            );
          })}
          <Typing chat={chat} group={group} />
        </div>
      </div>
      {away && <button className="ib to-end" onClick={down} aria-label="Go to the newest message"><Icon name="down" /></button>}
      <Bottom chat={chat} reply={reply} editing={editing} clear={() => { setReply(null); setEditing(null); }} sent={down} pick={setFiles} />
      {over && <div className="drop">Drop files here to send them</div>}
      {files.length > 0 && <FilesDialog files={files} chat={chat} reply={reply} onClose={(sent) => { setFiles([]); if (sent) { setReply(null); down(); } }} />}
      {forward && <Forward m={forward} onClose={() => setForward(null)} />}
      {view && <Viewer m={view} onClose={() => setView(null)} />}
    </section>
  );
}

function Head({ chat, onInfo, back }: { chat: ChatKey; onInfo(): void; back(): void }) {
  const client = useClient(), name = useChatName(chat), c = chatRef(chat), group = c.kind === 'group';
  const { text, typing, call } = useChat((s) => {
    const t = Object.entries(s.typing[chat] ?? {})[0], g = s.groups[c.id], p = s.presence[c.id];
    return {
      typing: !!t, call: group ? !!g && !g.left : !s.blocked[c.id] && c.id !== s.userId,
      text: t ? `${group ? `${firstName(s, t[0])} is ` : ''}${t[1].kind === 'voice' ? 'recording…' : 'typing…'}`
        : group ? (g?.left ? 'You are not in this group' : (g?.members ?? []).slice(0, 12).map((m) => (m.user_id === s.userId ? 'You' : firstName(s, m.user_id))).join(', '))
        : s.blocked[c.id] ? 'Blocked' : p?.online ? 'online' : p?.last_seen_ms ? `last seen ${when(p.last_seen_ms)}` : '',
    };
  });
  return (
    <header className="chead">
      <button className="ib back" onClick={back} aria-label="Back"><Icon name="back" /></button>
      <button className="who" onClick={onInfo} aria-label={`${name}, info`}>
        <ChatFace chat={chat} size={38} />
        <span className="grow"><span className="name cut">{name}</span>{text && <span className={`s cut ${typing ? 'ty' : 'soft'}`} data-testid="chat-status">{text}</span>}</span>
      </button>
      {call && <>
        <button className="ib" onClick={() => void client.calls.start(chat, true)} aria-label="Video call" title="Video call"><Icon name="video" /></button>
        <button className="ib" onClick={() => void client.calls.start(chat, false)} aria-label="Voice call" title="Voice call"><Icon name="calls" /></button>
      </>}
    </header>
  );
}
function Running({ group }: { group: string }) {
  const client = useClient();
  const r = useChat((s) => (s.call && s.call.phase !== 'ended' ? null : s.groupCalls[group]));
  if (!r) return null;
  return <div className="live"><Icon name={r.video ? 'video' : 'calls'} /><span className="grow cut">Group call is running</span><button onClick={() => void client.calls.join(group)}>Join</button></div>;
}
function Event({ m }: { m: Message }) {
  const client = useClient(), text = useChat((s) => describe(s, m));
  if (!m.missed) return <p className="day event">{text}</p>;
  return <p className="day event"><Icon name={m.missed.video ? 'video' : 'calls'} />{text}{m.missed.caller_id !== client.store.get().userId && <button className="txt" onClick={() => void client.calls.start(m.chat, m.missed!.video)}>Call back</button>}</p>;
}
function Typing({ chat, group }: { chat: ChatKey; group: boolean }) {
  const who = useChat((s) => Object.keys(s.typing[chat] ?? {})[0]);
  if (!who) return null;
  return <div className="m first">{group && <span className="gut"><Face user={who} size={28} /></span>}<div className="b"><span className="dots" role="img" aria-label="Typing"><i /><i /><i /></span></div></div>;
}
function Bottom(p: { chat: ChatKey; reply: Message | null; editing: Message | null; clear(): void; sent(): void; pick(f: File[]): void }) {
  const client = useClient(), [attempt] = useTry(), c = chatRef(p.chat);
  const why = useChat((s) => {
    if (c.kind === 'direct') return s.blocked[c.id] ? 'blocked' : null;
    const g = s.groups[c.id];
    return !g ? null : g.left ? 'left' : mayDo(g, s.userId, 'send_policy') ? null : 'admins';
  });
  const name = useChat((s) => userName(s, c.id));
  if (!why) return <Composer {...p} />;
  return (
    <div className="comp closed">
      {why === 'left' ? 'You are no longer in this group.' : why === 'admins' ? 'Only admins can send messages here.'
        : <>You blocked {name}. <button className="txt" onClick={() => void attempt(() => client.block(c.id, false))}>Unblock</button></>}
    </div>
  );
}
