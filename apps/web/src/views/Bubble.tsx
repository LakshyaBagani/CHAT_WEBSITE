import { chatRef, clock, describe, mayChange, refusal, tickOf, userName, withPending, type Message } from '@chat/core';
import { useChat, useClient } from '@chat/core/react';
import { memo, useEffect, useMemo, useRef, useState, type ReactNode, type RefObject } from 'react';
import type { Actions } from './Chat.tsx';
import { Icon } from './icons.tsx';
import { saveAs } from './media.ts';
import { hour, size, when } from './time.ts';
import { Face, nameColour, Tick, useUi } from './ui.tsx';

export const quick = ['👍', '❤️', '😂', '😮', '😢', '🙏'];
const useShown = (m: Message): Message => {
  const client = useClient(), pending = useChat((s) => s.pending[m.id]);
  return useMemo(() => withPending(client.store.get(), m), [client, m, pending]);
};

interface Props { m: Message; mine: boolean; first: boolean; group: boolean; open: boolean; up: boolean; actions: RefObject<Actions> }
export const Bubble = memo(function Bubble({ m: raw, mine, first, group, open, up, actions }: Props) {
  const client = useClient(), m = useShown(raw), c = m.content;
  const { name, tick } = useChat((s) => ({ name: userName(s, m.sender), tick: mine && !m.deleted ? tickOf(s, m) : null }));
  const deleted = useChat((s) => (m.deleted ? describe(s, m) : ''));
  const reactions = Object.entries(m.reactions ?? {}).filter(([, r]) => r.emoji);
  const counts = [...new Set(reactions.map(([, r]) => r.emoji))].map((e) => ({ e, n: reactions.filter(([, r]) => r.emoji === e).length, mine: m.reactions?.[client.store.get().userId]?.emoji === e }));
  return (
    <div className={`m ${mine ? 'me' : ''} ${first ? 'first' : ''}`} data-id={m.id}>
      {group && !mine && <span className="gut">{first && <Face user={m.sender} size={28} />}</span>}
      <div className="col">
        <div className="b" onContextMenu={(e) => { if (getSelection()?.toString()) return; e.preventDefault(); actions.current.setMenu(m.id); }}>
          {group && !mine && first && <span className="by" style={nameColour(m.sender)}>{name}</span>}
          {deleted ? <em className="soft">{deleted}</em> : c && <>
            {c.forwarded && <span className="fwd"><Icon name="forward" />Forwarded</span>}
            {c.reply_to && <Quote user={c.reply_to.sender_id} text={c.reply_to.snippet} onClick={() => actions.current.jump(c.reply_to!.message_id)} />}
            {c.media && <Media m={m} view={() => actions.current.view(m)} />}
            {c.gif && /^https:\/\/([\w-]+\.)*giphy\.com\//.test(c.gif.url) && <img className="pic" src={c.gif.url} alt="GIF" style={{ aspectRatio: `${c.gif.width || 4}/${c.gif.height || 3}` }} />}
            {c.text ? <Text text={c.text.text} mentions={c.mentions} /> : c.media?.caption && <Text text={c.media.caption} mentions={c.mentions} />}
          </>}
          <span className="meta" title={when(m.at)}>{m.edited && !m.deleted && 'Edited '}{hour(m.at)}{tick && <Tick state={tick} />}</span>
          {!m.deleted && <button className="more" onClick={() => actions.current.setMenu(open ? null : m.id)} aria-label="Message options" aria-expanded={open}><Icon name="down" /></button>}
        </div>
        {m.status === 'failed' && <p className="why">{refusal(m.reason)} <button className="txt" onClick={() => void client.retry(raw)}>Try again</button></p>}
        {counts.length > 0 && !m.deleted && <div className="rx">{counts.map((r) => <button key={r.e} aria-pressed={r.mine} onClick={() => void client.react(raw, r.mine ? '' : r.e)} aria-label={`${r.e} ${r.n}`}>{r.e}{r.n > 1 && <small>{r.n}</small>}</button>)}</div>}
      </div>
      {open && !m.deleted && <Menu m={m} raw={raw} up={up} actions={actions.current} />}
    </div>
  );
});

function Menu({ m, raw, up, actions }: { m: Message; raw: Message; up: boolean; actions: Actions }) {
  const client = useClient(), ui = useUi();
  const may = mayChange(client.store.get(), m), me = client.store.get().userId, mine = m.sender === me;
  const own = m.reactions?.[me]?.emoji;
  const ref = useRef<HTMLDivElement>(null);
  useEffect(() => { ref.current?.querySelector('button')?.focus({ preventScroll: true }); if (!up) ref.current?.scrollIntoView({ block: 'nearest' }); }, [up]);
  const item = (icon: Parameters<typeof Icon>[0]['name'], text: string, f: () => void, bad = false): ReactNode =>
    <button role="menuitem" className={bad ? 'bad' : ''} onClick={() => { actions.setMenu(null); f(); }}><Icon name={icon} />{text}</button>;
  return (
    <div className={`menu ${up ? 'up' : ''}`} role="menu" ref={ref}>
      {!m.status && <div className="emo">{quick.map((e) => <button key={e} role="menuitem" aria-label={`React ${e}`} aria-pressed={own === e} onClick={() => { actions.setMenu(null); void client.react(raw, own === e ? '' : e); }}>{e}</button>)}</div>}
      {!m.status && item('reply', 'Reply', () => actions.reply(m))}
      {!m.status && item('forward', 'Forward', () => actions.forward(m))}
      {(m.content?.text || m.content?.media?.caption) && item('copy', 'Copy text', () => void navigator.clipboard.writeText(m.content!.text?.text ?? m.content!.media!.caption).then(() => ui.toast('Copied')))}
      {m.content?.media && m.content.media.kind !== 'voice' && item('save', 'Save file', () => void client.file(m).then((u) => saveAs(u, m.content!.media!.file_name), (e: Error) => ui.toast(e.message)))}
      {may.edit && item('edit', 'Edit', () => actions.edit(m))}
      {m.status === 'failed' && item('retry', 'Try again', () => void client.retry(raw))}
      {m.status && m.status !== 'sending' && item('del', 'Remove', () => void client.discard(raw), true)}
      {may.remove && item('del', mine ? 'Delete' : 'Delete as admin', async () => {
        if (await ui.ask({ title: 'Delete this message?', text: chatRef(m.chat).kind === 'group' ? 'It is deleted for everyone in the group.' : 'It is deleted for both of you.', ok: 'Delete', bad: true })) void client.remove(raw);
      }, true)}
    </div>
  );
}
export function Quote({ user, text, onClick }: { user: string; text: string; onClick?(): void }) {
  const name = useChat((s) => userName(s, user));
  const inside = <><b>{name}</b><span className="cut">{text}</span></>;
  return onClick ? <button className="q" onClick={onClick}>{inside}</button> : <span className="q">{inside}</span>;
}

const link = /(https?:\/\/[^\s<>"]+[^\s<>".,;:!?)\]'])/g;
function Text({ text, mentions }: { text: string; mentions?: string[] }) {
  // The text has the public name of a person, because contact names stay on one device.
  const names = useChat((s) => (mentions ?? []).map((id) => (id === s.userId ? s.me?.display_name : s.users[id]?.display_name) ?? '')).filter(Boolean);
  const marks = names.length ? new RegExp(`(${[...names].sort((a, b) => b.length - a.length).map((n) => '@' + n.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')).join('|')})`, 'g') : null;
  return <span className="text">{text.split(link).map((part, i) => (i % 2 ? <a key={i} href={part} target="_blank" rel="noopener noreferrer">{part}</a>
    : marks ? part.split(marks).map((p, n) => (n % 2 ? <b key={`${i}.${n}`} className="at">{p}</b> : p)) : part))}</span>;
}

// ---- Files ----

/** The address of a file. Small files are loaded when they come into view. */
function useFile(m: Message, auto: boolean): { url: string | null; load(): Promise<string | null>; part: number | undefined; error: string } {
  const client = useClient(), id = m.content!.media!.file_id;
  const part = useChat((s) => s.progress[m.id]);
  const [url, setUrl] = useState<string | null>(null), [error, setError] = useState('');
  const load = async (ask = true) => {
    setError('');
    try { const u = await client.file(m, ask); setUrl(u); return u; } catch (e) { setError((e as Error).message); return null; }
  };
  useEffect(() => {
    let on = true;
    void client.hasFile(m).then((u) => { if (!on) return; if (u) setUrl(u); else if (auto && !m.status) void load(false); });
    return () => { on = false; };
  }, [client, id, auto]);
  return { url, load, part, error };
}
function useSeen(): [RefObject<HTMLDivElement | null>, boolean] {
  const ref = useRef<HTMLDivElement>(null), [seen, setSeen] = useState(false);
  useEffect(() => {
    const o = new IntersectionObserver((e) => { if (e.some((x) => x.isIntersecting)) { setSeen(true); o.disconnect(); } }, { rootMargin: '300px' });
    o.observe(ref.current!);
    return () => o.disconnect();
  }, []);
  return [ref, seen];
}
const Ring = ({ part }: { part: number }) => <svg className="ring" viewBox="0 0 36 36" role="progressbar" aria-valuenow={Math.round(part * 100)}><circle cx="18" cy="18" r="15" /><circle cx="18" cy="18" r="15" pathLength="100" strokeDasharray={`${Math.max(4, part * 100)} 100`} /></svg>;

function Media({ m, view }: { m: Message; view(): void }) {
  const kind = m.content!.media!.kind;
  return kind === 'photo' ? <Photo m={m} view={view} /> : kind === 'video' ? <Video m={m} /> : kind === 'voice' ? <Voice m={m} /> : <Doc m={m} />;
}
const frame = (w: number, h: number) => {
  // Not wider than the bubble, and very tall pictures are cut.
  const by = w && h ? Math.max(0.6, Math.min(2.4, w / h)) : 4 / 3;
  return { aspectRatio: String(by), width: Math.round(Math.min(330, 380 * by)) };
};
const previewUrl = (p: string) => (/^[A-Za-z0-9+/=]+$/.test(p) ? `data:image/jpeg;base64,${p}` : undefined);
function Photo({ m, view }: { m: Message; view(): void }) {
  const p = m.content!.media!, [ref, seen] = useSeen(), f = useFile(m, seen);
  return (
    <div className="pic" ref={ref} style={frame(p.width, p.height)}>
      {previewUrl(p.preview) && <img className="blur" src={previewUrl(p.preview)} alt="" />}
      {f.url ? <button onClick={view} aria-label="Open photo"><img src={f.url} alt={p.caption || 'Photo'} /></button>
        : f.error ? <button className="get" onClick={() => void f.load()}><Icon name="save" />{size(p.size_bytes)}</button> : null}
      {f.part !== undefined && <Ring part={f.part} />}
      {f.error && <small className="err">{f.error}</small>}
    </div>
  );
}
function Video({ m }: { m: Message }) {
  const p = m.content!.media!, f = useFile(m, false);
  const [play, setPlay] = useState(false);
  return (
    <div className="pic" style={frame(p.width, p.height)}>
      {previewUrl(p.preview) && <img className="blur" src={previewUrl(p.preview)} alt="" />}
      {f.url && (play || m.sender === '') ? <video src={f.url} controls autoPlay playsInline />
        : f.part === undefined && <button className="get" onClick={() => void (f.url ? setPlay(true) : f.load().then((u) => { if (u) setPlay(true); }))} aria-label="Play video"><Icon name="play" />{clock(p.duration_ms / 1000)}{!f.url && `, ${size(p.size_bytes)}`}</button>}
      {f.part !== undefined && <Ring part={f.part} />}
      {f.error && <small className="err">{f.error}</small>}
    </div>
  );
}
let playing: HTMLAudioElement | null = null;
function Voice({ m }: { m: Message }) {
  const p = m.content!.media!, [ref, seen] = useSeen(), f = useFile(m, seen);
  const audio = useRef<HTMLAudioElement>(null);
  const [on, setOn] = useState(false), [at, setAt] = useState(0), [bad, setBad] = useState(false);
  const total = p.duration_ms / 1000 || 1;
  const bars = useMemo(() => Array.from({ length: 34 }, (_, i) => 4 + ((m.id.charCodeAt((i * 7) % m.id.length) * (i + 3)) % 20)), [m.id]);
  useEffect(() => () => { if (playing === audio.current) playing = null; }, []);
  const toggle = async () => {
    const url = f.url ?? await f.load(), a = audio.current!;
    if (!url) return;
    if (!a.paused) return a.pause();
    if (a.src !== url) a.src = url;
    if (playing && playing !== a) playing.pause();
    playing = a;
    await a.play().catch(() => setBad(true));
  };
  return (
    <div className="voice" ref={ref}>
      <Face user={m.sender} size={38} />
      <button className="play" onClick={() => void toggle()} aria-label={on ? 'Pause voice message' : 'Play voice message'}><Icon name={on ? 'pause' : 'play'} /></button>
      <span className="wave" onClick={(e) => { const b = e.currentTarget.getBoundingClientRect(), a = audio.current!; if (a.src) { a.currentTime = ((e.clientX - b.left) / b.width) * total; setAt(a.currentTime); } }}>
        {bars.map((h, i) => <i key={i} className={i / bars.length < at / total ? 'on' : ''} style={{ height: h }} />)}
      </span>
      <small className="soft">{f.part !== undefined ? `${Math.round(f.part * 100)}%` : clock(on || at ? at : total)}</small>
      <audio ref={audio} onPlay={() => setOn(true)} onPause={() => setOn(false)} onEnded={() => setAt(0)} onTimeUpdate={(e) => setAt(e.currentTarget.currentTime)} />
      {(f.error || bad) && <small className="err">{bad ? 'This browser cannot play the recording.' : f.error}</small>}
    </div>
  );
}
function Doc({ m }: { m: Message }) {
  const p = m.content!.media!, f = useFile(m, false), end = /\.(\w{1,4})$/.exec(p.file_name)?.[1]?.toUpperCase();
  return (
    <button className="doc" onClick={() => void f.load().then((u) => { if (u) saveAs(u, p.file_name); })} aria-label={`Save ${p.file_name}`}>
      <span className={`t ${end === 'PDF' ? 'pdf' : ''}`}>{end ?? <Icon name="doc" />}</span>
      <span className="grow"><span className="cut">{p.file_name || 'Document'}</span><small className={f.error ? 'err' : 'soft'}>{f.error || size(p.size_bytes)}</small></span>
      {f.part !== undefined ? <Ring part={f.part} /> : <Icon name="save" />}
    </button>
  );
}

export function Viewer({ m, onClose }: { m: Message; onClose(): void }) {
  const client = useClient(), p = m.content!.media!;
  const [url, setUrl] = useState<string | null>(null), name = useChat((s) => userName(s, m.sender));
  const ref = useRef<HTMLDialogElement>(null);
  useEffect(() => { ref.current!.showModal(); void client.file(m).then(setUrl, onClose); }, []);
  return (
    <dialog className="viewer" ref={ref} aria-label="Photo" onCancel={onClose} onClick={(e) => { if ((e.target as Element).tagName !== 'IMG') onClose(); }}>
      <header><span className="grow"><b>{name}</b><small>{when(m.at)}</small></span>
        <button className="ib" onClick={(e) => { e.stopPropagation(); if (url) saveAs(url, p.file_name); }} aria-label="Save"><Icon name="save" /></button>
        <button className="ib" onClick={onClose} aria-label="Close"><Icon name="x" /></button></header>
      {url && <img src={url} alt={p.caption || 'Photo'} />}
      {p.caption && <p>{p.caption}</p>}
    </dialog>
  );
}
