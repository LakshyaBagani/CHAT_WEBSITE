import { chatName, chatRef, userName, type ChatKey } from '@chat/core';
import { useChat, useClient } from '@chat/core/react';
import { createContext, useContext, useEffect, useRef, useState, type ReactNode } from 'react';
import { Icon, type IconName } from './icons.tsx';

// ---- Things that every view may ask for ----

export interface Question { title: string; text?: string; ok: string; bad?: boolean }
export interface Ui {
  toast(text: string): void;
  ask(q: Question): Promise<boolean>;
  open(chat: ChatKey, message?: string): void;
}
const Context = createContext<Ui | null>(null);
export const useUi = (): Ui => useContext(Context)!;

export function UiProvider({ open, children }: { open: Ui['open']; children: ReactNode }) {
  const client = useClient();
  const [text, setText] = useState('');
  const [question, setQuestion] = useState<(Question & { answer(yes: boolean): void }) | null>(null);
  const opener = useRef(open);
  opener.current = open;
  const [ui] = useState<Ui>(() => ({
    toast: setText,
    ask: (q) => new Promise((resolve) => setQuestion({ ...q, answer: (yes) => { setQuestion(null); resolve(yes); } })),
    open: (chat, message) => opener.current(chat, message),
  }));
  useEffect(() => { client.notify = setText; }, [client]);
  useEffect(() => { if (!text) return; const t = setTimeout(() => setText(''), 5000); return () => clearTimeout(t); }, [text]);
  return (
    <Context.Provider value={ui}>
      {children}
      {question && (
        <Dialog title={question.title} onClose={() => question.answer(false)}>
          {question.text && <p className="soft pad">{question.text}</p>}
          <footer>
            <button className="btn flat" onClick={() => question.answer(false)}>Cancel</button>
            <button className={`btn ${question.bad ? 'bad' : ''}`} autoFocus onClick={() => question.answer(true)}>{question.ok}</button>
          </footer>
        </Dialog>
      )}
      <div className="toast" role="status" popover="manual" ref={(e) => { if (text) { e?.hidePopover(); e?.showPopover(); } else e?.hidePopover(); }}>{text}</div>
    </Context.Provider>
  );
}
/** Runs something that can fail, and tells the user why. */
export function useTry(): [(f: () => Promise<unknown>) => Promise<boolean>, boolean] {
  const ui = useUi();
  const [busy, setBusy] = useState(false);
  return [async (f) => {
    setBusy(true);
    try { await f(); return true; } catch (e) { ui.toast(e instanceof Error && e.message ? e.message : 'Something went wrong. Try again.'); return false; } finally { setBusy(false); }
  }, busy];
}

export function Dialog({ title, onClose, children, wide }: { title: string; onClose(): void; children: ReactNode; wide?: boolean }) {
  const ref = useRef<HTMLDialogElement>(null);
  useEffect(() => { const d = ref.current!; if (!d.open) d.showModal(); }, []);
  return (
    <dialog ref={ref} className={wide ? 'wide' : ''} aria-label={title} onCancel={(e) => { e.preventDefault(); onClose(); }} onClick={(e) => { if (e.target === ref.current) onClose(); }}>
      <div className="dbody">
        <header><h2>{title}</h2><button className="ib" onClick={onClose} aria-label="Close"><Icon name="x" /></button></header>
        {children}
      </div>
    </dialog>
  );
}

// ---- Photos of people and groups ----

const colours = ['#B0492B', '#1C6FB5', '#7A5A12', '#8A3F8F', '#3B6E2E', '#4B5C9C', '#A33B62', '#0B6B75'];
const darkColours = ['#F0977C', '#7DBBEF', '#D9B75A', '#D79ADB', '#93C985', '#A6B3E6', '#EC93B3', '#46B5BE'];
const number = (id: string) => { let n = 0; for (const c of id) n = (n * 31 + c.charCodeAt(0)) >>> 0; return n % colours.length; };
export const nameColour = (id: string) => ({ '--light': colours[number(id)], '--dark': darkColours[number(id)] }) as React.CSSProperties;

export function useAvatar(fileId: string | null | undefined): string | null {
  const client = useClient();
  const [url, setUrl] = useState<{ id: string; url: string } | null>(null);
  useEffect(() => {
    if (!fileId) return;
    let on = true;
    client.avatar(fileId).then((u) => { if (on) setUrl({ id: fileId, url: u }); }, () => {});
    return () => { on = false; };
  }, [client, fileId]);
  return fileId && url?.id === fileId ? url.url : null;
}
export function Face({ user, size }: { user: string; size: number }) {
  const { name, photo } = useChat((s) => ({ name: user === s.userId ? s.me?.display_name || 'You' : userName(s, user), photo: user === s.userId ? s.me?.avatar_file_id : s.users[user]?.avatar_file_id }));
  const url = useAvatar(photo);
  const letters = /^[+\d]/.test(name) ? '' : name.split(/\s+/).filter(Boolean).slice(0, 2).map((w) => [...w][0]!.toUpperCase()).join('');
  return (
    <span className="av" aria-hidden="true" style={{ width: size, height: size, fontSize: size * 0.38, background: url ? 'none' : colours[number(user)] }}>
      {url ? <img src={url} alt="" /> : letters || <Icon name="contacts" />}
    </span>
  );
}
export function ChatFace({ chat, size }: { chat: ChatKey; size: number }) {
  const c = chatRef(chat);
  if (c.kind === 'direct') return <Face user={c.id} size={size} />;
  return <span className="av group" aria-hidden="true" style={{ width: size, height: size }}><Icon name="group" /></span>;
}
export const useChatName = (chat: ChatKey): string => useChat((s) => chatName(s, chat));

// ---- Small parts ----

export function Search({ value, onChange, label }: { value: string; onChange(v: string): void; label: string }) {
  return (
    <label className="search"><Icon name="find" />
      <input type="search" value={value} onChange={(e) => onChange(e.target.value)} placeholder="Search" aria-label={label} onKeyDown={(e) => { if (e.key === 'Escape' && value) { e.stopPropagation(); onChange(''); } }} />
    </label>
  );
}
export function Act({ icon, children, onClick, bad, sub }: { icon: IconName; children: ReactNode; onClick(): void; bad?: boolean; sub?: ReactNode }) {
  return <button className={`act ${bad ? 'bad' : ''}`} onClick={onClick}><Icon name={icon} /><span className="grow">{children}{sub && <small>{sub}</small>}</span></button>;
}
export function Line({ face, name, sub, end, onClick, current }: { face: ReactNode; name: ReactNode; sub?: ReactNode; end?: ReactNode; onClick?(): void; current?: boolean }) {
  const inside = <>{face}<span className="in"><span className="grow"><span className="name cut">{name}</span>{sub !== undefined && <span className="line sub">{sub}</span>}</span>{end}</span></>;
  return onClick ? <button className="row" onClick={onClick} aria-current={current || undefined}>{inside}</button> : <div className="row still">{inside}</div>;
}
export function Tick({ state }: { state: string }) {
  if (state === 'failed') return <span className="failed" role="img" aria-label="Not sent">!</span>;
  if (state === 'sending' || state === 'uploading') return <svg className="tick" viewBox="0 0 17 11" role="img" aria-label="Sending"><circle cx="8.500" cy="5.500" r="4.500" /><path d="M8.500 3v2.700h2" /></svg>;
  return (
    <svg className={`tick ${state === 'read' ? 'r' : ''}`} viewBox="0 0 17 11" role="img" aria-label={state === 'read' ? 'Read' : state === 'delivered' ? 'Delivered' : 'Sent'}>
      <path d="M1 6l3.300 3.500L11 1.500" />{state !== 'sent' && <path d="m8 8.500 1 1 6.700-8" />}
    </svg>
  );
}
/** People to choose from: contacts and everyone with a chat. */
export function usePeople(find = ''): string[] {
  return useChat((s) => {
    const ids = new Set([...Object.keys(s.contacts), ...Object.keys(s.chats).filter((k) => k.startsWith('direct:')).map((k) => chatRef(k).id)]);
    ids.delete(s.userId);
    const f = find.trim().toLowerCase();
    return [...ids].map((id) => ({ id, name: userName(s, id) })).filter((p) => p.name !== 'Unknown' && p.name.toLowerCase().includes(f)).sort((a, b) => a.name.localeCompare(b.name)).map((p) => p.id);
  });
}
export const Name = ({ user }: { user: string }) => <>{useChat((s) => userName(s, user))}</>;
export function Picker({ chosen, onChange, without = [] }: { chosen: string[]; onChange(ids: string[]): void; without?: string[] }) {
  const [find, setFind] = useState('');
  const people = usePeople(find).filter((p) => !without.includes(p));
  return (
    <>
      <div className="pad"><Search value={find} onChange={setFind} label="Search people" /></div>
      <div className="list pick">
        {people.map((p) => {
          const on = chosen.includes(p);
          return <label key={p} className="row"><Face user={p} size={40} /><span className="in"><span className="grow name cut"><Name user={p} /></span>
            <input type="checkbox" checked={on} onChange={() => onChange(on ? chosen.filter((x) => x !== p) : [...chosen, p])} /></span></label>;
        })}
        {!people.length && <p className="empty">{find ? 'No results' : 'No contacts yet. Add them in the app on your phone.'}</p>}
      </div>
    </>
  );
}
