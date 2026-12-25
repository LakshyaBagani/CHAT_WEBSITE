import { chatRef, clock, describe, firstName, type ChatKey, type Message, type OutgoingFile } from '@chat/core';
import { useChat, useClient } from '@chat/core/react';
import { useEffect, useLayoutEffect, useRef, useState } from 'react';
import { flushSync } from 'react-dom';
import { Quote } from './Bubble.tsx';
import { Icon } from './icons.tsx';
import { prepare, Recorder } from './media.ts';
import { size } from './time.ts';
import { Dialog, Face, Name, useChatName, useUi } from './ui.tsx';

const longest = 4096;
const faces = '😀 😄 😂 🤣 😊 😍 😘 😎 🤔 😐 🙄 😢 😭 😡 😱 😴 🤗 🤝 👍 👎 👏 🙌 🙏 💪 👋 ✌️ 👌 🔥 ✨ 🎉 🎂 🎁 ❤️ 💔 💯 ✅ ❌ ⭐ ☀️ 🌧️ ☕ 🍕 🍻 🚆 🚗 ✈️ 🏠 ⏰'.split(' ');

export function Composer({ chat, reply, editing, clear, sent, pick }: { chat: ChatKey; reply: Message | null; editing: Message | null; clear(): void; sent(): void; pick(f: File[]): void }) {
  const client = useClient(), ui = useUi();
  const [text, setText] = useState(() => client.store.get().chats[chat]?.draft ?? '');
  const [menu, setMenu] = useState<'files' | 'faces' | null>(null), [rec, setRec] = useState<Recorder | null>(null);
  const [at, setAt] = useState<{ from: number; find: string } | null>(null), [choice, setChoice] = useState(0);
  const mentioned = useRef(new Map<string, string>()); // user id to the name in the text
  const input = useRef<HTMLTextAreaElement>(null), latest = useRef(text), before = useRef('');
  latest.current = text;
  const group = chatRef(chat).kind === 'group' ? chatRef(chat).id : null;
  const people = useChat((s) => (at && group ? (s.groups[group]?.members ?? []).map((m) => m.user_id).filter((u) => u !== s.userId && s.users[u]?.display_name
    && (`${s.users[u]!.display_name} ${firstName(s, u)}`).toLowerCase().includes(at.find.toLowerCase())).slice(0, 6) : []));
  const quoted = useChat((s) => (editing ? describe(s, editing) : reply ? describe(s, reply) : ''));

  useLayoutEffect(() => { const e = input.current; if (e) { e.style.height = '0'; e.style.height = `${Math.min(e.scrollHeight, 160)}px`; } }, [text, rec]);
  useEffect(() => { input.current?.focus(); }, [chat, reply]);
  useEffect(() => {
    if (!editing) return;
    before.current = latest.current;
    setText(editing.content?.text?.text ?? '');
    for (const id of editing.content?.mentions ?? []) mentioned.current.set(id, client.store.get().users[id]?.display_name ?? '');
    input.current?.focus();
    return () => setText(before.current);
  }, [editing, client]);
  // The text is kept when the user goes to another chat.
  useEffect(() => { if (editing) return; const t = setTimeout(() => void client.setDraft(chat, text), 600); return () => clearTimeout(t); }, [client, chat, text, editing]);
  useEffect(() => () => { void client.setDraft(chat, latest.current); client.sendTyping(chat, 'stopped'); }, [client, chat]);
  useEffect(() => {
    if (!menu) return;
    const close = (e: Event) => { if (!(e.target as Element).closest?.('.comp .menu, .comp [aria-expanded]')) setMenu(null); };
    addEventListener('pointerdown', close);
    return () => removeEventListener('pointerdown', close);
  }, [menu]);

  const change = (value: string, caret: number) => {
    setText(value);
    if (value.trim() && !editing) client.sendTyping(chat, 'text'); else client.sendTyping(chat, 'stopped');
    const m = group ? /(?:^|\s)@([^\s@]{0,30})$/.exec(value.slice(0, caret)) : null;
    setAt(m ? { from: caret - m[1]!.length - 1, find: m[1]! } : null);
    setChoice(0);
  };
  const insert = (s: string, from?: number) => {
    const e = input.current!, start = from ?? e.selectionStart, end = e.selectionEnd;
    flushSync(() => setText(text.slice(0, start) + s + text.slice(end))); // so that the next key already comes after it
    e.focus();
    e.setSelectionRange(start + s.length, start + s.length);
  };
  const mention = (id: string) => { const name = client.store.get().users[id]!.display_name; mentioned.current.set(id, name); insert(`@${name} `, at!.from); setAt(null); };
  const submit = () => {
    const t = text.trim();
    if (!t) return;
    if (t.length > longest) return ui.toast(`A message can have ${longest} characters. This one has ${t.length}.`);
    const mentions = [...mentioned.current].filter(([, name]) => name && t.includes(`@${name}`)).map(([id]) => id);
    if (editing) { if (t !== editing.content?.text?.text) void client.edit(editing, t, mentions); before.current = ''; clear(); return; }
    void client.sendText(chat, t, { reply: reply ?? undefined, mentions });
    client.sendTyping(chat, 'stopped');
    mentioned.current.clear();
    setText('');
    setAt(null);
    clear();
    sent();
  };
  const record = async () => {
    try { setRec(await Recorder.start()); client.sendTyping(chat, 'voice'); } catch { ui.toast('Allow the microphone to record a voice message.'); }
  };
  const files = (list: FileList | null) => { setMenu(null); if (list?.length) pick([...list]); };

  if (rec) return <Recording rec={rec} onTick={() => client.sendTyping(chat, 'voice')} onDone={async (send) => {
    setRec(null);
    client.sendTyping(chat, 'stopped');
    if (!send) return void rec.cancel();
    const f = await rec.finish();
    if (f.duration_ms! < 500 || !f.source.size) return;
    await client.sendFile(chat, f, reply ?? undefined);
    clear();
    sent();
  }} />;
  return (
    <div className="comp">
      {menu === 'files' && <div className="menu" role="menu">
        <label role="menuitem"><Icon name="photo" />Photos and videos<input type="file" multiple accept="image/*,video/*" className="hide" onChange={(e) => files(e.target.files)} /></label>
        <label role="menuitem"><Icon name="doc" />Document<input type="file" multiple className="hide" data-kind="document" onChange={(e) => files(e.target.files && asDocuments(e.target.files))} /></label>
      </div>}
      {menu === 'faces' && <div className="menu faces">{faces.map((f) => <button key={f} onClick={() => insert(f)} aria-label={f}>{f}</button>)}</div>}
      {at && people.length > 0 && <div className="menu mentions" role="listbox">{people.map((p, i) => <button key={p} role="option" aria-selected={i === choice} onPointerDown={(e) => { e.preventDefault(); mention(p); }}><Face user={p} size={30} /><Name user={p} /></button>)}</div>}
      {(reply || editing) && <div className="ctx">{editing ? <span className="q"><b>Edit message</b><span className="cut">{quoted}</span></span> : <Quote user={reply!.sender} text={quoted} />}<button className="ib" onClick={clear} aria-label="Cancel"><Icon name="x" /></button></div>}
      <form onSubmit={(e) => { e.preventDefault(); submit(); }}>
        {!editing && <button type="button" className="ib" onClick={() => setMenu(menu === 'files' ? null : 'files')} aria-label="Attach" aria-expanded={menu === 'files'}><Icon name="plus" /></button>}
        <button type="button" className="ib" onClick={() => setMenu(menu === 'faces' ? null : 'faces')} aria-label="Emoji" aria-expanded={menu === 'faces'}><Icon name="smile" /></button>
        <textarea ref={input} rows={1} value={text} placeholder="Message" aria-label="Message"
          onChange={(e) => change(e.target.value, e.target.selectionStart)}
          onPaste={(e) => { if (e.clipboardData.files.length) { e.preventDefault(); pick([...e.clipboardData.files]); } }}
          onKeyDown={(e) => {
            if (e.nativeEvent.isComposing) return;
            if (at && people.length) {
              if (e.key === 'ArrowDown' || e.key === 'ArrowUp') { e.preventDefault(); return setChoice((choice + (e.key === 'ArrowDown' ? 1 : people.length - 1)) % people.length); }
              if (e.key === 'Enter' || e.key === 'Tab') { e.preventDefault(); return mention(people[Math.min(choice, people.length - 1)]!); }
              if (e.key === 'Escape') { e.stopPropagation(); return setAt(null); }
            }
            if (e.key === 'Enter' && !e.shiftKey) { e.preventDefault(); submit(); }
            if (e.key === 'Escape' && (reply || editing)) { e.stopPropagation(); clear(); }
          }} />
        {text.trim() || editing ? <button className="ib send" aria-label={editing ? 'Save' : 'Send'}><Icon name={editing ? 'check' : 'send'} /></button>
          : <button type="button" className="ib" onClick={() => void record()} aria-label="Record a voice message"><Icon name="mic" /></button>}
      </form>
    </div>
  );
}
/** Files that were chosen as documents are sent as they are. */
const documents = new WeakSet<File>();
const asDocuments = (l: FileList): FileList => { for (const f of l) documents.add(f); return l; };

function Recording({ rec, onDone, onTick }: { rec: Recorder; onDone(send: boolean): void; onTick(): void }) {
  const [, draw] = useState(0);
  useEffect(() => { const t = setInterval(() => { draw((n) => n + 1); onTick(); }, 250); return () => clearInterval(t); }, []);
  return (
    <div className="comp"><div className="recording">
      <button className="ib" onClick={() => onDone(false)} aria-label="Delete recording"><Icon name="del" /></button>
      <span className="grow" role="timer"><i className="rec" />{clock((Date.now() - rec.startedAt) / 1000)}</span>
      <button className="ib send" onClick={() => onDone(true)} aria-label="Send"><Icon name="send" /></button>
    </div></div>
  );
}

export function FilesDialog({ files, chat, reply, onClose }: { files: File[]; chat: ChatKey; reply: Message | null; onClose(sent: boolean): void }) {
  const client = useClient(), ui = useUi(), name = useChatName(chat);
  const [ready, setReady] = useState<{ f: OutgoingFile; url?: string }[] | null>(null), [caption, setCaption] = useState('');
  useEffect(() => {
    let on = true;
    const urls: string[] = [];
    void (async () => {
      const list: { f: OutgoingFile; url?: string }[] = [];
      for (const file of files.slice(0, 20)) {
        try {
          const f = await prepare(file, documents.has(file)), url = f.kind === 'photo' ? URL.createObjectURL(file) : undefined;
          if (url) urls.push(url);
          list.push({ f, url });
        } catch (e) { ui.toast((e as Error).message); }
      }
      if (!on) return;
      if (list.length) setReady(list); else onClose(false);
    })();
    return () => { on = false; urls.forEach((u) => URL.revokeObjectURL(u)); };
  }, []);
  return (
    <Dialog title={`Send to ${name}`} onClose={() => onClose(false)}>
      <form onSubmit={async (e) => {
        e.preventDefault();
        if (!ready) return;
        onClose(true);
        for (const [i, r] of ready.entries()) await client.sendFile(chat, { ...r.f, caption: i === 0 ? caption.trim() : '' }, i === 0 ? reply ?? undefined : undefined);
      }}>
        <div className={`out-files ${ready?.length === 1 ? 'one' : ''}`}>
          {ready ? ready.map((r, i) => (
            <figure key={i}>{r.url ? <img src={r.url} alt={r.f.name} /> : <span className="file"><Icon name={r.f.kind === 'video' ? 'video' : 'doc'} /><b className="cut">{r.f.name}</b><small className="soft">{size(r.f.source.size)}</small></span>}
              {ready.length > 1 && <button type="button" className="ib" onClick={() => setReady(ready.filter((x) => x !== r))} aria-label={`Remove ${r.f.name}`}><Icon name="x" /></button>}</figure>
          )) : <p className="empty">Preparing…</p>}
        </div>
        <footer><input value={caption} maxLength={1024} autoFocus onChange={(e) => setCaption(e.target.value)} placeholder="Add a caption" aria-label="Caption" /><button className="ib send" disabled={!ready} aria-label="Send"><Icon name="send" /></button></footer>
      </form>
    </Dialog>
  );
}
