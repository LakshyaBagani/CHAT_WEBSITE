import type { ChatKey } from '@chat/core';
import { useChat, useClient } from '@chat/core/react';
import { useEffect, useState } from 'react';
import { CallLayer } from './views/Call.tsx';
import { Conversation } from './views/Chat.tsx';
import { Icon } from './views/icons.tsx';
import { Info } from './views/Info.tsx';
import { Login } from './views/Login.tsx';
import { Side, tabs, type Tab } from './views/Side.tsx';
import { UiProvider } from './views/ui.tsx';

export function App() {
  const { phase, status } = useChat((s) => ({ phase: s.phase, status: s.status }));
  if (phase === 'loading') return <div className="wait"><span className="logo"><Icon name="chats" /></span></div>;
  if (phase === 'signed_out') return <Login />;
  if (status === 'replaced') return (
    <main className="wait"><span className="logo"><Icon name="chats" /></span><h1>Chat App is open in another tab</h1><p className="soft">You can use it in one tab at a time.</p>
      <button className="btn" onClick={() => location.reload()}>Use it here</button></main>
  );
  return <Shell />;
}

function Shell() {
  const client = useClient();
  const chat = useChat((s) => s.open);
  const [tab, setTab] = useState<Tab>('chats'), [info, setInfo] = useState(false), [target, setTarget] = useState<{ chat: ChatKey; id: string } | null>(null);
  const open = (key: ChatKey, message?: string) => {
    setTarget(message ? { chat: key, id: message } : null);
    if (key !== chat) setInfo(false);
    void client.openChat(key);
  };
  const close = () => { setInfo(false); void client.openChat(null); };
  useEffect(() => {
    const key = (e: KeyboardEvent) => { if (e.key !== 'Escape' || document.querySelector('dialog[open], .menu')) return; if (info) setInfo(false); else close(); };
    addEventListener('keydown', key);
    return () => removeEventListener('keydown', key);
  });
  return (
    <UiProvider open={open}>
      <div className={`web ${chat ? 'open' : ''} ${chat && info ? 'info' : ''}`}>
        <nav className="rail" aria-label="Main">
          {tabs.map((t) => <button key={t.id} className={t.id === 'settings' ? 'end' : ''} aria-pressed={tab === t.id} aria-label={t.name} title={t.name} onClick={() => { setTab(t.id); if (innerWidth <= 800) close(); }}><Icon name={t.id} /></button>)}
        </nav>
        <Side tab={tab} setTab={setTab} />
        {chat ? <Conversation key={chat} chat={chat} target={target?.chat === chat ? target : null} info={info} setInfo={setInfo} back={close} />
          : <section className="chat none"><span className="logo"><Icon name="chats" /></span><h2>Your chats, on this computer</h2><p className="soft">Choose a chat on the left. New messages arrive even when your phone is off.</p></section>}
        {chat && info && <Info key={`i-${chat}`} chat={chat} onClose={() => setInfo(false)} />}
        <CallLayer />
      </div>
    </UiProvider>
  );
}
