import { Client } from '@chat/core';
import { ClientProvider } from '@chat/core/react';
import { createRoot } from 'react-dom/client';
import { App } from './App.tsx';
import { browserCalls, browserPlatform } from './platform/index.ts';
import './style.css';

const client = new Client(browserPlatform());
client.calls.media = browserCalls;
const look = () => client.setVisible(document.visibilityState === 'visible');
document.addEventListener('visibilitychange', look);
addEventListener('focus', () => client.connection.wake());
addEventListener('online', () => client.connection.wake());
addEventListener('beforeunload', (e) => { const c = client.store.get().call; if (c && c.phase !== 'ended' && c.phase !== 'ringing') e.preventDefault(); });
look();
createRoot(document.getElementById('root')!).render(<ClientProvider client={client}><App /></ClientProvider>);
void client.start().then(() => navigator.storage?.persist?.(), (e: unknown) => {
  console.error('start', String(e));
  document.getElementById('root')!.textContent = 'This browser did not open its database. Leave private mode, or free some space, and load the page again.';
});
