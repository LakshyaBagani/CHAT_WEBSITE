import type { LinkSession } from '@chat/core';
import { useChat, useClient } from '@chat/core/react';
import { useEffect, useState } from 'react';
import { encode } from 'uqr';
import { deviceName } from '../platform/index.ts';

const reasons: Record<string, string> = {
  logged_out: 'This browser was logged out.', removed: 'This browser was logged out from your phone.',
  account_deleted: 'This account was deleted.', expired: 'You were logged out because this browser was not used for a while.',
};
const rounds = 5; // a page that nobody looks at stops after 15 minutes

export function Login() {
  const client = useClient();
  const ended = useChat((s) => s.ended);
  const [link, setLink] = useState<LinkSession | null>(null);
  const [state, setState] = useState<'loading' | 'waiting' | 'offline' | 'old'>('loading');
  const [again, setAgain] = useState(0);
  useEffect(() => {
    const stop = new AbortController();
    void (async () => {
      setState('loading');
      for (let i = 0; i < rounds && !stop.signal.aborted; i++) {
        try {
          const l = await client.startLink(deviceName());
          if (stop.signal.aborted) return;
          setLink(l);
          setState('waiting');
          if (await client.waitForLink(l, stop.signal)) return;
        } catch {
          if (stop.signal.aborted) return;
          setState('offline');
          await new Promise((r) => setTimeout(r, 4000));
        }
      }
      if (!stop.signal.aborted) { setLink(null); setState('old'); }
    })();
    return () => stop.abort();
  }, [client, again]);

  return (
    <main className="linkup">
      <div>
        <div>
          <h1>Log in with your phone</h1>
          {ended && <p className="note" role="status">{reasons[ended] ?? 'Your login has ended.'}</p>}
          <ol>
            <li>Open Chat App on your phone</li>
            <li>Go to <b>Settings</b>, then <b>Linked devices</b></li>
            <li>Tap <b>Link a device</b> and scan this code</li>
          </ol>
          <p className="soft">No camera? Type this code on your phone:</p>
          <p className="code" data-testid="link-code">{link ? `${link.code.slice(0, 4)}-${link.code.slice(4)}` : '····-····'}</p>
        </div>
        <div className="qr">
          {link && state === 'waiting' ? <Qr text={link.qr} />
            : state === 'old' ? <button className="btn" onClick={() => setAgain(again + 1)}>Show a new code</button>
            : <span className="soft">{state === 'offline' ? 'No connection. Trying again…' : 'Loading…'}</span>}
        </div>
      </div>
    </main>
  );
}
function Qr({ text }: { text: string }) {
  const { data, size } = encode(text, { border: 0, ecc: 'M' });
  const d = data.flatMap((row, y) => row.map((on, x) => (on ? `M${x} ${y}h1v1h-1z` : ''))).join('');
  return <svg width="248" height="248" viewBox={`0 0 ${size} ${size}`} shapeRendering="crispEdges" role="img" aria-label="QR code for logging in"><path fill="#111B1F" d={d} /></svg>;
}
