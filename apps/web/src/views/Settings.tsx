import type { LinkedDevice } from '@chat/core';
import { useChat, useClient } from '@chat/core/react';
import { useEffect, useState, type ReactNode } from 'react';
import { Icon } from './icons.tsx';
import { square } from './media.ts';
import { when } from './time.ts';
import { Act, Face, Line, Name, useTry, useUi } from './ui.tsx';

type Page = 'profile' | 'blocked' | 'devices' | 'theme' | null;
const themes = [['system', 'Same as the system'], ['light', 'Light'], ['dark', 'Dark']] as const;
const savedTheme = () => localStorage.getItem('theme') ?? 'system';
const query = matchMedia('(prefers-color-scheme: dark)');
export function applyTheme(): void {
  const t = savedTheme();
  document.documentElement.dataset.theme = t === 'dark' || (t === 'system' && query.matches) ? 'dark' : 'light';
}
query.addEventListener('change', applyTheme);

export function Settings() {
  const client = useClient(), ui = useUi(), [attempt] = useTry();
  const [page, setPage] = useState<Page>(null);
  const { me, blocked } = useChat((s) => ({ me: s.me, blocked: Object.keys(s.blocked).length }));
  const back = () => setPage(null);
  if (page === 'profile') return <Profile back={back} />;
  if (page === 'blocked') return <Blocked back={back} />;
  if (page === 'devices') return <Devices back={back} />;
  if (page === 'theme') return <Theme back={back} />;
  return (
    <>
      <header><h1>Settings</h1></header>
      <div className="list">
        <button className="me-card" onClick={() => setPage('profile')}>
          <Face user={client.store.get().userId} size={60} />
          <span className="grow"><b className="cut">{me?.display_name || 'Add your name'}</b><span className="soft cut">{me?.phone}</span></span>
        </button>
        <div className="acts">
          <Act icon="contacts" sub="Name, about, photo" onClick={() => setPage('profile')}>Profile</Act>
          <Act icon="lock" sub={blocked ? `${blocked} blocked ${blocked === 1 ? 'contact' : 'contacts'}` : 'Blocked contacts'} onClick={() => setPage('blocked')}>Privacy</Act>
          <Act icon="lap" sub="Your phone and browsers" onClick={() => setPage('devices')}>Linked devices</Act>
          <Act icon="theme" sub={themes.find((t) => t[0] === savedTheme())?.[1]} onClick={() => setPage('theme')}>Appearance</Act>
          <Act icon="out" sub="Removes the chats from this browser" onClick={async () => {
            if (await ui.ask({ title: 'Log out of this browser?', text: 'Your chats stay on your phone. They are removed from this browser.', ok: 'Log out', bad: true })) void attempt(() => client.logOut());
          }}>Log out</Act>
        </div>
      </div>
    </>
  );
}
const Sub = ({ title, back, children }: { title: string; back(): void; children: ReactNode }) => <>
  <header className="sub-h"><button className="ib" onClick={back} aria-label="Back"><Icon name="back" /></button><h1>{title}</h1></header>
  <div className="list">{children}</div>
</>;

function Profile({ back }: { back(): void }) {
  const client = useClient(), [attempt, busy] = useTry();
  const me = useChat((s) => s.me);
  const [name, setName] = useState(me?.display_name ?? ''), [about, setAbout] = useState(me?.about ?? '');
  const changed = name.trim() !== (me?.display_name ?? '') || about.trim() !== (me?.about ?? '');
  return (
    <Sub title="Profile" back={back}>
      <form className="pad fields" onSubmit={(e) => { e.preventDefault(); void attempt(() => client.updateMe({ display_name: name.trim(), about: about.trim() })); }}>
        <div className="photo-edit">
          <Face user={client.store.get().userId} size={140} />
          <div className="line">
            <label className="txt">{me?.avatar_file_id ? 'Change photo' : 'Add photo'}<input type="file" accept="image/*" className="hide" disabled={busy} onChange={(e) => { const f = e.target.files?.[0]; e.target.value = ''; if (f) void attempt(async () => client.setAvatar(await square(f).catch(() => { throw new Error('This picture could not be read.'); }))); }} /></label>
            {me?.avatar_file_id && <button type="button" className="txt bad" disabled={busy} onClick={() => void attempt(() => client.setAvatar(null))}>Remove</button>}
          </div>
        </div>
        <label>Name<input value={name} maxLength={50} onChange={(e) => setName(e.target.value)} /></label>
        <label>About<input value={about} maxLength={140} onChange={(e) => setAbout(e.target.value)} placeholder="A few words about you" /></label>
        <label>Phone number<input value={me?.phone ?? ''} readOnly /></label>
        <button className="btn" disabled={!changed || !name.trim() || busy}>{busy ? 'Saving…' : 'Save'}</button>
      </form>
    </Sub>
  );
}
function Blocked({ back }: { back(): void }) {
  const client = useClient(), [attempt] = useTry();
  const ids = useChat((s) => Object.keys(s.blocked));
  return (
    <Sub title="Blocked contacts" back={back}>
      <p className="soft pad">Blocked contacts cannot call you or send you messages.</p>
      {ids.map((id) => <Line key={id} face={<Face user={id} size={44} />} name={<Name user={id} />} end={<button className="txt" onClick={() => void attempt(() => client.block(id, false))}>Unblock</button>} />)}
      {!ids.length && <p className="empty">Nobody is blocked.</p>}
    </Sub>
  );
}
function Devices({ back }: { back(): void }) {
  const client = useClient(), [attempt] = useTry();
  const list = useChat((s) => s.devices);
  useEffect(() => { void attempt(() => client.loadDevices()); }, [client]);
  const text = (d: LinkedDevice) => (d.current ? 'This browser' : `Last active ${when(d.last_active_at_ms)}`);
  return (
    <Sub title="Linked devices" back={back}>
      {list?.map((d) => <Line key={d.device_id} face={<span className="av plain"><Icon name={d.kind === 'phone' ? 'phone' : 'lap'} /></span>} name={d.name || (d.kind === 'phone' ? 'Phone' : 'Browser')} sub={text(d)} />)}
      {!list && <p className="empty">Loading…</p>}
      <p className="soft pad">To remove a device or link another one, open Linked devices on your phone.</p>
    </Sub>
  );
}
function Theme({ back }: { back(): void }) {
  const [theme, setTheme] = useState(savedTheme);
  return (
    <Sub title="Appearance" back={back}>
      <div className="pad choices" role="radiogroup" aria-label="Appearance">{themes.map(([id, name]) => <label key={id}><input type="radio" name="theme" checked={theme === id} onChange={() => { localStorage.setItem('theme', id); setTheme(id); applyTheme(); }} />{name}</label>)}</div>
    </Sub>
  );
}
