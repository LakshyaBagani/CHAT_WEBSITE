import { chatRef, isMuted, mayDo, roleIn, userName, type ChatKey, type Policies } from '@chat/core';
import { useChat, useClient } from '@chat/core/react';
import { useEffect, useState } from 'react';
import { NewGroup } from './Group.tsx';
import { Icon } from './icons.tsx';
import { when } from './time.ts';
import { Act, ChatFace, Dialog, Face, Picker, useChatName, useTry, useUi } from './ui.tsx';

export function Info({ chat, onClose }: { chat: ChatKey; onClose(): void }) {
  const c = chatRef(chat);
  return (
    <aside className="panel" aria-label={c.kind === 'group' ? 'Group info' : 'Contact info'}>
      <header><button className="ib" onClick={onClose} aria-label="Close"><Icon name="x" /></button>{c.kind === 'group' ? 'Group info' : 'Contact info'}</header>
      {c.kind === 'group' ? <GroupInfo id={c.id} /> : <Person user={c.id} />}
      <ChatActions chat={chat} onClose={onClose} />
    </aside>
  );
}

function Person({ user }: { user: string }) {
  const p = useChat((s) => ({ name: userName(s, user), own: s.users[user]?.display_name, about: s.users[user]?.about, phone: s.contacts[user]?.phone, on: s.presence[user]?.online, seen: s.presence[user]?.last_seen_ms }));
  const shared = useChat((s) => Object.values(s.groups).filter((g) => !g.left && g.members.some((m) => m.user_id === user)).map((g) => g.group_id));
  const ui = useUi();
  const [group, setGroup] = useState(false);
  return (
    <>
      <div className="card top"><Face user={user} size={150} /><h2>{p.name}</h2>
        {p.phone && <span className="soft">{p.phone}</span>}
        {p.own && p.own !== p.name && <span className="soft">~{p.own}</span>}
        <span className="soft">{p.on ? 'online' : p.seen ? `last seen ${when(p.seen)}` : ''}</span></div>
      {p.about && <div className="card"><h3>About</h3>{p.about}</div>}
      <div className="card"><h3>{shared.length ? `${shared.length} ${shared.length === 1 ? 'group' : 'groups'} in common` : 'No groups in common'}</h3>
        {shared.map((g) => <button key={g} className="p" onClick={() => ui.open(`group:${g}`)}><ChatFace chat={`group:${g}`} size={38} /><GroupName id={g} /></button>)}
        <Act icon="plus" onClick={() => setGroup(true)}>Create a group with {p.name}</Act></div>
      {group && <NewGroup first={[user]} onClose={() => setGroup(false)} />}
    </>
  );
}
const GroupName = ({ id }: { id: string }) => <span className="grow cut">{useChatName(`group:${id}`)}</span>;

const policies: { key: keyof Policies; name: string }[] = [
  { key: 'send_policy', name: 'Send messages' }, { key: 'edit_info_policy', name: 'Change the name and description' }, { key: 'add_members_policy', name: 'Add members' },
];
function GroupInfo({ id }: { id: string }) {
  const client = useClient(), ui = useUi(), [attempt, busy] = useTry();
  const g = useChat((s) => s.groups[id]), me = useChat((s) => s.userId);
  const names = useChat((s) => Object.fromEntries((s.groups[id]?.members ?? []).map((m) => [m.user_id, userName(s, m.user_id)])));
  const [edit, setEdit] = useState(false), [add, setAdd] = useState(false), [chosen, setChosen] = useState<string[]>([]), [menu, setMenu] = useState('');
  const [name, setName] = useState(''), [about, setAbout] = useState('');
  useEffect(() => {
    if (!menu) return;
    const close = (e: Event) => { if (!(e.target as Element).closest?.('.menu, [aria-expanded]')) setMenu(''); };
    addEventListener('pointerdown', close);
    return () => removeEventListener('pointerdown', close);
  }, [menu]);
  if (!g) return <p className="empty">Loading…</p>;
  const admin = !g.left && roleIn(g, me) === 'admin', mayEdit = mayDo(g, me, 'edit_info_policy');
  const members = [...g.members].sort((a, b) => Number(b.user_id === me) - Number(a.user_id === me) || Number(b.role === 'admin') - Number(a.role === 'admin') || (names[a.user_id] ?? '').localeCompare(names[b.user_id] ?? ''));
  return (
    <>
      <div className="card top"><ChatFace chat={`group:${id}`} size={150} /><h2>{g.name}</h2><span className="soft">Group, {g.members.length} members</span></div>
      <div className="card"><h3>Description</h3><p className="text">{g.description || <span className="soft">No description</span>}</p>
        {mayEdit && <Act icon="edit" onClick={() => { setName(g.name); setAbout(g.description); setEdit(true); }}>Change name and description</Act>}</div>
      {admin && <div className="card"><h3>Who can do this</h3>
        {policies.map((p) => <label key={p.key} className="policy"><span className="grow">{p.name}</span>
          <select value={g[p.key]} disabled={busy} onChange={(e) => void attempt(() => client.updatePolicies(id, { [p.key]: e.target.value }))}><option value="all">Everyone</option><option value="admins">Admins</option></select></label>)}</div>}
      <div className="card"><h3>{g.members.length} members</h3>
        {mayDo(g, me, 'add_members_policy') && <Act icon="plus" onClick={() => { setChosen([]); setAdd(true); }}>Add members</Act>}
        {members.map((m) => (
          <div key={m.user_id} className="p">
            <Face user={m.user_id} size={38} /><span className="grow cut">{names[m.user_id]}</span>
            {m.role === 'admin' && <span className="tag">Admin</span>}
            {m.user_id !== me && <button className="ib" onClick={() => setMenu(menu === m.user_id ? '' : m.user_id)} aria-label={`Options for ${names[m.user_id]}`} aria-expanded={menu === m.user_id}><Icon name="down" /></button>}
            {menu === m.user_id && <div className="menu" role="menu">
              <button role="menuitem" onClick={() => { setMenu(''); ui.open(`direct:${m.user_id}`); }}><Icon name="chats" />Message</button>
              {admin && <button role="menuitem" onClick={() => { setMenu(''); void attempt(() => client.setRole(id, m.user_id, m.role === 'admin' ? 'member' : 'admin')); }}><Icon name="contacts" />{m.role === 'admin' ? 'Remove as admin' : 'Make admin'}</button>}
              {admin && <button role="menuitem" className="bad" onClick={async () => {
                setMenu('');
                if (await ui.ask({ title: `Remove ${names[m.user_id]}?`, text: 'They will not get new messages of this group.', ok: 'Remove', bad: true })) void attempt(() => client.removeMember(id, m.user_id));
              }}><Icon name="del" />Remove from group</button>}
            </div>}
          </div>
        ))}
      </div>
      {edit && <Dialog title="Group name and description" onClose={() => setEdit(false)}>
        <form onSubmit={(e) => { e.preventDefault(); void attempt(() => client.updateGroup(id, { name: name.trim(), description: about.trim() })).then((ok) => { if (ok) setEdit(false); }); }}>
          <div className="pad fields"><label>Group name<input value={name} maxLength={100} onChange={(e) => setName(e.target.value)} /></label>
            <label>Description<textarea value={about} maxLength={512} rows={4} onChange={(e) => setAbout(e.target.value)} /></label></div>
          <footer><button className="btn" disabled={!name.trim() || busy}>Save</button></footer>
        </form>
      </Dialog>}
      {add && <Dialog title="Add members" onClose={() => setAdd(false)}>
        <Picker chosen={chosen} onChange={setChosen} without={g.members.map((m) => m.user_id)} />
        <footer><button className="btn" disabled={!chosen.length || busy} onClick={() => void attempt(() => client.addMembers(id, chosen)).then((ok) => { if (ok) setAdd(false); })}>Add {chosen.length || ''}</button></footer>
      </Dialog>}
    </>
  );
}

function ChatActions({ chat, onClose }: { chat: ChatKey; onClose(): void }) {
  const client = useClient(), ui = useUi(), [attempt] = useTry(), c = chatRef(chat), name = useChatName(chat);
  const { muted, until, blocked, left } = useChat((s) => ({ muted: isMuted(s.chats[chat]), until: s.chats[chat]?.mutedUntil ?? 0, blocked: !!s.blocked[c.id], left: !!s.groups[c.id]?.left }));
  const [mute, setMute] = useState(false);
  return (
    <div className="card">
      <Act icon={muted ? 'mute' : 'bell'} sub={muted ? (until < 0 ? 'Always' : `Until ${when(until)}`) : undefined} onClick={() => (muted ? void attempt(() => client.mute(chat, null)) : setMute(true))}>{muted ? 'Unmute notifications' : 'Mute notifications'}</Act>
      <Act icon="del" bad onClick={async () => {
        if (await ui.ask({ title: 'Delete this chat?', text: 'The messages are deleted on all your devices. Other people keep them.', ok: 'Delete chat', bad: true })) void attempt(() => client.deleteChat(chat)).then((ok) => { if (ok) onClose(); });
      }}>Delete chat</Act>
      {c.kind === 'direct' && <Act icon="block" bad={!blocked} onClick={async () => {
        if (blocked || await ui.ask({ title: `Block ${name}?`, text: 'They cannot call you or send you messages.', ok: 'Block', bad: true })) void attempt(() => client.block(c.id, !blocked));
      }}>{blocked ? 'Unblock' : 'Block'} {name}</Act>}
      {c.kind === 'group' && !left && <Act icon="out" bad onClick={async () => {
        if (await ui.ask({ title: `Leave ${name}?`, text: 'You will not get new messages of this group.', ok: 'Leave group', bad: true })) void attempt(() => client.leaveGroup(c.id));
      }}>Leave group</Act>}
      {mute && <Dialog title="Mute notifications" onClose={() => setMute(false)}>
        <div className="acts pad">{([['8h', '8 hours'], ['1w', '1 week'], ['always', 'Always']] as const).map(([how, text]) => <Act key={how} icon="mute" onClick={() => { setMute(false); void attempt(() => client.mute(chat, how)); }}>{text}</Act>)}</div>
      </Dialog>}
    </div>
  );
}
