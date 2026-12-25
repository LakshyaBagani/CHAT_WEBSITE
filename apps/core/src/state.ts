import type { ActiveCall } from './calls.ts';
import type { Status } from './connection.ts';
import { chatRef, comparePosition, type ChatKey } from './ids.ts';
import type { Content, LinkedDevice, Me, Position } from './protocol.ts';
import type { CallRow, Chat, Contact, Group, Message, User } from './storage.ts';

export interface Window { messages: Message[]; more: boolean }
export interface Transfer { id: string; role: 'sending' | 'receiving'; done: number; total: number | null; state: 'waiting' | 'running' | 'finished' | 'cancelled'; qr?: string; expires?: number }

export interface State {
  phase: 'loading' | 'signed_out' | 'ready';
  ended: string | null;
  status: Status;
  me: Me | null;
  userId: string; deviceId: string;
  chats: Record<ChatKey, Chat>;
  windows: Record<ChatKey, Window>;
  open: ChatKey | null;
  users: Record<string, User>;
  groups: Record<string, Group>;
  contacts: Record<string, Contact>;
  blocked: Record<string, true>;
  /** How far someone has received or read a chat: "<chat>|<user>|<kind>". */
  ticks: Record<string, Position>;
  typing: Record<ChatKey, Record<string, { kind: 'text' | 'voice'; until: number }>>;
  presence: Record<string, { online: boolean; last_seen_ms: number }>;
  /** Edits, deletes and reactions of this device that the server has not confirmed, by target. */
  pending: Record<string, Content[]>;
  progress: Record<string, number>;
  devices: LinkedDevice[] | null;
  calls: CallRow[];
  call: ActiveCall | null;
  groupCalls: Record<string, { call_id: string; video: boolean }>;
  transfer: Transfer | null;
}
export const emptyState = (): State => ({
  phase: 'loading', ended: null, status: 'offline', me: null, userId: '', deviceId: '', chats: {}, windows: {}, open: null, users: {}, groups: {},
  contacts: {}, blocked: {}, ticks: {}, typing: {}, presence: {}, pending: {}, progress: {}, devices: null, calls: [], call: null, groupCalls: {}, transfer: null,
});

// ---- What the views show ----

export function userName(s: State, id: string): string {
  if (id === s.userId) return 'You';
  return s.contacts[id]?.name || s.users[id]?.display_name || s.contacts[id]?.phone || 'Unknown';
}
export const firstName = (s: State, id: string): string => userName(s, id).split(' ')[0]!;
export function chatName(s: State, key: ChatKey): string {
  const c = chatRef(key);
  return c.kind === 'group' ? s.groups[c.id]?.name || 'Group' : userName(s, c.id);
}

/** The conversations, the most recent first. */
export function chatList(s: State): Chat[] {
  const groups = Object.values(s.groups).filter((g) => !g.left && !s.chats[`group:${g.group_id}`]).map((g): Chat => ({ key: `group:${g.group_id}`, latest: {}, read: {} }));
  return Object.values(s.chats).filter((c) => c.last || (c.key.startsWith('group:') && s.groups[chatRef(c.key).id]?.left === false)).concat(groups)
    .sort((a, b) => chatTime(s, b) - chatTime(s, a));
}
export const chatTime = (s: State, c: Chat): number => c.last?.at ?? s.groups[chatRef(c.key).id]?.created_at_ms ?? 0;
export const isMuted = (c: Chat | undefined, now = Date.now()): boolean => !!c?.mutedUntil && (c.mutedUntil < 0 || c.mutedUntil > now);

/** A message with the changes that are still on their way to the server. */
export function withPending(s: State, m: Message): Message {
  const changes = s.pending[m.id];
  if (!changes || m.deleted) return m;
  let out = m;
  for (const c of changes) {
    if (c.delete) return { ...m, deleted: 'sender', content: undefined, reactions: undefined };
    if (c.edit) out = { ...out, edited: out.edited ?? { saved_at_ms: 0, message_id: '' }, content: { ...out.content, text: { text: c.edit.text }, mentions: c.edit.mentions } };
    if (c.reaction) {
      const reactions = { ...out.reactions };
      if (c.reaction.emoji) reactions[s.userId] = { emoji: c.reaction.emoji, at: { saved_at_ms: 0, message_id: '' } };
      else delete reactions[s.userId];
      out = { ...out, reactions };
    }
  }
  return out;
}

export type Tick = 'uploading' | 'sending' | 'failed' | 'sent' | 'delivered' | 'read';
/** In a group a tick counts only when every current member has reached the message. */
export function tickOf(s: State, m: Message): Tick {
  if (m.status) return m.status;
  const c = chatRef(m.chat), at: Position = { saved_at_ms: m.at, message_id: m.id };
  const people = c.kind === 'direct' ? [c.id] : (s.groups[c.id]?.members ?? []).map((x) => x.user_id).filter((u) => u !== s.userId);
  if (!people.length) return 'sent';
  const reached = (u: string, kind: string) => comparePosition(s.ticks[`${m.chat}|${u}|${kind}`], at) >= 0;
  if (people.every((u) => reached(u, 'read'))) return 'read';
  return people.every((u) => reached(u, 'delivered') || reached(u, 'read')) ? 'delivered' : 'sent';
}

/** One line about a message, for the chat list, replies and notifications. */
export function describe(s: State, m: Message): string {
  if (m.deleted) return m.deleted === 'admin' ? 'Deleted by admin' : m.sender === s.userId ? 'You deleted this message' : 'This message was deleted';
  if (m.missed) return m.missed.caller_id === s.userId ? 'Call not answered' : `Missed ${m.missed.video ? 'video' : 'voice'} call`;
  if (m.event) return describeEvent(s, m);
  return m.content ? describeContent(m.content) : '';
}
export function describeContent(c: Content): string {
  if (c.text) return c.text.text;
  if (c.gif) return 'GIF';
  if (!c.media) return '';
  const { kind, caption, file_name, duration_ms } = c.media;
  if (kind === 'voice') return `Voice message (${clock(duration_ms / 1000)})`;
  return caption || (kind === 'photo' ? 'Photo' : kind === 'video' ? 'Video' : file_name || 'Document');
}
export const clock = (seconds: number): string => {
  const t = Math.max(0, Math.round(seconds)), h = Math.floor(t / 3600), m = Math.floor(t / 60) % 60;
  return (h ? `${h}:${String(m).padStart(2, '0')}` : String(m)) + ':' + String(t % 60).padStart(2, '0');
};
function describeEvent(s: State, m: Message): string {
  const { change: c, actor_id } = m.event!;
  const who = userName(s, actor_id), names = (ids: string[]) => {
    const n = ids.slice(0, 3).map((u) => (u === s.userId ? 'you' : userName(s, u)));
    return ids.length > 3 ? `${n.join(', ')} and ${ids.length - 3} more` : n.join(' and ');
  };
  if (c.created) return `${who} created the group`;
  if (c.members_added) return `${who} added ${names(c.members_added.user_ids)}`;
  if (c.members_removed) return c.members_removed.left ? `${userName(s, c.members_removed.user_ids[0]!)} left` : `${who} removed ${names(c.members_removed.user_ids)}`;
  if (c.role_changed) {
    const you = c.role_changed.user_id === s.userId, name = userName(s, c.role_changed.user_id);
    return c.role_changed.role === 'admin' ? `${name} ${you ? 'are' : 'is'} now an admin` : `${name} ${you ? 'are' : 'is'} no longer an admin`;
  }
  if (c.info_changed) return `${who} changed the group info`;
  return `${who} changed the group settings`;
}

export const mayDo = (g: Group | undefined, me: string, what: 'send_policy' | 'edit_info_policy' | 'add_members_policy'): boolean =>
  !!g && !g.left && (g[what] === 'all' || roleIn(g, me) === 'admin');
export const roleIn = (g: Group | undefined, user: string) => g?.members.find((m) => m.user_id === user)?.role;

export const editTime = 15 * 60_000, deleteTime = 3 * 3600_000;
export function mayChange(s: State, m: Message, now = Date.now()): { edit: boolean; remove: boolean } {
  const live = !m.status && !m.deleted && !!m.content, mine = m.sender === s.userId, c = chatRef(m.chat);
  const admin = c.kind === 'group' && roleIn(s.groups[c.id], s.userId) === 'admin';
  return { edit: live && mine && !!m.content?.text && now - m.at < editTime, remove: live && (mine || admin) && now - m.at < deleteTime };
}
/** Why a message was refused. */
export const refusal = (reason: string | undefined): string => ({
  not_member: 'You are no longer in this group.', admins_only: 'Only admins can send messages here.', unknown_chat: 'This account no longer exists.',
  you_blocked_user: 'Unblock this contact to send a message.', too_late: 'It is too late to change this message.', upload: 'The file could not be sent.',
} as Record<string, string>)[reason ?? ''] ?? 'The message could not be sent.';
