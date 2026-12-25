import type { ChatKey } from './ids.ts';
import type { Content, GroupInfo, LogMessage, Member, Position, Profile, GroupEvent, MissedCall, FileKind } from './protocol.ts';

/** A line in a chat: a message, a change of the group, or a missed call. */
export interface Message {
  id: string; chat: ChatKey; sender: string; at: number;
  content?: Content;
  event?: GroupEvent; missed?: MissedCall;
  status?: 'uploading' | 'sending' | 'failed';
  reason?: string;
  edited?: Position;
  deleted?: 'sender' | 'admin';
  reactions?: Record<string, { emoji: string; at: Position }>;
}
export interface Chat {
  key: ChatKey;
  last?: Message;
  mutedUntil?: number;
  /** For each sender: how far their messages have come, and how far they were read here. */
  latest: Record<string, Position>;
  read: Record<string, Position>;
  draft?: string;
}
export interface Group extends GroupInfo { members: Member[]; left?: boolean }
export interface User extends Profile { fetched_at: number }
export interface Contact { user_id: string; name: string; phone: string }
export interface OutboxRow { id: string; chat: ChatKey; content: Content; prev: string | null; order: number }
export interface UploadRow {
  id: string; chat: ChatKey; content: Content; file_id?: string; part_size?: number; part_count?: number;
}
export interface CallRow { id: string; chat: ChatKey; caller: string; video: boolean; at: number; outcome: string; seconds: number }
export interface Held { id: string; message: LogMessage; until: number }
export type { FileKind };

export interface Tables {
  meta: any;
  chats: Chat;
  messages: Message;
  /** Every message id and entry id that was saved, with the time. */
  known: number;
  /** Edits, deletes and reactions whose message is not here, by the id of that message. */
  waiting: LogMessage[];
  held: Held;
  outbox: OutboxRow;
  uploads: UploadRow;
  ticks: Position;
  users: User;
  groups: Group;
  contacts: Contact;
  calls: CallRow;
}
export type Table = keyof Tables;
export const tables: Table[] = ['meta', 'chats', 'messages', 'known', 'waiting', 'held', 'outbox', 'uploads', 'ticks', 'users', 'groups', 'contacts', 'calls'];

export interface Write { table: Table; key: string; value: unknown | undefined }

/** The database of the device. commit is all or nothing. */
export interface Storage {
  open(userId: string): Promise<void>;
  get<T extends Table>(table: T, key: string): Promise<Tables[T] | undefined>;
  all<T extends Table>(table: T): Promise<Tables[T][]>;
  entries<T extends Table>(table: T): Promise<[string, Tables[T]][]>;
  /** The newest messages before a place, the oldest first. Without a chat: of all chats. */
  messages(chat: ChatKey | null, before: Position | null, limit: number): Promise<Message[]>;
  /** The newest messages whose text, caption or file name has all the words. */
  search(words: string, chat: ChatKey | null, limit: number): Promise<Message[]>;
  commit(writes: Write[]): Promise<void>;
  /** Deletes everything of this user. */
  destroy(): Promise<void>;
}

export const searchText = (m: Message): string =>
  m.deleted || !m.content ? '' : [m.content.text?.text, m.content.media?.caption, m.content.media?.kind === 'document' ? m.content.media.file_name : ''].filter(Boolean).join(' ');

/** One change of the database. Reads see its own writes. */
export class Tx {
  readonly writes = new Map<string, Write>();
  private storage: Storage;
  constructor(storage: Storage) { this.storage = storage; }
  async get<T extends Table>(table: T, key: string): Promise<Tables[T] | undefined> {
    const w = this.writes.get(`${table}/${key}`);
    return w ? (w.value as Tables[T] | undefined) : this.storage.get(table, key);
  }
  put<T extends Table>(table: T, key: string, value: Tables[T]): void { this.writes.set(`${table}/${key}`, { table, key, value }); }
  remove(table: Table, key: string): void { this.writes.set(`${table}/${key}`, { table, key, value: undefined }); }
}

/** A database in memory, for tests. */
export class MemoryStorage implements Storage {
  private data = new Map<Table, Map<string, any>>();
  async open(): Promise<void> { for (const t of tables) if (!this.data.has(t)) this.data.set(t, new Map()); }
  async get(table: Table, key: string): Promise<any> { return structuredClone(this.data.get(table)!.get(key)); }
  async all(table: Table): Promise<any[]> { return structuredClone([...this.data.get(table)!.values()]); }
  async entries(table: Table): Promise<any> { return structuredClone([...this.data.get(table)!.entries()]); }
  private sorted(chat: ChatKey | null): Message[] {
    return ([...this.data.get('messages')!.values()] as Message[]).filter((m) => !chat || m.chat === chat).sort(byPlace);
  }
  async messages(chat: ChatKey | null, before: Position | null, limit: number): Promise<Message[]> {
    return structuredClone(this.sorted(chat).filter((m) => !before || byPlace(m, { at: before.saved_at_ms, id: before.message_id }) < 0).slice(-limit));
  }
  async search(words: string, chat: ChatKey | null, limit: number): Promise<Message[]> {
    const w = words.toLowerCase().split(/\s+/).filter(Boolean);
    return structuredClone(this.sorted(chat).filter((m) => { const t = searchText(m).toLowerCase(); return w.length > 0 && w.every((x) => t.includes(x)); }).reverse().slice(0, limit));
  }
  async commit(writes: Write[]): Promise<void> {
    for (const w of structuredClone(writes)) {
      if (w.value === undefined) this.data.get(w.table)!.delete(w.key);
      else this.data.get(w.table)!.set(w.key, w.value);
    }
  }
  async destroy(): Promise<void> { this.data.clear(); await this.open(); }
}

export const byPlace = (a: { at: number; id: string }, b: { at: number; id: string }): number => a.at - b.at || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0);
