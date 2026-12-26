import { Api, ApiError, OfflineError } from './api.ts';
import { Calls } from './calls.ts';
import { Connection, FrameError } from './connection.ts';
import { bytesSource, download, FileGone, newKey, plainSize, upload } from './files.ts';
import { History } from './history.ts';
import { chatKey, chatRef, comparePosition, idTime, newId, randomId, type ChatKey } from './ids.ts';
import { Outbox } from './outbox.ts';
import { sessionOf, type Platform, type Session, type Source } from './platform.ts';
import type {
  Content, Entry, FileKind, Frame, GroupInfo, LinkedDevice, LogMessage, Me, MediaContent, Member, Policies, Position, Profile, ReadUpTo, Role, SessionAnswer,
} from './protocol.ts';
import { describe, emptyState, type State } from './state.ts';
import { byPlace, Tx, type CallRow, type Chat, type Contact, type Message, type UploadRow, type Write } from './storage.ts';
import { Store } from './store.ts';

const holdFor = 10_000;
const page = 50;
const keepKnown = 40 * 24 * 3600_000;
const typingFor = 7000;
const freshFor = 10 * 60_000;

export interface OutgoingFile {
  kind: FileKind; source: Source; mime: string; name: string;
  preview?: string; width?: number; height?: number; duration_ms?: number; caption?: string;
}
export interface LinkSession { link_id: string; secret: string; code: string; qr: string; expires_at_ms: number }

/** The app without its views: login, messages, files and calls of one user on one device. */
export class Client {
  readonly store = new Store<State>(emptyState());
  readonly platform: Platform;
  readonly api: Api;
  readonly connection: Connection;
  readonly calls: Calls;
  readonly history: History;
  /** A short text for the user, such as an error. */
  notify: (text: string) => void = () => {};
  /** A new message from someone else, for a banner. */
  onMessage: (m: Message) => void = () => {};
  private outbox = new Outbox();
  private queue: Promise<unknown> = Promise.resolve();
  private savedSeq = 0;
  private order = 0;
  private ackDue = false;
  private visible = true;
  private ticker: ReturnType<typeof setInterval> | undefined;
  private wanted = new Set<string>();
  private staleGroups = new Set<string>();
  private groupTimer: ReturnType<typeof setTimeout> | undefined;
  private uploading = new Set<string>();
  private downloads = new Map<string, Promise<string>>();
  private asked = new Map<string, { resolve(id: string): void; reject(e: Error): void }>();
  private lastTyping = 0;
  private installId = '';

  constructor(platform: Platform) {
    this.platform = platform;
    this.api = new Api(platform);
    this.api.onSession = (s) => { void platform.session.save(s); };
    this.api.onEnded = (reason) => { void this.end(reason); };
    this.connection = new Connection(platform, this.api, {
      hello: () => ({ saved_seq: this.savedSeq, app_open: this.visible }),
      status: (status) => this.store.set({ status }),
      welcome: () => this.welcomed(),
      frame: (f) => this.receive(f),
      lost: () => { this.outbox.disconnected(); this.store.set({ typing: {}, presence: {} }); },
      ended: (reason) => { void this.end(reason); },
    });
    this.calls = new Calls(this);
    this.history = new History(this);
  }

  // ---- Start, login and logout ----

  async start(): Promise<void> {
    const s = await this.platform.session.load();
    if (s) await this.begin(s); else this.store.set({ phase: 'signed_out' });
  }

  private async begin(session: Session): Promise<void> {
    const { storage } = this.platform;
    await storage.open(session.user_id);
    if (await storage.get('meta', 'device') !== session.device_id) {
      // The numbers of the log belong to a device. The chats stay.
      await storage.commit([{ table: 'meta', key: 'device', value: session.device_id }, { table: 'meta', key: 'saved_seq', value: undefined }, { table: 'meta', key: 'chains', value: undefined },
        ...(await storage.all('outbox')).map((r): Write => ({ table: 'outbox', key: r.id, value: undefined }))]);
    }
    const byKey = <T,>(rows: [string, T][]): Record<string, T> => Object.fromEntries(rows);
    const [chats, users, groups, contacts, ticks, calls, outbox, chains, me, blocked] = await Promise.all([
      storage.entries('chats'), storage.entries('users'), storage.entries('groups'), storage.entries('contacts'), storage.entries('ticks'),
      storage.all('calls'), storage.all('outbox'), storage.get('meta', 'chains'), storage.get('meta', 'me'), storage.get('meta', 'blocked'),
    ]);
    this.savedSeq = (await storage.get('meta', 'saved_seq')) ?? 0;
    this.outbox = new Outbox();
    this.outbox.restore(outbox, chains ?? {});
    this.order = Math.max(0, ...outbox.map((r) => r.order));
    this.api.session = session;
    this.store.set({
      ...emptyState(), phase: 'ready', userId: session.user_id, deviceId: session.device_id, me: me ?? null, blocked: blocked ?? {},
      chats: byKey(chats), users: byKey(users), groups: byKey(groups), contacts: byKey(contacts), ticks: byKey(ticks), calls: calls.sort((a, b) => b.at - a.at),
    });
    this.showPending();
    this.connection.start();
    clearInterval(this.ticker);
    this.ticker = setInterval(() => this.tick(), 100);
    void this.prune();
    void this.history.resume();
  }

  private async install(): Promise<string> {
    if (!this.installId) this.installId = randomId(this.platform.crypto.random);
    return this.installId;
  }
  /** Asks for a login code by SMS. A demo number gets no SMS: its code is in the answer. */
  async requestCode(phone: string): Promise<{ challenge: string; demoCode?: string }> {
    const a = await this.api.post('/v1/auth/otp', { phone, install_id: await this.install() }, { auth: false });
    return { challenge: a.challenge_id, demoCode: a.demo_code };
  }
  async verifyCode(challenge: string, code: string, deviceName: string, keepOldPhone: boolean): Promise<SessionAnswer> {
    const a = await this.api.post<SessionAnswer>('/v1/auth/verify', {
      challenge_id: challenge, install_id: await this.install(), code, device_name: deviceName, keep_old_phone: keepOldPhone,
    }, { auth: false });
    await this.enter(a);
    return a;
  }
  /** A website asks to be linked. */
  startLink(deviceName: string): Promise<LinkSession> { return this.api.post('/v1/link/sessions', { device_name: deviceName }, { auth: false }); }
  /** Waits until a phone has approved. False when the code is too old. */
  async waitForLink(l: LinkSession, signal: AbortSignal): Promise<boolean> {
    while (!signal.aborted) {
      try {
        const a = await this.api.request<SessionAnswer>('GET', `/v1/link/sessions/${l.link_id}`, undefined, { auth: false, headers: { 'X-Link-Secret': l.secret }, timeoutMs: 35_000, signal });
        if (a.state === 'approved') { await this.enter(a); return true; }
      } catch (e) {
        if (signal.aborted) return false;
        if (e instanceof ApiError && e.status === 404) return false;
        await new Promise((r) => setTimeout(r, 2000));
      }
    }
    return false;
  }
  private async enter(a: SessionAnswer): Promise<void> {
    const s = sessionOf(this.platform.kind, a);
    await this.platform.session.save(s);
    await this.begin(s);
  }
  async logOut(): Promise<void> {
    this.leaving = 'logged_out';
    try {
      await this.api.post('/v1/auth/logout').catch((e) => { if (e instanceof OfflineError) throw e; });
      await this.end('logged_out');
    } finally { this.leaving = null; }
  }
  requestDeleteCode(): Promise<{ challenge_id: string; demo_code?: string }> { return this.api.post('/v1/account/delete-code'); }
  async deleteAccount(challenge: string, code: string): Promise<void> {
    this.leaving = 'account_deleted';
    try {
      await this.api.request('DELETE', '/v1/account', { challenge_id: challenge, code });
      await this.end('account_deleted');
    } finally { this.leaving = null; }
  }
  /** Set while the user leaves. The server may close the connection before it answers the request. */
  private leaving: string | null = null;
  private ending: Promise<void> | null = null;
  private end(reason: string): Promise<void> {
    if (this.store.get().phase !== 'ready') return Promise.resolve();
    const byUser = !!this.leaving;
    reason = this.leaving ?? reason;
    return (this.ending ??= (async () => {
      this.calls.close();
      clearInterval(this.ticker);
      this.connection.stop();
      this.api.session = null;
      await this.queue.catch(() => {});
      await this.platform.session.clear();
      if (reason === 'account_deleted' || this.platform.kind === 'web') { await this.platform.storage.destroy(); await this.platform.files.clear(); }
      this.store.set({ ...emptyState(), phase: 'signed_out', ended: byUser ? null : reason });
    })().finally(() => { this.ending = null; }));
  }
  /** Stops without logging out, for example when the page closes. */
  async close(): Promise<void> {
    clearInterval(this.ticker);
    this.calls.close();
    this.connection.stop();
    await this.queue.catch(() => {});
  }

  /** The app came to the front or went to the back. */
  setVisible(open: boolean): void {
    if (this.visible === open) return;
    this.visible = open;
    if (open) this.connection.wake();
    if (this.connection.online) void this.connection.request('app.state', { open }).catch(() => {});
    if (open) this.readOpenChat();
  }
  get isVisible(): boolean { return this.visible; }

  // ---- The database ----

  /** Runs one change after the other. The state changes only after the database has it. */
  private run<T>(f: (tx: Tx) => Promise<T>): Promise<T> {
    const job = this.queue.catch(() => {}).then(async () => {
      const tx = new Tx(this.platform.storage);
      const result = await f(tx);
      if (tx.writes.size) await this.commit([...tx.writes.values()]);
      return result;
    });
    this.queue = job;
    return job;
  }
  private async commit(writes: Write[]): Promise<void> {
    await this.platform.storage.commit(writes);
    const s = this.store.get(), change: Partial<State> = {};
    const maps = { chats: 'chats', users: 'users', groups: 'groups', contacts: 'contacts', ticks: 'ticks' } as const;
    for (const w of writes) {
      if (w.table in maps) {
        const name = maps[w.table as keyof typeof maps];
        const map: Record<string, any> = (change[name] as any) ??= { ...s[name] };
        if (w.value === undefined) delete map[w.key]; else map[w.key] = w.value;
      } else if (w.table === 'calls') {
        const rest = (change.calls ?? s.calls).filter((c) => c.id !== w.key);
        change.calls = (w.value ? [w.value as CallRow, ...rest] : rest).sort((a, b) => b.at - a.at);
      } else if (w.table === 'messages') this.toWindow(change, s, w);
    }
    if (Object.keys(change).length) this.store.set(change);
  }
  private toWindow(change: Partial<State>, s: State, w: Write): void {
    const m = w.value as Message | undefined;
    const windows = change.windows ?? { ...s.windows };
    const keys = m ? [m.chat] : Object.keys(windows);
    for (const key of keys) {
      const old = windows[key];
      if (!old) continue;
      const i = old.messages.findIndex((x) => x.id === w.key);
      if (!m && i < 0) continue;
      const messages = i < 0 ? [...old.messages] : old.messages.toSpliced ? old.messages.toSpliced(i, 1) : old.messages.filter((_, n) => n !== i);
      if (m && (i >= 0 || !old.more || !messages.length || byPlace(m, messages[0]!) > 0)) {
        let at = messages.length;
        while (at > 0 && byPlace(messages[at - 1]!, m) > 0) at--;
        messages.splice(at, 0, m);
      }
      windows[key] = { ...old, messages };
    }
    change.windows = windows;
  }
  /** For the copy of the chats from another phone. Newer things that are here already stay. */
  async importRows(writes: Write[]): Promise<void> {
    await this.run(async (tx) => {
      for (const w of writes) {
        const old: any = await tx.get(w.table, w.key);
        if (w.table === 'messages') { if (!old) { await this.put(tx, w.value as Message, false); await this.applyWaiting(tx, w.key); } continue; }
        if (w.table === 'chats') {
          const c = w.value as Chat, o = old as Chat | undefined;
          tx.put('chats', w.key, !o ? { ...c, draft: undefined } : { ...o, last: !o.last || (c.last && byPlace(c.last, o.last) > 0) ? c.last : o.last, latest: later(c.latest, o.latest), read: later(c.read, o.read) });
          continue;
        }
        if (w.table === 'ticks') { if (comparePosition(w.value as Position, old) > 0) tx.put('ticks', w.key, w.value as Position); continue; }
        if (!old || w.table === 'contacts') tx.put(w.table, w.key, w.value as never);
      }
    });
    this.needUsers(Object.keys(this.store.get().users));
  }
  async remember(key: string, value: unknown): Promise<void> { await this.run(async (tx) => { if (value === undefined) tx.remove('meta', key); else tx.put('meta', key, value); }); }
  recall<T = any>(key: string): Promise<T | undefined> { return this.platform.storage.get('meta', key); }

  private async prune(): Promise<void> {
    const old = Date.now() - keepKnown;
    const known = await this.platform.storage.entries('known');
    const writes = known.filter(([, at]) => at < old).map(([key]): Write => ({ table: 'known', key, value: undefined }));
    for (const [key, list] of await this.platform.storage.entries('waiting')) if (list.every((m) => m.saved_at_ms < old)) writes.push({ table: 'waiting', key, value: undefined });
    if (writes.length) await this.run(async (tx) => { for (const w of writes) tx.remove(w.table, w.key); });
  }

  // ---- What arrives ----

  private welcomed(): void {
    this.pump();
    const { open } = this.store.get();
    if (open) this.watch(open);
    this.readOpenChat();
    void this.reload();
  }
  /** Loads what may have changed while this device was away. */
  private async reload(): Promise<void> {
    const jobs = [this.loadMe(), this.loadBlocks(), this.loadGroups(), this.loadMutes()];
    if (this.store.get().devices) jobs.push(this.loadDevices());
    for (const r of await Promise.allSettled(jobs)) if (r.status === 'rejected' && !(r.reason instanceof OfflineError)) console.warn('reload', String(r.reason));
    const { chats, userId } = this.store.get();
    this.needUsers(Object.keys(chats).filter((k) => k.startsWith('direct:')).map((k) => chatRef(k).id).filter((u) => u !== userId));
    this.resumeUploads();
  }

  private receive(f: Frame): void {
    const d = f.data ?? {};
    switch (f.type) {
      case 'log.batch': void this.saveBatch(d.entries ?? []); return;
      case 'msg.ack': void this.run((tx) => this.confirmed(tx, f.id!, d.saved_at_ms)).then(() => this.pump()); return;
      case 'msg.reject': void this.rejected(f.id!, d.reason, d.last_id || null); return;
      case 'error': {
        const e = new FrameError(d);
        if (!f.id || !this.outbox.get(f.id)) return;
        if (e.retry) this.outbox.retry(f.id, e.retryAfterMs, Date.now()); else void this.refuse(f.id, e.code);
        return;
      }
      case 'typing.update': return this.typing(chatKey(d.chat), d.user_id, d.kind);
      case 'presence.update': return this.store.set({ presence: { ...this.store.get().presence, [d.user_id]: { online: d.online, last_seen_ms: d.last_seen_ms } } });
      case 'transfer.update': return this.history.onUpdate(d);
      case 'media.requested': void this.sendAgain(d).catch((e) => console.warn('media.requested', String(e))); return;
      case 'media.ready': {
        const a = this.asked.get(d.request_id);
        this.asked.delete(d.request_id);
        if (d.file_id) a?.resolve(d.file_id); else a?.reject(new FileGone());
        return;
      }
      default: if (f.type.startsWith('call.')) this.calls.onFrame(f.type, d);
    }
  }

  private async saveBatch(entries: Entry[]): Promise<void> {
    const arrived: Message[] = [];
    try {
      await this.run(async (tx) => {
        let last = this.savedSeq;
        for (const e of entries) {
          last = Math.max(last, e.seq);
          if (await tx.get('known', `e:${e.entry_id}`) && !e.own) continue;
          await this.saveEntry(tx, e, arrived);
          tx.put('known', `e:${e.entry_id}`, Date.now());
        }
        tx.put('meta', 'saved_seq', last);
        this.savedSeq = last;
      });
    } catch (e) {
      // Never confirm what is not saved. The server sends it again on the next connection.
      console.error('the database could not save', String(e));
      this.savedSeq = (await this.platform.storage.get('meta', 'saved_seq').catch(() => 0)) ?? 0;
      this.connection.stop();
      this.connection.start();
      return;
    }
    this.ackDue = true;
    this.pump();
    this.readOpenChat();
    const { userId, blocked } = this.store.get();
    this.needUsers(arrived.flatMap((m) => [m.sender, m.chat.startsWith('direct:') ? chatRef(m.chat).id : '']).filter(Boolean));
    for (const m of arrived) if (m.sender !== userId && !blocked[m.sender] && m.content) this.onMessage(m);
  }

  private async saveEntry(tx: Tx, e: Entry, arrived: Message[]): Promise<void> {
    if (e.message) {
      const m = e.message;
      if (e.own || !m.content) return void await this.confirmed(tx, m.message_id, m.saved_at_ms);
      if (await tx.get('known', m.message_id)) return;
      if (m.prev_id && !(await tx.get('known', m.prev_id))) return tx.put('held', m.message_id, { id: m.message_id, message: m, until: Date.now() + holdFor });
      return this.show(tx, m, arrived);
    }
    if (e.receipts) for (const r of e.receipts) {
      const key = `${chatKey(r.chat)}|${r.from_user_id}|${r.kind}`;
      if (comparePosition(r.up_to, await tx.get('ticks', key)) > 0) tx.put('ticks', key, r.up_to);
    }
    if (e.read_sync) {
      const key = chatKey(e.read_sync.chat), c = await this.chat(tx, key);
      tx.put('chats', key, { ...c, read: later(c.read, Object.fromEntries(e.read_sync.read.map((r) => [r.sender_id, r.up_to]))) });
    }
    if (e.chat_deleted) await this.clearChat(tx, chatKey(e.chat_deleted.chat), e.chat_deleted.up_to_ms);
    if (e.chat_settings) { const key = chatKey(e.chat_settings.chat); tx.put('chats', key, { ...(await this.chat(tx, key)), mutedUntil: e.chat_settings.muted_until_ms }); }
    if (e.missed_call) {
      const c = e.missed_call, key = chatKey(c.chat);
      await this.put(tx, { id: e.entry_id, chat: key, sender: c.caller_id, at: c.started_at_ms, missed: c }, true);
      tx.put('calls', c.call_id, { id: c.call_id, chat: key, caller: c.caller_id, video: c.video, at: c.started_at_ms, outcome: 'missed', seconds: 0 });
      this.needUsers([c.caller_id]);
    }
    if (e.group_event) {
      const g = e.group_event, key = `group:${g.group_id}`, me = this.store.get().userId, removed = g.change.members_removed?.user_ids.includes(me);
      const old = await tx.get('groups', g.group_id);
      if (removed && old) tx.put('groups', g.group_id, { ...old, left: true, members: old.members.filter((m) => m.user_id !== me) });
      const at = Math.min(idTime(e.entry_id) ?? this.api.now(), this.api.now());
      await this.put(tx, { id: e.entry_id, chat: key, sender: g.actor_id, at, event: g }, true);
      if (!removed) this.loadGroupSoon(g.group_id);
      this.needUsers([g.actor_id, ...(g.change.members_added?.user_ids ?? []), ...(g.change.members_removed?.user_ids ?? [])]);
    }
    if (e.account_changed) {
      const load = { profile: () => this.loadMe(), blocks: () => this.loadBlocks(), devices: () => this.loadDevices() }[e.account_changed.area];
      void load?.().catch(() => {});
    }
  }

  private async chat(tx: Tx, key: ChatKey): Promise<Chat> { return (await tx.get('chats', key)) ?? { key, latest: {}, read: {} }; }

  /** Saves a line of a chat and shows it in the list of chats. */
  private async put(tx: Tx, m: Message, asLast: boolean): Promise<void> {
    tx.put('messages', m.id, m);
    if (!asLast) return;
    const c = await this.chat(tx, m.chat);
    const next = { ...c };
    if (!c.last || c.last.id === m.id || byPlace(m, c.last) > 0) next.last = m;
    if (m.content && m.sender !== this.store.get().userId && !m.status) next.latest = later(c.latest, { [m.sender]: { saved_at_ms: m.at, message_id: m.id } });
    if (next.last !== c.last || next.latest !== c.latest) tx.put('chats', m.chat, next);
  }

  /** Puts a message into its chat, or changes the message that it is about. */
  private async show(tx: Tx, m: LogMessage, arrived: Message[]): Promise<void> {
    tx.put('known', m.message_id, m.saved_at_ms);
    const c = m.content!, target = c.edit?.target_id ?? c.delete?.target_id ?? c.reaction?.target_id;
    if (!target) {
      const shown: Message = { id: m.message_id, chat: chatKey(m.chat), sender: m.sender_id, at: m.saved_at_ms, content: c };
      await this.put(tx, shown, true);
      await this.applyWaiting(tx, m.message_id);
      const now = await tx.get('messages', m.message_id);
      if (now && !now.deleted) arrived.push(now);
    } else {
      const about = await tx.get('messages', target);
      if (about) await this.put(tx, changed(about, m), true);
      else tx.put('waiting', target, [...((await tx.get('waiting', target)) ?? []), m]);
    }
    // Those that waited for this one.
    for (const h of await this.heldBy(tx, m.message_id)) { tx.remove('held', h.id); await this.show(tx, h.message, arrived); }
  }
  private async applyWaiting(tx: Tx, id: string): Promise<void> {
    const list = await tx.get('waiting', id);
    if (!list) return;
    let m = (await tx.get('messages', id))!;
    for (const change of list) m = changed(m, change);
    await this.put(tx, m, true);
    tx.remove('waiting', id);
  }
  private async heldBy(tx: Tx, prev: string) {
    const all = new Map(await this.platform.storage.entries('held'));
    for (const w of tx.writes.values()) if (w.table === 'held') { if (w.value) all.set(w.key, w.value as any); else all.delete(w.key); }
    return [...all.values()].filter((h) => h.message.prev_id === prev);
  }
  private releasing = false;
  private async release(): Promise<void> {
    if (this.releasing) return;
    this.releasing = true;
    const arrived: Message[] = [];
    try {
      const now = Date.now();
      if (!(await this.platform.storage.all('held')).some((h) => h.until <= now)) return;
      await this.run(async (tx) => {
        for (const h of (await this.platform.storage.all('held')).sort((a, b) => a.message.saved_at_ms - b.message.saved_at_ms)) {
          if (h.until > now || !(await tx.get('held', h.id))) continue;
          tx.remove('held', h.id);
          await this.show(tx, h.message, arrived);
        }
      });
      this.needUsers(arrived.map((m) => m.sender));
      this.readOpenChat();
      for (const m of arrived) if (m.sender !== this.store.get().userId && m.content) this.onMessage(m);
    } finally { this.releasing = false; }
  }

  private async clearChat(tx: Tx, key: ChatKey, upTo: number): Promise<void> {
    let before: Position | null = { saved_at_ms: upTo + 1, message_id: '' };
    for (;;) {
      const list: Message[] = await this.platform.storage.messages(key, before, 500);
      for (const m of list) if (!m.status) tx.remove('messages', m.id);
      if (list.length < 500) break;
      before = { saved_at_ms: list[0]!.at, message_id: list[0]!.id };
    }
    const c = await tx.get('chats', key);
    if (c?.last && c.last.at <= upTo && !c.last.status) tx.put('chats', key, { ...c, last: undefined });
  }

  // ---- What goes out ----

  private tickCount = 0;
  private tick(): void {
    if (this.ackDue && this.connection.tell('log.ack', { seq: this.savedSeq })) this.ackDue = false;
    this.pump();
    if (++this.tickCount % 10) return;
    void this.release();
    const { typing } = this.store.get(), now = Date.now();
    if (Object.values(typing).some((c) => Object.values(c).some((t) => t.until < now))) {
      this.store.set({ typing: Object.fromEntries(Object.entries(typing).map(([k, c]) => [k, Object.fromEntries(Object.entries(c).filter(([, t]) => t.until >= now))])) });
    }
  }
  private pump(): void {
    if (!this.connection.online) return;
    for (const m of this.outbox.next(Date.now())) this.connection.tell('msg.send', { chat: chatRef(m.chat), prev_id: m.prev, content: m.content }, m.id);
  }
  private async chains(tx: Tx, chat: ChatKey): Promise<void> { tx.put('meta', 'chains', { ...(await tx.get('meta', 'chains')), [chat]: this.outbox.lastOf(chat) }); }
  private showPending(): void {
    const pending: Record<string, Content[]> = {};
    for (const m of this.outbox.all()) { const t = targetOf(m.content); if (t) (pending[t] ??= []).push(m.content); }
    this.store.set({ pending });
  }
  private async enqueue(tx: Tx, id: string, chat: ChatKey, content: Content): Promise<void> {
    const m = this.outbox.add(id, chat, content, ++this.order);
    tx.put('outbox', id, { id, chat, content, prev: m.prev, order: m.order });
    await this.chains(tx, chat);
  }
  /** A place behind everything that is in the chat now. */
  private async placeNow(tx: Tx, chat: ChatKey): Promise<number> { return Math.max(this.api.now(), ((await tx.get('chats', chat))?.last?.at ?? 0) + 1); }

  async send(chat: ChatKey, content: Content, id = newId(this.platform.crypto.random)): Promise<string> {
    await this.run(async (tx) => {
      if (!targetOf(content)) await this.put(tx, { id, chat, sender: this.store.get().userId, at: await this.placeNow(tx, chat), content, status: 'sending' }, true);
      await this.enqueue(tx, id, chat, content);
    });
    if (targetOf(content)) this.showPending();
    this.pump();
    return id;
  }
  sendText(chat: ChatKey, text: string, o: { reply?: Message; mentions?: string[] } = {}): Promise<string> {
    return this.send(chat, { text: { text }, ...(o.mentions?.length ? { mentions: o.mentions } : {}), ...(o.reply ? { reply_to: this.replyTo(o.reply) } : {}) });
  }
  private replyTo(m: Message) { return { message_id: m.id, sender_id: m.sender, snippet: [...describe(this.store.get(), m)].slice(0, 200).join('') }; }
  edit(m: Message, text: string, mentions: string[] = []): Promise<string> { return this.send(m.chat, { edit: { target_id: m.id, text, ...(mentions.length ? { mentions } : {}) } }); }
  remove(m: Message): Promise<string> { return this.send(m.chat, { delete: { target_id: m.id } }); }
  react(m: Message, emoji: string): Promise<string> { return this.send(m.chat, { reaction: { target_id: m.id, emoji } }); }

  private async confirmed(tx: Tx, id: string, at: number): Promise<void> {
    if (!at) return;
    const m = this.outbox.saved(id);
    tx.put('known', id, at);
    if (!m) return;
    tx.remove('outbox', id);
    const { userId, deviceId } = this.store.get();
    const log: LogMessage = { message_id: id, chat: chatRef(m.chat), sender_id: userId, sender_device_id: deviceId, saved_at_ms: at, content: m.content };
    const target = targetOf(m.content);
    if (target) {
      const about = await tx.get('messages', target);
      if (about) await this.put(tx, changed(about, log), true);
      queueMicrotask(() => this.showPending());
    } else {
      const { status: _, reason: __, ...shown } = (await tx.get('messages', id)) ?? { id, chat: m.chat, sender: userId, content: m.content };
      const c = await tx.get('chats', m.chat);
      if (c?.last?.id === id) tx.put('chats', m.chat, { ...c, last: { ...shown, at } });
      await this.put(tx, { ...shown, at }, true);
      await this.applyWaiting(tx, id);
    }
  }
  private async rejected(id: string, reason: string, lastId: string | null): Promise<void> {
    if (reason === 'prev_missing' && this.outbox.repoint(id, lastId, Date.now())) return this.pump();
    await this.refuse(id, reason);
  }
  private async refuse(id: string, reason: string): Promise<void> {
    const m = await this.run(async (tx) => {
      const m = this.outbox.drop(id);
      if (!m) return;
      tx.remove('outbox', id);
      await this.chains(tx, m.chat);
      const shown = await tx.get('messages', id);
      if (shown) await this.put(tx, { ...shown, status: 'failed', reason }, true);
      return m;
    });
    if (m && targetOf(m.content)) { this.showPending(); this.notify(reason === 'too_late' ? 'It is too late to change this message.' : 'The change could not be saved.'); }
    this.pump();
  }
  /** Sends a failed message again. */
  async retry(m: Message): Promise<void> {
    const row = await this.platform.storage.get('uploads', m.id);
    if (row) {
      await this.run(async (tx) => this.put(tx, { ...m, status: 'uploading', reason: undefined, at: await this.placeNow(tx, m.chat) }, true));
      return void this.runUpload(row);
    }
    await this.run(async (tx) => {
      await this.put(tx, { ...m, status: 'sending', reason: undefined, at: await this.placeNow(tx, m.chat) }, true);
      await this.enqueue(tx, m.id, m.chat, m.content!);
    });
    this.pump();
  }
  /** Forgets a message that the server does not have. */
  async discard(m: Message): Promise<void> {
    if (!m.status) return;
    await this.run(async (tx) => {
      if (this.outbox.drop(m.id)) await this.chains(tx, m.chat);
      tx.remove('outbox', m.id); tx.remove('uploads', m.id); tx.remove('messages', m.id);
      const c = await tx.get('chats', m.chat);
      if (c?.last?.id === m.id) tx.put('chats', m.chat, { ...c, last: (await this.platform.storage.messages(m.chat, null, 2)).filter((x) => x.id !== m.id).at(-1) });
    });
    await this.platform.files.remove(m.id).catch(() => {});
  }

  // ---- Files ----

  async sendFile(chat: ChatKey, f: OutgoingFile, reply?: Message): Promise<string> {
    const id = newId(this.platform.crypto.random);
    await this.platform.files.put(id, f.source, f.mime);
    const media: MediaContent = {
      file_id: id, kind: f.kind, key: newKey(this.platform), sha256: '', size_bytes: f.source.size, mime_type: f.mime, file_name: f.name,
      preview: f.preview ?? '', width: Math.round(f.width ?? 0), height: Math.round(f.height ?? 0), duration_ms: Math.round(f.duration_ms ?? 0), caption: f.caption ?? '',
    };
    const content: Content = { media, ...(reply ? { reply_to: this.replyTo(reply) } : {}) };
    await this.run(async (tx) => {
      await this.put(tx, { id, chat, sender: this.store.get().userId, at: await this.placeNow(tx, chat), content, status: 'uploading' }, true);
      tx.put('uploads', id, { id, chat, content });
    });
    void this.runUpload({ id, chat, content });
    return id;
  }
  private resumeUploads(): void { void this.platform.storage.all('uploads').then(async (rows) => { for (const r of rows) if ((await this.platform.storage.get('messages', r.id))?.status === 'uploading') void this.runUpload(r); }); }
  private progress(id: string, part?: number): void {
    const p = { ...this.store.get().progress };
    if (part === undefined) delete p[id]; else p[id] = part;
    this.store.set({ progress: p });
  }
  private async runUpload(row: UploadRow): Promise<void> {
    if (this.uploading.has(row.id)) return;
    this.uploading.add(row.id);
    const { files } = this.platform, media = row.content.media!;
    try {
      const source = await files.open(row.id);
      if (!source) throw new ApiError(400, null);
      const done = await upload(this.platform, this.api, media.kind, source, media.key, { key: row.id, ...row }, async (s) => {
        row = { ...row, file_id: s.file_id, part_size: s.part_size, part_count: s.part_count };
        await this.run(async (tx) => tx.put('uploads', row.id, row));
      }, (p) => this.progress(row.id, p));
      const content: Content = { ...row.content, media: { ...media, file_id: done.file_id, sha256: done.sha256, size_bytes: done.size } };
      await this.run(async (tx) => {
        const shown = await tx.get('messages', row.id);
        if (!shown) return; // discarded in the meantime
        await files.rename(row.id, done.file_id);
        await this.put(tx, { ...shown, content, status: 'sending' }, true);
        tx.remove('uploads', row.id);
        await this.enqueue(tx, row.id, row.chat, content);
      });
      this.pump();
    } catch (e) {
      const forGood = e instanceof ApiError && e.status < 500 && e.status !== 429 && e.status !== 401;
      if (forGood) await this.run(async (tx) => { const m = await tx.get('messages', row.id); if (m) await this.put(tx, { ...m, status: 'failed', reason: 'upload' }, true); });
      else if (this.store.get().phase === 'ready') setTimeout(() => { if (this.connection.online) this.resumeUploads(); }, 5000);
    } finally {
      this.uploading.delete(row.id);
      this.progress(row.id);
    }
  }

  /** The address of the opened file. It is downloaded if it is not on this device. A website can ask the phone for a file that is too old for the server. */
  async file(m: Message, askPhone = true): Promise<string> {
    const media = m.content!.media!;
    const here = await this.platform.files.url(media.file_id);
    if (here) return here;
    return this.once(media.file_id, async () => {
      const get = (from: string) => download(this.platform, this.api, from, media.file_id, media.key, media.mime_type, (p) => this.progress(m.id, p));
      try {
        try { await get(media.file_id); } catch (e) {
          if (!(e instanceof FileGone) || this.platform.kind !== 'web' || !askPhone) throw e;
          await get(await this.askPhone(media.file_id, m.id));
        }
        return (await this.platform.files.url(media.file_id))!;
      } finally { this.progress(m.id); }
    });
  }
  hasFile(m: Message): Promise<string | null> { return this.platform.files.url(m.content!.media!.file_id); }
  private once(id: string, f: () => Promise<string>): Promise<string> {
    let job = this.downloads.get(id);
    if (!job) { job = f().finally(() => this.downloads.delete(id)); this.downloads.set(id, job); }
    return job;
  }
  private async askPhone(fileId: string, messageId: string): Promise<string> {
    let a: { request_id: string };
    try { a = await this.api.post('/v1/media/requests', { file_id: fileId, message_id: messageId }); } catch (e) {
      if (e instanceof ApiError && e.code === 'phone_offline') throw new Error('This file is only on your phone. Open the app there and try again.');
      throw e;
    }
    return new Promise((resolve, reject) => {
      this.asked.set(a.request_id, { resolve, reject });
      const look = setInterval(async () => { // the frame can be lost
        const s = await this.api.get(`/v1/media/requests/${a.request_id}`).catch(() => null);
        if (s?.state === 'ready') resolve(s.file_id);
        if (s?.state === 'failed') reject(new FileGone());
      }, 5000);
      setTimeout(() => reject(new Error('Your phone did not answer. Try again.')), 120_000);
      const stop = () => { clearInterval(look); this.asked.delete(a.request_id); };
      const o = this.asked.get(a.request_id)!;
      this.asked.set(a.request_id, { resolve: (id) => { stop(); o.resolve(id); }, reject: (e) => { stop(); o.reject(e); } });
    });
  }
  /** The website asks for a file that the server does not have any more. */
  private async sendAgain(d: { request_id: string; message_id: string }): Promise<void> {
    const media = (await this.platform.storage.get('messages', d.message_id))?.content?.media;
    const source = media && await this.platform.files.open(media.file_id);
    const fileId = source ? (await upload(this.platform, this.api, media.kind, source, media.key, { key: randomId(this.platform.crypto.random) }, async () => {}, () => {})).file_id : null;
    await this.api.post(`/v1/media/requests/${d.request_id}/done`, { file_id: fileId });
  }
  async forward(m: Message, chats: ChatKey[]): Promise<void> {
    const { reply_to: _, mentions: __, ...content } = m.content!;
    if (content.media) {
      try { await this.api.get(`/v1/media/${content.media.file_id}/download`); } catch (e) {
        if (!(e instanceof ApiError) || e.status !== 410) throw e;
        await this.file(m);
        const source = (await this.platform.files.open(content.media.file_id))!, key = newKey(this.platform);
        const done = await upload(this.platform, this.api, content.media.kind, source, key, { key: randomId(this.platform.crypto.random) }, async () => {}, () => {});
        await this.platform.files.put(done.file_id, source, content.media.mime_type);
        content.media = { ...content.media, key, file_id: done.file_id, sha256: done.sha256, size_bytes: done.size };
      }
    }
    for (const chat of chats) await this.send(chat, { ...content, forwarded: true });
  }
  /** Profile photos are not encrypted, because everyone may see them. */
  async avatar(fileId: string): Promise<string> {
    const id = `avatar-${fileId}`;
    return (await this.platform.files.url(id)) ?? this.once(id, async () => {
      await download(this.platform, this.api, fileId, id, null, 'image/jpeg', () => {});
      return (await this.platform.files.url(id))!;
    });
  }
  async setAvatar(photo: Uint8Array | null): Promise<void> {
    let id: string | null = null;
    if (photo) {
      id = (await upload(this.platform, this.api, 'avatar', bytesSource(photo), null, { key: randomId(this.platform.crypto.random) }, async () => {}, () => {})).file_id;
      await this.platform.files.put(`avatar-${id}`, bytesSource(photo), 'image/jpeg');
    }
    await this.updateMe({ avatar_file_id: id });
  }

  // ---- Chats ----

  async openChat(key: ChatKey | null): Promise<void> {
    const s = this.store.get();
    if (s.open === key) return;
    this.store.set({ open: key });
    if (!key) { if (this.connection.online) void this.connection.request('presence.unwatch').catch(() => {}); return; }
    if (!s.windows[key]) await this.loadOlder(key);
    this.watch(key);
    this.readOpenChat();
    const c = chatRef(key);
    if (c.kind === 'direct') this.needUsers([c.id], true);
    else {
      this.loadGroupSoon(c.id);
      void this.api.get(`/v1/calls/active?group_id=${c.id}`).then((a) => {
        const groupCalls = { ...this.store.get().groupCalls };
        if (a.call) groupCalls[c.id] = { call_id: a.call.call_id, video: a.call.video }; else delete groupCalls[c.id];
        this.store.set({ groupCalls });
      }).catch(() => {});
    }
  }
  /** Loads the next older messages of a chat. */
  async loadOlder(key: ChatKey, count = page): Promise<void> {
    await this.run(async () => {
      const w = this.store.get().windows[key], first = w?.messages[0];
      if (w && !w.more) return;
      const list = await this.platform.storage.messages(key, first ? { saved_at_ms: first.at, message_id: first.id } : null, count);
      this.store.set({ windows: { ...this.store.get().windows, [key]: { messages: [...list, ...(w?.messages ?? [])], more: list.length === count } } });
    });
  }
  /** Loads until a message is there, for example the target of a reply. */
  async loadUntil(key: ChatKey, id: string): Promise<boolean> {
    if (!(await this.platform.storage.get('messages', id))) return false;
    for (;;) {
      const w = this.store.get().windows[key];
      if (w?.messages.some((m) => m.id === id)) return true;
      if (w && !w.more) return false;
      await this.loadOlder(key, 200);
    }
  }
  private watch(key: ChatKey): void {
    void this.connection.request('presence.watch', { chat: chatRef(key) }).then(({ data }) => {
      const p = data?.current;
      if (p?.user_id) this.store.set({ presence: { ...this.store.get().presence, [p.user_id]: { online: p.online, last_seen_ms: p.last_seen_ms } } });
    }).catch(() => {});
  }
  private reading = false;
  /** Tells the server what was read: everything in the open chat while the app is visible. */
  private readOpenChat(): void {
    const { open, chats } = this.store.get(), c = open ? chats[open] : undefined;
    if (!c || !this.visible || !this.connection.online || this.reading) return;
    const read: ReadUpTo[] = Object.entries(c.latest).filter(([u, p]) => comparePosition(p, c.read[u]) > 0).slice(0, 100).map(([sender_id, up_to]) => ({ sender_id, up_to }));
    if (!read.length) return;
    this.reading = true;
    this.connection.request('chat.read', { chat: chatRef(c.key), read }).then(() => this.run(async (tx) => {
      const now = await this.chat(tx, c.key);
      tx.put('chats', c.key, { ...now, read: later(now.read, Object.fromEntries(read.map((r) => [r.sender_id, r.up_to]))) });
    })).then(() => { this.reading = false; this.readOpenChat(); }, () => { this.reading = false; });
  }
  sendTyping(chat: ChatKey, kind: 'text' | 'voice' | 'stopped'): void {
    const now = Date.now();
    if (kind === 'stopped' ? !this.lastTyping : now - this.lastTyping < 4500) return;
    this.lastTyping = kind === 'stopped' ? 0 : now;
    this.connection.tell('typing', { chat: chatRef(chat), kind });
  }
  private typing(chat: ChatKey, user: string, kind: 'text' | 'voice' | 'stopped'): void {
    const all = this.store.get().typing, now = { ...all[chat] };
    if (kind === 'stopped') delete now[user]; else now[user] = { kind, until: Date.now() + typingFor };
    this.store.set({ typing: { ...all, [chat]: now } });
  }
  setDraft(chat: ChatKey, draft: string): Promise<void> {
    return this.run(async (tx) => { const c = await tx.get('chats', chat); if (c && (c.draft ?? '') !== draft) tx.put('chats', chat, { ...c, draft: draft || undefined }); });
  }
  async deleteChat(chat: ChatKey): Promise<void> {
    const up_to_ms = this.api.now();
    await this.connection.request('chat.delete', { chat: chatRef(chat), up_to_ms });
    await this.run((tx) => this.clearChat(tx, chat, up_to_ms));
  }
  async mute(chat: ChatKey, how: '8h' | '1w' | 'always' | null): Promise<void> {
    const c = chatRef(chat), path = `/v1/mutes/${c.kind}/${c.id}`;
    const until = how ? (await this.api.request('PUT', path, { for: how })).muted_until_ms : (await this.api.request('DELETE', path), 0);
    await this.run(async (tx) => tx.put('chats', chat, { ...(await this.chat(tx, chat)), mutedUntil: until }));
  }
  search(words: string, chat: ChatKey | null = null, limit = 50): Promise<Message[]> { return words.trim() ? this.platform.storage.search(words, chat, limit) : Promise.resolve([]); }
  async saveCall(row: CallRow): Promise<void> {
    await this.run(async (tx) => { const old = await tx.get('calls', row.id); if (!old || old.outcome === 'missed' || row.outcome === 'answered') tx.put('calls', row.id, row); });
  }

  // ---- People and groups ----

  /** Loads the profiles of people that are not known or known for long. */
  needUsers(ids: string[], now = false): void {
    const { users, userId } = this.store.get(), old = Date.now() - (now ? 5000 : freshFor);
    for (const id of ids) if (id && id !== userId && !((users[id]?.fetched_at ?? 0) > old)) this.wanted.add(id);
    if (!this.wanted.size) return;
    const batch = [...this.wanted];
    setTimeout(async () => {
      const ids = batch.filter((id) => this.wanted.delete(id));
      for (let i = 0; i < ids.length; i += 100) {
        const some = ids.slice(i, i + 100);
        try {
          const { profiles } = await this.api.get<{ profiles: Profile[] }>(`/v1/users?ids=${some.join(',')}`);
          await this.run(async (tx) => { for (const p of profiles) tx.put('users', p.user_id, { ...p, avatar_file_id: p.avatar_file_id || null, fetched_at: Date.now() }); });
        } catch (e) { if (!(e instanceof OfflineError)) console.warn('profiles', String(e)); }
      }
    }, 50);
  }
  async loadMe(): Promise<void> { await this.saveMe(await this.api.get<Me>('/v1/me')); }
  private async saveMe(me: Me): Promise<void> {
    me = { ...(this.store.get().me ?? {}), ...me, avatar_file_id: me.avatar_file_id || null };
    this.store.set({ me });
    await this.remember('me', me);
  }
  async updateMe(change: Partial<Pick<Me, 'display_name' | 'about' | 'avatar_file_id'>>): Promise<void> { await this.saveMe(await this.api.request<Me>('PATCH', '/v1/me', change)); }
  async loadDevices(): Promise<void> { this.store.set({ devices: (await this.api.get<{ devices: LinkedDevice[] }>('/v1/devices')).devices }); }
  async removeDevice(id: string): Promise<void> { await this.api.request('DELETE', `/v1/devices/${id}`); await this.loadDevices(); }
  /** The phone links a website and sends it the chats. */
  async approveLink(input: string): Promise<void> {
    const code = input.trim().toUpperCase().replace(/[\s-]/g, '');
    const { device_id } = await this.api.post('/v1/link/approve', code.length === 8 ? { code } : { qr: input.trim() });
    void this.loadDevices().catch(() => {});
    // The website needs a moment to connect. It learns about the copy from a frame.
    setTimeout(() => { this.history.sendTo(device_id).catch((e) => { console.warn('history', String(e)); this.notify('Your chats could not be copied to the new device.'); }); }, 2500);
  }
  private async loadBlocks(): Promise<void> {
    const { blocked } = await this.api.get<{ blocked: string[] | null }>('/v1/blocks');
    await this.saveBlocks(Object.fromEntries((blocked ?? []).map((id) => [id, true as const])));
    this.needUsers(blocked ?? []);
  }
  private async saveBlocks(blocked: Record<string, true>): Promise<void> { this.store.set({ blocked }); await this.remember('blocked', blocked); }
  async block(user: string, on: boolean): Promise<void> {
    await this.api.request(on ? 'PUT' : 'DELETE', `/v1/blocks/${user}`);
    const blocked = { ...this.store.get().blocked };
    if (on) blocked[user] = true; else delete blocked[user];
    await this.saveBlocks(blocked);
  }
  private async loadMutes(): Promise<void> {
    const { mutes } = await this.api.get('/v1/mutes');
    const now = new Map<ChatKey, number>((mutes ?? []).map((m: any) => [chatKey(m.chat), m.muted_until_ms]));
    await this.run(async (tx) => {
      for (const key of new Set([...now.keys(), ...Object.keys(this.store.get().chats)])) {
        const c = await tx.get('chats', key), until = now.get(key) ?? 0;
        if ((c?.mutedUntil ?? 0) !== until) tx.put('chats', key, { ...(await this.chat(tx, key)), mutedUntil: until });
      }
    });
  }
  /** Finds which phone numbers have an account. The names stay on this device. */
  async matchContacts(book: { name: string; phone: string }[]): Promise<void> {
    const names = new Map(book.map((c) => [c.phone, c.name])), phones = [...names.keys()], found: Contact[] = [];
    for (let i = 0; i < phones.length; i += 1000) {
      const { matches } = await this.api.post('/v1/contacts/match', { phones: phones.slice(i, i + 1000) });
      for (const m of matches ?? []) found.push({ user_id: m.user_id, phone: m.phone, name: names.get(m.phone) ?? '' });
    }
    await this.run(async (tx) => {
      for (const [id, c] of Object.entries(this.store.get().contacts)) if (names.has(c.phone) && !found.some((f) => f.user_id === id)) tx.remove('contacts', id);
      for (const c of found) if (c.user_id !== this.store.get().userId) tx.put('contacts', c.user_id, c);
    });
    this.needUsers(found.map((c) => c.user_id));
  }
  /** Finds one person by number. Null if the number has no account. */
  async addContact(name: string, phone: string): Promise<Contact | null> {
    await this.matchContacts([{ name, phone }]);
    return Object.values(this.store.get().contacts).find((c) => c.phone === phone) ?? null;
  }

  async createGroup(name: string, description: string, members: string[]): Promise<ChatKey> {
    const g = await this.api.post<GroupInfo>('/v1/groups', { name, description, member_ids: members }, { headers: { 'Idempotency-Key': randomId(this.platform.crypto.random) } });
    await this.saveGroup(g);
    return `group:${g.group_id}`;
  }
  private async loadGroups(): Promise<void> {
    const { groups } = await this.api.get<{ groups: { group_id: string; version: number }[] | null }>('/v1/groups');
    const here = this.store.get().groups, now = new Set((groups ?? []).map((g) => g.group_id));
    for (const g of groups ?? []) if (here[g.group_id]?.version !== g.version || here[g.group_id]?.left) this.loadGroupSoon(g.group_id);
    await this.run(async (tx) => { for (const g of Object.values(here)) if (!now.has(g.group_id) && !g.left) tx.put('groups', g.group_id, { ...g, left: true }); });
  }
  private loadGroupSoon(id: string): void {
    this.staleGroups.add(id);
    clearTimeout(this.groupTimer);
    this.groupTimer = setTimeout(() => {
      const ids = [...this.staleGroups];
      this.staleGroups.clear();
      for (const g of ids) void this.loadGroup(g).catch((e) => { if (!(e instanceof OfflineError)) console.warn('group', String(e)); });
    }, 60);
  }
  async loadGroup(id: string): Promise<void> {
    try { await this.saveGroup(await this.api.get<GroupInfo>(`/v1/groups/${id}`)); } catch (e) {
      if (!(e instanceof ApiError) || (e.status !== 403 && e.status !== 404)) throw e;
      await this.run(async (tx) => { const g = await tx.get('groups', id); if (g) tx.put('groups', id, { ...g, left: true }); });
    }
  }
  private async saveGroup(info: GroupInfo): Promise<void> {
    const { members } = await this.api.get<{ members: Member[] }>(`/v1/groups/${info.group_id}/members`);
    await this.run(async (tx) => {
      const old = await tx.get('groups', info.group_id);
      if (!old || old.left || old.version <= info.version) tx.put('groups', info.group_id, { ...info, members, left: false });
    });
    this.needUsers(members.map((m) => m.user_id));
  }
  async updateGroup(id: string, change: { name?: string; description?: string }): Promise<void> { await this.saveGroup(await this.api.request('PATCH', `/v1/groups/${id}`, change)); }
  async updatePolicies(id: string, change: Partial<Policies>): Promise<void> { await this.saveGroup(await this.api.request('PATCH', `/v1/groups/${id}/policies`, change)); }
  async addMembers(id: string, users: string[]): Promise<void> { await this.saveGroup(await this.api.post(`/v1/groups/${id}/members`, { user_ids: users })); }
  async removeMember(id: string, user: string): Promise<void> { await this.api.request('DELETE', `/v1/groups/${id}/members/${user}`); await this.loadGroup(id); }
  leaveGroup(id: string): Promise<void> { return this.removeMember(id, this.store.get().userId); }
  async setRole(id: string, user: string, role: Role): Promise<void> { await this.api.request('PUT', `/v1/groups/${id}/members/${user}/role`, { role }); await this.loadGroup(id); }
}

const targetOf = (c: Content): string | undefined => c.edit?.target_id ?? c.delete?.target_id ?? c.reaction?.target_id;

function later(a: Record<string, Position>, b: Record<string, Position>): Record<string, Position> {
  let out = a;
  for (const [k, p] of Object.entries(b)) if (comparePosition(p, out[k]) > 0) { if (out === a) out = { ...a }; out[k] = p; }
  return out;
}

/** A message after an edit, a delete or a reaction. Delete always wins, then the later one. */
export function changed(m: Message, by: LogMessage): Message {
  const c = by.content!, at: Position = { saved_at_ms: by.saved_at_ms, message_id: by.message_id };
  if (m.deleted) return m;
  if (c.delete) {
    const { content: _, reactions: __, edited: ___, ...rest } = m;
    return { ...rest, deleted: c.delete.by_admin || by.sender_id !== m.sender ? 'admin' : 'sender' };
  }
  if (c.edit) return comparePosition(at, m.edited) > 0 ? { ...m, edited: at, content: { ...m.content, text: { text: c.edit.text }, mentions: c.edit.mentions } } : m;
  if (c.reaction) return comparePosition(at, m.reactions?.[by.sender_id]?.at) > 0 ? { ...m, reactions: { ...m.reactions, [by.sender_id]: { emoji: c.reaction.emoji, at } } } : m;
  return m;
}
export { plainSize };
