import type { ChatKey } from './ids.ts';
import type { Content } from './protocol.ts';

// Which message to send when. It follows "Rules for the app when sending" of
// the WebSocket contract. It keeps no clock and no database of its own.

const maxInFlight = 16;
const answerWait = 10_000;
const maxRepoints = 10;

export interface Outgoing {
  id: string; chat: ChatKey; content: Content; prev: string | null;
  order: number;
  sentAt?: number; // while an answer is expected
  notBefore: number;
  tries: number; repoints: number;
}

/** 1 s, 2 s, 4 s ... up to a minute, half of it random. */
export const retryWait = (tries: number, random = Math.random()): number => {
  const wait = Math.min(1000 * 2 ** Math.min(Math.max(tries - 1, 0), 10), 60_000);
  return wait / 2 + (random * wait) / 2;
};

export class Outbox {
  private waiting = new Map<ChatKey, Outgoing[]>();
  private last = new Map<ChatKey, string | null>();
  private byId = new Map<string, Outgoing>();

  /** Puts back what the database has kept. */
  restore(rows: { id: string; chat: ChatKey; content: Content; prev: string | null; order: number }[], last: Record<ChatKey, string | null>): void {
    for (const [chat, id] of Object.entries(last)) this.last.set(chat, id);
    for (const r of [...rows].sort((a, b) => a.order - b.order)) this.push({ ...r, notBefore: 0, tries: 0, repoints: 0 });
  }
  private push(m: Outgoing): void {
    const list = this.waiting.get(m.chat);
    if (list) list.push(m); else this.waiting.set(m.chat, [m]);
    this.byId.set(m.id, m);
    this.last.set(m.chat, m.id);
  }
  add(id: string, chat: ChatKey, content: Content, order: number): Outgoing {
    const m: Outgoing = { id, chat, content, prev: this.lastOf(chat), order, notBefore: 0, tries: 0, repoints: 0 };
    this.push(m);
    return m;
  }
  lastOf(chat: ChatKey): string | null { return this.last.get(chat) ?? null; }
  get(id: string): Outgoing | undefined { return this.byId.get(id); }
  all(): Outgoing[] { return [...this.byId.values()]; }

  /** The messages to send now, in order. They count as sent. */
  next(now: number): Outgoing[] {
    const send: Outgoing[] = [];
    let inFlight = 0;
    for (const m of this.byId.values()) if (m.sentAt !== undefined) inFlight++;
    for (const list of this.waiting.values()) {
      for (const m of list) {
        if (m.sentAt !== undefined) {
          if (now - m.sentAt < answerWait) continue;
          m.sentAt = undefined;
          inFlight--;
          m.notBefore = now + retryWait(m.tries);
          break;
        }
        if (now < m.notBefore || inFlight >= maxInFlight) break; // later ones would only be refused
        m.sentAt = now;
        m.tries++;
        inFlight++;
        send.push(m);
      }
    }
    return send;
  }
  /** No answer will come on the old connection. */
  disconnected(): void { for (const m of this.byId.values()) { m.sentAt = undefined; m.notBefore = 0; } }

  saved(id: string): Outgoing | undefined {
    const m = this.byId.get(id);
    if (m) this.forget(m);
    return m;
  }
  /** The server will never take it. The next one now follows the one before it. */
  drop(id: string): Outgoing | undefined {
    const m = this.byId.get(id);
    if (!m) return;
    const list = this.waiting.get(m.chat)!;
    const next = list[list.indexOf(m) + 1];
    if (next) next.prev = m.prev;
    else if (this.last.get(m.chat) === id) this.last.set(m.chat, m.prev);
    this.forget(m);
    return m;
  }
  private forget(m: Outgoing): void {
    this.byId.delete(m.id);
    const list = this.waiting.get(m.chat)!;
    list.splice(list.indexOf(m), 1);
    if (!list.length) this.waiting.delete(m.chat);
  }
  /** Handles prev_missing. False means that it was tried too often and is dropped. */
  repoint(id: string, lastId: string | null, now: number): boolean {
    const m = this.byId.get(id);
    if (!m) return true;
    m.sentAt = undefined;
    if (this.waiting.get(m.chat)![0] !== m) return true; // it goes again after those before it
    if (++m.repoints > maxRepoints) return false;
    if (lastId === m.prev) m.notBefore = now + retryWait(m.tries); // that one was saved a moment ago
    m.prev = lastId;
    return true;
  }
  retry(id: string, afterMs: number, now: number): void {
    const m = this.byId.get(id);
    if (!m) return;
    m.sentAt = undefined;
    m.notBefore = now + Math.max(afterMs, retryWait(m.tries));
  }
}
