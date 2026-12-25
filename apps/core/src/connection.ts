import { ApiError, type Api } from './api.ts';
import { randomId } from './ids.ts';
import type { Platform, Socket } from './platform.ts';
import type { Frame } from './protocol.ts';

export class FrameError extends Error {
  code: string; retry: boolean; retryAfterMs: number;
  constructor(d: any) { super(d?.message || 'The server refused this.'); this.code = d?.code ?? 'unavailable'; this.retry = !!d?.retry; this.retryAfterMs = d?.retry_after_ms ?? 0; }
}
export class NotConnected extends Error { constructor() { super('Not connected. Try again in a moment.'); } }

export type Status = 'offline' | 'connecting' | 'online' | 'replaced';
export interface ConnectionEvents {
  hello(): { saved_seq: number; app_open: boolean };
  status(s: Status): void;
  welcome(): void;
  frame(f: Frame): void;
  lost(): void;
  ended(reason: string): void;
}

const pingEvery = 20_000, silence = 45_000, helloWait = 10_000, answerWait = 12_000, maxWait = 60_000;

/** Keeps one WebSocket open and opens it again, by the table of close codes of the contract. */
export class Connection {
  private socket: Socket | null = null;
  private ready = false;
  private running = false;
  private failures = 0;
  private heard = 0;
  private timer: ReturnType<typeof setTimeout> | undefined;
  private beat: ReturnType<typeof setInterval> | undefined;
  private answers = new Map<string, { resolve(f: Frame): void; reject(e: Error): void; timer: ReturnType<typeof setTimeout> }>();
  private lastPing = 0;
  private refreshingToken = false;
  private generation = 0;
  private platform: Platform; private api: Api; private on: ConnectionEvents;
  constructor(platform: Platform, api: Api, on: ConnectionEvents) { this.platform = platform; this.api = api; this.on = on; }

  get online(): boolean { return this.ready; }

  start(): void {
    if (this.running) return;
    this.running = true;
    this.failures = 0;
    void this.open();
  }
  stop(): void {
    this.running = false;
    clearTimeout(this.timer);
    this.drop();
    this.on.status('offline');
  }
  /** Tries at once, for example when the network or the app comes back. */
  wake(): void {
    if (!this.running) return;
    if (this.socket) {
      if (this.ready && Date.now() - this.heard > 5000) this.ping(5000);
      return;
    }
    clearTimeout(this.timer);
    this.failures = 0;
    void this.open();
  }
  private ping(within: number): void {
    const at = Date.now(), g = this.generation;
    this.lastPing = at;
    this.raw({ type: 'ping', id: randomId(this.platform.crypto.random) });
    setTimeout(() => { if (g === this.generation && this.ready && this.heard < at) this.lost(4408, ''); }, within);
  }

  private async open(): Promise<void> {
    const g = ++this.generation;
    this.on.status('connecting');
    try {
      if (this.api.expiresIn() < 60_000) await this.api.refresh();
    } catch (e) {
      if (g !== this.generation || !this.running) return;
      if (e instanceof ApiError && e.code === 'session_ended') return; // the owner has stopped us
      return this.again();
    }
    if (g !== this.generation || !this.running) return;
    const base = this.platform.gateway || location.origin;
    this.heard = Date.now();
    try {
      this.socket = this.platform.connect(base.replace(/^http/, 'ws') + '/v1/ws', this.api.authHeaders(), {
        open: () => { if (g === this.generation) this.raw({ type: 'hello', id: 'hello', data: { ...this.on.hello(), app_version: this.platform.version } }); },
        message: (text) => { if (g === this.generation) this.receive(text); },
        close: (code, reason) => { if (g === this.generation) this.lost(code, reason); },
      });
    } catch { return this.again(); }
    this.beat = setInterval(() => this.tick(), 1000);
  }
  private tick(): void {
    const quiet = Date.now() - this.heard;
    if (quiet > (this.ready ? silence : helloWait)) return this.lost(4408, '');
    if (!this.ready) return;
    if (Date.now() - this.lastPing > pingEvery) this.ping(silence);
    if (this.api.expiresIn() < 60_000 && !this.refreshingToken) {
      this.refreshingToken = true;
      this.renew().catch(() => {}).finally(() => { setTimeout(() => { this.refreshingToken = false; }, 5000); });
    }
  }
  private async renew(): Promise<void> {
    await this.api.refresh();
    await this.request('auth.refresh', { access_token: this.api.session?.access_token });
  }

  private receive(text: string): void {
    this.heard = Date.now();
    let f: Frame;
    try { f = JSON.parse(text); } catch { return; }
    const answer = f.id ? this.answers.get(f.id) : undefined;
    if (answer) {
      this.answers.delete(f.id!);
      clearTimeout(answer.timer);
      if (f.type === 'error') answer.reject(new FrameError(f.data)); else answer.resolve(f);
      return;
    }
    if (f.type === 'welcome') {
      this.ready = true;
      this.failures = 0;
      this.lastPing = Date.now();
      if (f.data?.server_time_ms) this.api.clockOffset = f.data.server_time_ms - Date.now();
      this.on.status('online');
      this.on.welcome();
    } else if (f.type !== 'pong') this.on.frame(f);
  }

  /** Closes the socket and tells everyone who waits for an answer. */
  private drop(): void {
    this.generation++;
    clearInterval(this.beat);
    const s = this.socket, was = this.ready;
    this.socket = null;
    this.ready = false;
    try { s?.close(); } catch { /* it is closed already */ }
    for (const a of this.answers.values()) { clearTimeout(a.timer); a.reject(new NotConnected()); }
    this.answers.clear();
    if (was) this.on.lost();
  }
  private lost(code: number, reason: string): void {
    const welcomed = this.ready;
    this.drop();
    if (!this.running) return;
    if (code === 4403) { this.running = false; this.on.ended(reason || 'logged_out'); return; }
    if (code === 4409) { this.running = false; this.on.status('replaced'); return; }
    if (code === 1008 || code === 1009) this.failures = 6;
    // A browser does not say why a connection was refused, so the token may be the reason.
    if (code === 4401 || (!welcomed && this.failures > 0)) {
      const first = this.failures === 0;
      this.api.refresh().then(() => { if (this.running && !this.socket) { if (first) { this.failures++; void this.open(); } else this.again(); } }, (e) => {
        if (!(e instanceof ApiError && e.code === 'session_ended')) this.again();
      });
      return;
    }
    this.again();
  }
  private again(): void {
    if (!this.running) return;
    this.on.status('connecting');
    clearTimeout(this.timer);
    this.timer = setTimeout(() => void this.open(), Math.min((1000 + Math.random() * 4000) * 2 ** Math.min(this.failures++, 6), maxWait));
  }

  private raw(f: Frame): void { try { this.socket?.send(JSON.stringify(f)); } catch { /* the close event follows */ } }
  /** Sends a frame that has no answer, or whose answer comes as an event. */
  tell(type: string, data?: unknown, id?: string): boolean {
    if (!this.ready) return false;
    this.raw({ type, id, data });
    return true;
  }
  /** Sends a frame and waits for its answer. It does not repeat anything. */
  request<T = any>(type: string, data?: unknown): Promise<{ type: string; data: T }> {
    if (!this.ready) return Promise.reject(new NotConnected());
    const id = randomId(this.platform.crypto.random);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => { this.answers.delete(id); reject(new NotConnected()); }, answerWait);
      this.answers.set(id, { resolve: resolve as any, reject, timer });
      this.raw({ type, id, data });
    });
  }
}
