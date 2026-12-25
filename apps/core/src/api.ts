import type { Platform, Session } from './platform.ts';
import { sessionOf } from './platform.ts';
import type { SessionAnswer } from './protocol.ts';

export class ApiError extends Error {
  status: number; code: string; retryAfterMs: number; details: Record<string, any>;
  constructor(status: number, body: any) {
    const e = body?.error ?? {};
    super(e.message || `The server answered ${status}.`);
    this.status = status;
    this.code = e.code || (status === 401 ? 'unauthenticated' : status === 429 ? 'rate_limited' : 'unavailable');
    this.retryAfterMs = e.retry_after_ms ?? 0;
    this.details = e;
  }
}
/** The server could not be reached. */
export class OfflineError extends Error { constructor() { super('No connection. Check your internet and try again.'); } }

const refreshBefore = 60_000;
const timeout = 15_000;

export interface RequestOptions { headers?: Record<string, string>; timeoutMs?: number; signal?: AbortSignal; auth?: boolean }

/** HTTP requests as this device. It gets a new access token when the old one is about to end. */
export class Api {
  session: Session | null = null;
  /** Server time minus the time of this device. */
  clockOffset = 0;
  onSession: (s: Session) => void = () => {};
  onEnded: (reason: string) => void = () => {};
  private refreshing: Promise<void> | null = null;
  private platform: Platform;
  constructor(platform: Platform) { this.platform = platform; }

  now(): number { return Date.now() + this.clockOffset; }
  expiresIn(): number { return this.session ? this.session.access_expires_at_ms - this.now() : 0; }

  async request<T = any>(method: string, path: string, body?: unknown, o: RequestOptions = {}): Promise<T> {
    if (o.auth === false) return this.once(method, path, body, o);
    if (!this.session) throw new ApiError(401, null);
    if (this.expiresIn() < refreshBefore) await this.refresh();
    try {
      return await this.once(method, path, body, o);
    } catch (e) {
      if (!(e instanceof ApiError) || e.status !== 401) throw e;
      await this.refresh();
      return this.once(method, path, body, o);
    }
  }
  get<T = any>(path: string, o?: RequestOptions) { return this.request<T>('GET', path, undefined, o); }
  post<T = any>(path: string, body?: unknown, o?: RequestOptions) { return this.request<T>('POST', path, body ?? {}, o); }

  authHeaders(): Record<string, string> {
    return this.session?.kind === 'phone' ? { Authorization: `Bearer ${this.session.access_token}` } : {};
  }

  private async once(method: string, path: string, body: unknown, o: RequestOptions): Promise<any> {
    const stop = new AbortController();
    const timer = setTimeout(() => stop.abort(), o.timeoutMs ?? timeout);
    const cancel = () => stop.abort();
    o.signal?.addEventListener('abort', cancel);
    try {
      const headers: Record<string, string> = { ...(o.auth === false ? {} : this.authHeaders()), ...o.headers };
      if (body !== undefined) headers['Content-Type'] = 'application/json';
      const run = this.platform.fetch ?? fetch;
      const r = await run(this.platform.gateway + path, {
        method, headers, signal: stop.signal, body: body === undefined ? undefined : JSON.stringify(body),
        credentials: this.platform.kind === 'web' ? 'same-origin' : 'omit',
      }).catch((e) => { throw o.signal?.aborted ? e : new OfflineError(); });
      const text = await r.text();
      let json: any = null;
      try { json = text ? JSON.parse(text) : null; } catch { /* the gateway can answer with plain text */ }
      if (!r.ok) throw new ApiError(r.status, json);
      return json;
    } finally {
      clearTimeout(timer);
      o.signal?.removeEventListener('abort', cancel);
    }
  }

  /** Gets new tokens. Calls at the same time share one request. */
  refresh(): Promise<void> {
    return (this.refreshing ??= this.doRefresh().finally(() => { this.refreshing = null; }));
  }
  private async doRefresh(): Promise<void> {
    const old = this.session;
    if (!old) throw new ApiError(401, null);
    try {
      const a = await this.once('POST', '/v1/auth/refresh', old.kind === 'phone' ? { refresh_token: old.refresh_token } : {}, { auth: false }) as SessionAnswer;
      if (this.session !== old) return; // logged out in the meantime
      this.session = sessionOf(old.kind, a);
      this.onSession(this.session);
    } catch (e) {
      if (e instanceof ApiError && e.code === 'session_ended') this.onEnded(e.details.reason ?? 'expired');
      throw e;
    }
  }
}
