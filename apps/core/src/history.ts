import type { Client } from './client.ts';
import { ApiError } from './api.ts';
import { putAgain } from './files.ts';
import type { Position, TransferInfo } from './protocol.ts';
import { tables, type Message, type Table, type Write } from './storage.ts';

// Copies the chats of a phone to a new website or a new phone. A part is one of:
//   JSON    { "v": 1, "rows": { "<table>": [[key, value], ...] } }
//   a file  4 bytes 0x00FFxxxx: the length of a JSON header, the header, and bytes

const perPart = 400;
const filePiece = 8 << 20;
const copied: Table[] = ['chats', 'ticks', 'users', 'groups', 'contacts', 'calls'];
const marker = 0x00ff0000;
const pause = (ms: number) => new Promise((r) => setTimeout(r, ms));

export class History {
  private client: Client;
  private running = new Set<string>();
  private wakeUp: (() => void) | null = null;
  constructor(client: Client) { this.client = client; }

  private show(id: string, role: 'sending' | 'receiving', done: number, total: number | null, state: 'waiting' | 'running' | 'finished' | 'cancelled'): void {
    this.client.store.set({ transfer: { ...(this.client.store.get().transfer?.id === id ? this.client.store.get().transfer : {}), id, role, done, total, state } });
  }
  /** A frame says that something changed. */
  onUpdate(d: { transfer_id: string; state: string }): void {
    this.wakeUp?.();
    if (this.running.has(d.transfer_id) || d.state === 'finished' || d.state === 'cancelled' || d.state === 'part_saved') return;
    if (this.client.platform.kind === 'web' || this.client.store.get().transfer?.id === d.transfer_id) void this.receive(d.transfer_id);
  }
  private wait(ms: number): Promise<void> {
    return new Promise((r) => { const t = setTimeout(r, ms); this.wakeUp = () => { clearTimeout(t); r(); }; });
  }

  // ---- The phone that has the chats ----

  /** After a website was linked. */
  async sendTo(deviceId: string): Promise<void> {
    const a = await this.client.api.post<TransferInfo>('/v1/transfers', { to_device_id: deviceId });
    await this.send(a.transfer_id, false);
  }
  /** After scanning the QR code of the new phone. */
  async claim(qr: string): Promise<void> {
    const a = await this.client.api.post<TransferInfo>('/v1/transfers/claim', { qr });
    await this.send(a.transfer_id, true);
  }
  private async send(id: string, withFiles: boolean): Promise<void> {
    const { api, platform: { storage, files } } = this.client;
    if (this.running.has(id)) return;
    this.running.add(id);
    const path = `/v1/transfers/${id}`;
    let n = 0;
    const part = async (body: Uint8Array) => {
      n++;
      for (;;) {
        try {
          const a = await api.post(`${path}/parts`, { part: n, size_bytes: body.length });
          await putAgain(a.url, body);
          await api.post(`${path}/parts/${n}/complete`);
          break;
        } catch (e) {
          if (!(e instanceof ApiError) || e.code !== 'slow_down') throw e;
          await this.wait(3000);
        }
      }
      this.show(id, 'sending', n, null, 'running');
    };
    const json = (rows: Partial<Record<Table, [string, unknown][]>>) => part(new TextEncoder().encode(JSON.stringify({ v: 1, rows })));
    try {
      this.show(id, 'sending', 0, null, 'running');
      const first: Partial<Record<Table, [string, unknown][]>> = {};
      for (const t of copied) first[t] = await storage.entries(t);
      await json(first);
      const media: { id: string; mime: string }[] = [];
      let before: Position | null = null;
      for (;;) {
        const list: Message[] = await storage.messages(null, before, perPart);
        if (!list.length) break;
        const sent = list.filter((m) => !m.status);
        await json({ messages: sent.map((m) => [m.id, m]), known: sent.map((m) => [m.id, m.at]) });
        for (const m of sent) if (m.content?.media) media.push({ id: m.content.media.file_id, mime: m.content.media.mime_type });
        before = { saved_at_ms: list[0]!.at, message_id: list[0]!.id };
      }
      if (withFiles) for (const f of media) {
        const s = await files.open(f.id);
        if (!s) continue;
        for (let from = 0; from === 0 || from < s.size; from += filePiece) {
          const bytes = await s.read(from, Math.min(filePiece, s.size - from));
          const header = new TextEncoder().encode(JSON.stringify({ ...f, from, size: s.size }));
          const body = new Uint8Array(4 + header.length + bytes.length);
          new DataView(body.buffer).setUint32(0, marker | header.length);
          body.set(header, 4);
          body.set(bytes, 4 + header.length);
          await part(body);
        }
      }
      await api.post(`${path}/uploaded`, { parts: n });
      this.show(id, 'sending', n, n, 'finished');
    } catch (e) {
      this.show(id, 'sending', n, null, 'cancelled');
      throw e;
    } finally { this.running.delete(id); }
  }

  // ---- The new device ----

  /** A new phone shows this QR code to the old one. */
  async offer(): Promise<void> {
    const a = await this.client.api.post<TransferInfo>('/v1/transfers', {});
    this.client.store.set({ transfer: { id: a.transfer_id, role: 'receiving', done: 0, total: null, state: 'waiting', qr: a.qr, expires: a.expires_at_ms } });
    await this.client.remember('transfer', a.transfer_id);
  }
  async skip(): Promise<void> {
    const t = this.client.store.get().transfer;
    if (t) await this.client.api.post(`/v1/transfers/${t.id}/finish`, { skipped: true }).catch(() => {});
    await this.client.remember('transfer', undefined);
    this.client.store.set({ transfer: null });
  }
  /** Goes on after a restart. */
  async resume(): Promise<void> {
    const id = await this.client.platform.storage.get('meta', 'transfer');
    if (id) void this.receive(id);
  }
  private async receive(id: string): Promise<void> {
    if (this.running.has(id)) return;
    this.running.add(id);
    const { api } = this.client, path = `/v1/transfers/${id}`;
    let done = 0, failures = 0;
    let open: { id: string; sink: Awaited<ReturnType<Client['platform']['files']['create']>> } | null = null;
    try {
      await this.client.remember('transfer', id);
      while (this.client.store.get().phase === 'ready') {
        try {
          const t = await api.get<TransferInfo>(path);
          failures = 0;
          if (t.state === 'cancelled' || t.state === 'finished') { this.show(id, 'receiving', done, t.total, t.state); break; }
          const ready = t.parts.filter((p) => p.state === 'ready' || p.state === 'uploaded').sort((a, b) => a.part - b.part);
          const saved = t.parts.filter((p) => p.state === 'saved').length;
          done = saved;
          if (t.state !== 'waiting') this.show(id, 'receiving', done, t.total, 'running');
          for (const p of ready) {
            const { url } = await api.get(`${path}/parts/${p.part}/download`);
            const r = await fetch(url);
            if (!r.ok) throw new Error('part');
            open = await this.save(new Uint8Array(await r.arrayBuffer()), open);
            await api.post(`${path}/parts/${p.part}/saved`);
            this.show(id, 'receiving', ++done, t.total, 'running');
          }
          if (t.total !== null && t.total !== undefined && t.state === 'uploaded' && done >= t.total) {
            await api.post(`${path}/finish`, { skipped: false });
            this.show(id, 'receiving', done, t.total, 'finished');
            break;
          }
          if (!ready.length) await this.wait(5000);
        } catch (e) {
          if (e instanceof ApiError && e.status === 404) { this.show(id, 'receiving', done, null, 'cancelled'); break; }
          if (++failures > 20) throw e;
          await pause(Math.min(1000 * failures, 10_000));
        }
      }
      await this.client.remember('transfer', undefined);
    } finally { this.running.delete(id); }
  }
  private async save(body: Uint8Array, open: any): Promise<any> {
    if (body[0] !== 0) {
      const { rows } = JSON.parse(new TextDecoder().decode(body)) as { rows: Partial<Record<Table, [string, any][]>> };
      const writes: Write[] = [];
      for (const t of tables) for (const [key, value] of rows[t] ?? []) writes.push({ table: t, key, value });
      await this.client.importRows(writes);
      return open;
    }
    const length = new DataView(body.buffer).getUint32(0) & 0xffff;
    const h = JSON.parse(new TextDecoder().decode(body.subarray(4, 4 + length))) as { id: string; mime: string; from: number; size: number };
    if (h.from === 0) { await open?.sink.abort(); open = { id: h.id, sink: await this.client.platform.files.create(h.id, h.mime) }; }
    if (open?.id !== h.id) return open;
    const bytes = body.subarray(4 + length);
    await open.sink.write(bytes);
    if (h.from + bytes.length < h.size) return open;
    await open.sink.close();
    return null;
  }
}
