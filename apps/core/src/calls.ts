import type { Client } from './client.ts';
import { FrameError } from './connection.ts';
import { chatKey, chatRef, newId, type ChatKey } from './ids.ts';
import type { CallAccess, CallStop, ChatRef } from './protocol.ts';

/** What the browser or the phone gives for calls. */
export interface CallMedia {
  peer(config: RTCConfiguration): RTCPeerConnection;
  capture(what: { audio: boolean; video: boolean }): Promise<MediaStream>;
  stream(tracks: MediaStreamTrack[]): MediaStream;
  room(): Promise<Room>;
}
export interface Person { user_id: string; talking: boolean; mic: boolean; cam: boolean; stream?: MediaStream }
/** A group call in LiveKit. */
export interface Room {
  connect(url: string, token: string): Promise<void>;
  setMic(on: boolean): Promise<void>;
  setCam(on: boolean): Promise<MediaStream | undefined>;
  onPeople(f: (p: Person[]) => void): void;
  onLost(f: () => void): void;
  leave(): Promise<void>;
}

export interface ActiveCall {
  id: string; chat: ChatKey; caller: string; incoming: boolean; video: boolean;
  phase: 'ringing' | 'connecting' | 'active' | 'reconnecting' | 'ended';
  /** The other phone rings. */
  heard: boolean;
  startedAt?: number;
  mic: boolean; cam: boolean;
  local?: MediaStream;
  people: Person[];
  text?: string;
}

const outcomeText: Record<CallStop, string> = {
  answered_elsewhere: 'Answered on another device', declined: 'Call declined', busy: 'Busy', no_answer: 'No answer', cancelled: 'Call cancelled', ended: 'Call ended',
};
const resultText: Record<string, string> = { not_allowed: 'You can’t call this contact', full: 'The call is full', ended: 'The call has ended', answered_elsewhere: 'Answered on another device' };

type Signal = { type: 'offer' | 'answer'; sdp: string } | { type: 'candidate'; candidate: RTCIceCandidateInit } | { type: 'media'; mic: boolean; cam: boolean };

/** One call at a time. Direct calls go straight between two devices, group calls through LiveKit. */
export class Calls {
  media: CallMedia | null = null;
  private client: Client;
  private pc: RTCPeerConnection | null = null;
  private room: Room | null = null;
  private signals: Signal[] = [];
  private candidates: RTCIceCandidateInit[] = [];
  private remoteTracks: MediaStreamTrack[] = [];
  private timers: ReturnType<typeof setTimeout>[] = [];
  private offerer = false;
  private chain: Promise<unknown> = Promise.resolve();
  constructor(client: Client) { this.client = client; }

  private get call(): ActiveCall | null { return this.client.store.get().call; }
  private set(change: Partial<ActiveCall>): void { const c = this.call; if (c) this.client.store.set({ call: { ...c, ...change } }); }
  private busy(): boolean { return !!this.call && this.call.phase !== 'ended'; }
  private later(ms: number, f: () => void): void { this.timers.push(setTimeout(f, ms)); }
  private is(id: string): boolean { return this.call?.id === id && this.call.phase !== 'ended'; }

  async start(chat: ChatKey, video: boolean): Promise<void> {
    if (this.busy()) return;
    const id = newId(this.client.platform.crypto.random);
    this.begin({ id, chat, caller: this.client.store.get().userId, incoming: false, video });
    try {
      await this.capture(video);
      if (!this.is(id)) return;
      const { data } = await this.client.connection.request('call.start', { call_id: id, chat: chatRef(chat), video });
      if (!this.is(id)) { if (data.result === 'ok') this.client.connection.tell('call.hangup', { call_id: id }, id); return; }
      if (data.result === 'already_running') { this.set({ id: data.call_id }); return await this.joinRunning(data.call_id); }
      if (data.result !== 'ok') return this.finish(resultText[data.result] ?? 'The call could not be started');
      this.access = data.access;
      if (chatRef(chat).kind === 'group') this.running(chatRef(chat).id, { call_id: id, video });
      if (data.access?.livekit) await this.enterRoom(data.access);
    } catch (e) { this.failed(e); }
  }
  /** Joins a group call that is already running. */
  async join(group: string): Promise<void> {
    const g = this.client.store.get().groupCalls[group];
    if (!g || this.busy()) return;
    this.begin({ id: g.call_id, chat: `group:${group}`, caller: '', incoming: false, video: g.video });
    try { await this.capture(g.video); if (this.is(g.call_id)) await this.joinRunning(g.call_id); } catch (e) { this.failed(e); }
  }
  private async joinRunning(id: string): Promise<void> {
    this.set({ phase: 'connecting' });
    const { data } = await this.client.connection.request('call.join', { call_id: id });
    if (!this.is(id)) return;
    if (data.result !== 'ok') return this.finish(resultText[data.result] ?? 'The call could not be joined');
    await this.enterRoom(data.access);
  }
  async accept(): Promise<void> {
    const c = this.call;
    if (!c?.incoming || c.phase !== 'ringing') return;
    this.set({ phase: 'connecting' });
    try {
      await this.capture(c.video);
      const { data } = await this.client.connection.request('call.accept', { call_id: c.id });
      if (!this.is(c.id)) return;
      if (data.result !== 'ok') return this.finish(resultText[data.result] ?? 'The call could not be answered');
      if (data.access?.livekit) return await this.enterRoom(data.access);
      this.openPeer(data.access, false);
    } catch (e) { this.failed(e); }
  }
  decline(): void {
    const c = this.call;
    if (!c) return;
    void this.client.connection.request('call.decline', { call_id: c.id, busy: false }).catch(() => {});
    this.record('declined');
    this.close();
  }
  hangUp(): void {
    const c = this.call;
    if (!c) return;
    if (c.phase === 'ended') return this.close();
    if (c.incoming && c.phase === 'ringing') return this.decline();
    void this.client.connection.request('call.hangup', { call_id: c.id }).catch(() => {});
    this.record(c.startedAt ? 'answered' : 'cancelled');
    this.finish('Call ended', true);
  }

  async setMic(on: boolean): Promise<void> {
    this.set({ mic: on });
    this.call?.local?.getAudioTracks().forEach((t) => { t.enabled = on; });
    await this.room?.setMic(on);
    this.tellMedia();
  }
  async setCam(on: boolean): Promise<void> {
    const c = this.call;
    if (!c) return;
    try {
      if (this.room) { const s = await this.room.setCam(on); this.set({ cam: on, local: s }); return; }
      const old = c.local?.getVideoTracks() ?? [], audio = c.local?.getAudioTracks() ?? [];
      const track = on ? (await this.media!.capture({ audio: false, video: true })).getVideoTracks()[0]! : null;
      const sender = this.pc?.getTransceivers().find((t) => t.receiver.track?.kind === 'video')?.sender;
      await sender?.replaceTrack(track);
      old.forEach((t) => t.stop());
      this.set({ cam: on, local: this.media!.stream(track ? [...audio, track] : audio) });
      this.tellMedia();
    } catch { this.client.notify('The camera is not available. Check the permission in your settings.'); }
  }

  // ---- Frames from the server ----

  onFrame(type: string, d: any): void {
    const c = this.call;
    switch (type) {
      case 'call.incoming': return this.incoming(d);
      case 'call.ringing': if (this.is(d.call_id)) this.set({ heard: true }); return;
      case 'call.accepted':
        if (!this.is(d.call_id) || !c || c.incoming) return;
        if (c.chat.startsWith('direct:') && !this.pc && this.access) { this.set({ phase: 'connecting' }); this.openPeer(this.access, true); }
        return;
      case 'call.stopped': return this.stopped(d.call_id, d.reason);
      case 'call.signal': if (this.is(d.call_id)) this.signal(d.payload); return;
      case 'call.available': this.running(d.group_id, d.active ? { call_id: d.call_id, video: d.video } : null);
    }
  }
  /** Shows or hides "Join" in a group. The server announces the end of every call, but the start only to groups that are too large to ring. */
  private running(group: string, call: { call_id: string; video: boolean } | null): void {
    const all = { ...this.client.store.get().groupCalls };
    if (call) all[group] = call; else delete all[group];
    this.client.store.set({ groupCalls: all });
  }
  private access: CallAccess | null = null;

  private incoming(d: { call_id: string; chat: ChatRef; caller_id: string; video: boolean; expires_at_ms: number }): void {
    const left = d.expires_at_ms - this.client.api.now();
    const c = this.call;
    if (left <= 0 || c?.id === d.call_id) return;
    if (d.chat.kind === 'group') this.running(d.chat.id, { call_id: d.call_id, video: d.video });
    if (this.busy() && c) {
      // Two people who call each other at once: the call of the smaller user id wins.
      const both = !c.incoming && c.phase === 'ringing' && c.chat === chatKey(d.chat) && d.chat.kind === 'direct';
      if (!both || this.client.store.get().userId < d.caller_id) {
        void this.client.connection.request('call.decline', { call_id: d.call_id, busy: true }).catch(() => {});
        return;
      }
      void this.client.connection.request('call.hangup', { call_id: c.id }).catch(() => {});
      this.close();
      this.begin({ id: d.call_id, chat: chatKey(d.chat), caller: d.caller_id, incoming: true, video: d.video });
      void this.accept();
      return;
    }
    this.begin({ id: d.call_id, chat: chatKey(d.chat), caller: d.caller_id, incoming: true, video: d.video });
    this.client.needUsers([d.caller_id]);
    this.client.connection.tell('call.ringing', { call_id: d.call_id });
    this.later(left + 3000, () => { if (this.is(d.call_id) && this.call?.phase === 'ringing') this.close(); });
  }
  private stopped(id: string, reason: CallStop): void {
    const c = this.call;
    if (!c || c.id !== id || c.phase === 'ended') return;
    if (reason === 'answered_elsewhere' && c.phase !== 'ringing') return;
    this.record(c.startedAt ? 'answered' : c.incoming ? (reason === 'answered_elsewhere' || reason === 'declined' ? reason : 'missed') : reason);
    if (c.incoming && c.phase === 'ringing') this.close(); else this.finish(outcomeText[reason] ?? 'Call ended', true);
  }

  // ---- Direct calls ----

  private openPeer(access: CallAccess | null | undefined, offerer: boolean): void {
    if (!this.media || !this.call) return;
    const id = this.call.id;
    this.offerer = offerer;
    const pc = this.pc = this.media.peer({ iceServers: access?.ice?.servers ?? [] });
    pc.onicecandidate = (e) => { if (e.candidate) this.sendSignal({ type: 'candidate', candidate: typeof e.candidate.toJSON === 'function' ? e.candidate.toJSON() : e.candidate }); };
    pc.ontrack = (e) => {
      if (this.pc !== pc) return;
      if (!this.remoteTracks.includes(e.track)) this.remoteTracks.push(e.track);
      this.setPeer({ stream: this.media!.stream(this.remoteTracks) });
    };
    pc.onconnectionstatechange = () => {
      if (this.pc !== pc || !this.is(id)) return;
      const s = pc.connectionState;
      if (s === 'connected') { this.set({ phase: 'active', startedAt: this.call!.startedAt ?? Date.now() }); this.tellMedia(); }
      if (s === 'disconnected' || s === 'failed') {
        if (this.call!.startedAt) this.set({ phase: 'reconnecting' });
        if (s === 'failed' && this.offerer) void this.offer(true);
        this.later(30_000, () => { if (this.pc === pc && pc.connectionState !== 'connected') { this.hangUp(); this.set({ text: 'Connection lost' }); } });
      }
    };
    this.later(30_000, () => { if (this.pc === pc && !this.call?.startedAt && this.is(id)) { this.hangUp(); this.set({ text: 'Could not connect' }); } });
    // Relay passwords last an hour.
    const renew = async () => {
      try {
        const a = await this.client.api.get(`/v1/calls/${id}/access`);
        if (this.pc === pc && a.access?.ice) pc.setConfiguration({ iceServers: a.access.ice.servers });
      } catch { /* the running connection goes on */ }
      if (this.pc === pc) this.later(50 * 60_000, renew);
    };
    this.later(50 * 60_000, renew);
    const other = chatRef(this.call.chat).id;
    this.set({ people: [{ user_id: other, talking: false, mic: true, cam: this.call.video }] });
    if (offerer) {
      const local = this.call.local, audio = local?.getAudioTracks()[0], video = local?.getVideoTracks()[0];
      pc.addTransceiver(audio ?? 'audio', { direction: 'sendrecv' });
      pc.addTransceiver(video ?? 'video', { direction: 'sendrecv' }); // so that the camera can be turned on later
      void this.offer(false);
    }
    const waiting = this.signals;
    this.signals = [];
    waiting.forEach((s) => this.signal(s));
  }
  private setPeer(change: Partial<Person>): void { const p = this.call?.people[0]; if (p) this.set({ people: [{ ...p, ...change }] }); }
  private async offer(iceRestart: boolean): Promise<void> {
    const pc = this.pc!;
    const o = await pc.createOffer({ iceRestart });
    await pc.setLocalDescription(o);
    this.sendSignal({ type: 'offer', sdp: o.sdp! });
  }
  private signal(s: Signal): void {
    if (!this.pc) { this.signals.push(s); return; }
    const pc = this.pc;
    this.chain = this.chain.then(async () => {
      if (this.pc !== pc) return;
      if (s.type === 'media') return this.setPeer({ mic: s.mic, cam: s.cam });
      if (s.type === 'candidate') { if (pc.remoteDescription) await pc.addIceCandidate(s.candidate); else this.candidates.push(s.candidate); return; }
      await pc.setRemoteDescription({ type: s.type, sdp: s.sdp });
      for (const c of this.candidates.splice(0)) await pc.addIceCandidate(c);
      if (s.type !== 'offer') return;
      const local = this.call?.local;
      for (const t of pc.getTransceivers()) {
        const kind = t.receiver.track?.kind;
        const track = kind === 'audio' ? local?.getAudioTracks()[0] : local?.getVideoTracks()[0];
        t.direction = 'sendrecv';
        if (track && t.sender.track !== track) await t.sender.replaceTrack(track);
      }
      const a = await pc.createAnswer();
      await pc.setLocalDescription(a);
      this.sendSignal({ type: 'answer', sdp: a.sdp! });
    }).catch((e) => { console.warn('call signal', s.type, String(e)); });
  }
  private sendSignal(payload: Signal): void {
    const id = this.call?.id;
    if (!id) return;
    const send = (tries: number) => {
      this.client.connection.request('call.signal', { call_id: id, payload }).catch((e) => {
        if (this.is(id) && tries < 5 && !(e instanceof FrameError && !e.retry)) this.later(1000 * (tries + 1), () => send(tries + 1));
      });
    };
    send(0);
  }
  private tellMedia(): void { if (this.pc && this.call) this.sendSignal({ type: 'media', mic: this.call.mic, cam: this.call.cam }); }

  // ---- Group calls ----

  private async enterRoom(access: CallAccess): Promise<void> {
    if (!this.media || !access.livekit || !this.call) return;
    const id = this.call.id;
    // LiveKit captures by itself.
    this.call.local?.getTracks().forEach((t) => t.stop());
    const room = this.room = await this.media.room();
    room.onPeople((people) => { if (this.room === room) this.set({ people, ...(people.length && !this.call?.startedAt ? { phase: 'active', startedAt: Date.now() } : {}) }); });
    room.onLost(() => { if (this.room === room && this.is(id)) void this.rejoin(id); });
    await room.connect(access.livekit.url, access.livekit.token);
    if (!this.is(id)) return void room.leave();
    await room.setMic(this.call.mic);
    const local = this.call.cam ? await room.setCam(true) : undefined;
    this.set({ local, phase: this.call.phase === 'ringing' && !this.call.people.length ? 'ringing' : 'active' });
  }
  private async rejoin(id: string): Promise<void> {
    this.set({ phase: 'reconnecting' });
    this.room = null;
    for (let i = 0; i < 6 && this.is(id); i++) {
      await new Promise((r) => setTimeout(r, 1000 * 2 ** i));
      try { if (this.is(id)) await this.joinRunning(id); return; } catch { /* try again */ }
    }
    if (this.is(id)) this.finish('Connection lost');
  }

  // ---- Beginning and end ----

  private begin(c: Pick<ActiveCall, 'id' | 'chat' | 'caller' | 'incoming' | 'video'>): void {
    this.close();
    this.client.store.set({ call: { ...c, phase: 'ringing', heard: false, mic: true, cam: c.video, people: [] } });
  }
  private async capture(video: boolean): Promise<void> {
    if (!this.media) return;
    const id = this.call!.id;
    let s: MediaStream;
    try { s = await this.media.capture({ audio: true, video }); } catch (e) {
      if (!video) throw new Error('Allow the microphone to make calls.');
      s = await this.media.capture({ audio: true, video: false }).catch(() => { throw new Error('Allow the microphone to make calls.'); });
      if (this.is(id)) this.set({ cam: false });
    }
    if (this.is(id)) this.set({ local: s }); else s.getTracks().forEach((t) => t.stop());
  }
  private failed(e: unknown): void {
    if (!this.busy()) return;
    const id = this.call!.id;
    void this.client.connection.request('call.hangup', { call_id: id }).catch(() => {});
    this.finish(e instanceof Error && e.message ? e.message : 'The call failed');
  }
  private record(outcome: string): void {
    const c = this.call;
    if (!c) return;
    const seconds = c.startedAt ? Math.round((Date.now() - c.startedAt) / 1000) : 0;
    void this.client.saveCall({ id: c.id, chat: c.chat, caller: c.caller || this.client.store.get().userId, video: c.video, at: Date.now() - seconds * 1000, outcome, seconds });
  }
  private release(): void {
    this.timers.splice(0).forEach(clearTimeout);
    this.call?.local?.getTracks().forEach((t) => t.stop());
    const pc = this.pc, room = this.room;
    this.pc = null; this.room = null; this.access = null;
    this.signals = []; this.candidates = []; this.remoteTracks = [];
    pc?.close();
    void room?.leave();
  }
  private finish(text: string, recorded = false): void {
    if (!recorded) this.record(this.call?.startedAt ? 'answered' : 'failed');
    this.release();
    this.set({ phase: 'ended', text, local: undefined, people: [] });
    const id = this.call?.id;
    setTimeout(() => { if (this.call?.id === id && this.call?.phase === 'ended') this.client.store.set({ call: null }); }, 2000);
  }
  /** Ends without a last screen. */
  close(): void {
    this.release();
    if (this.call) this.client.store.set({ call: null });
  }
}
