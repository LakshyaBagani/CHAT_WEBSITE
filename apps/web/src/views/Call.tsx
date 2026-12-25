import { clock, type ActiveCall, type Person } from '@chat/core';
import { useChat, useClient } from '@chat/core/react';
import { useEffect, useRef, useState, type ReactNode } from 'react';
import { Icon, type IconName } from './icons.tsx';
import { ChatFace, Face, Name, useChatName } from './ui.tsx';

export function CallLayer() {
  const call = useChat((s) => s.call);
  const [small, setSmall] = useState(false);
  useEffect(() => { setSmall(false); }, [call?.id]);
  useRing(call);
  if (!call) return null;
  return (
    <>
      {call.people.map((p) => p.stream && <Sound key={p.user_id} stream={p.stream} />)}
      {small && call.phase !== 'ended' ? <SmallCall call={call} open={() => setSmall(false)} /> : <FullCall call={call} shrink={() => setSmall(true)} />}
    </>
  );
}

function FullCall({ call: c, shrink }: { call: ActiveCall; shrink(): void }) {
  const client = useClient(), calls = client.calls, name = useChatName(c.chat), group = c.chat.startsWith('group:');
  const ringing = c.incoming && c.phase === 'ringing';
  const me = client.store.get().userId, other = c.people[0];
  const video = !group && !!other?.cam && !!other.stream?.getVideoTracks().length && c.phase !== 'ended';
  const own = c.local?.getVideoTracks().length && c.cam ? c.local : null;
  const box = useRef<HTMLElement>(null);
  useEffect(() => { box.current?.focus(); }, []);
  return (
    <section className={`call ${video ? 'full' : ''}`} role="dialog" aria-label={`Call with ${name}`} tabIndex={-1} ref={box}>
      {video && <View stream={other!.stream!} />}
      <header>
        {!ringing && c.phase !== 'ended' && <button className="ib" onClick={shrink} aria-label="Make the call small" title="Back to your chats"><Icon name="small" /></button>}
        <h2>{name}</h2>
        <p data-testid="call-state">{ringing ? <>{group && <><Name user={c.caller} />: </>}Incoming {group ? 'group ' : ''}{c.video ? 'video' : 'voice'} call</> : <State call={c} />}</p>
        {other && !group && !other.mic && c.phase === 'active' && <p><Icon name="micOff" /> {name} is muted</p>}
      </header>
      {group && !ringing && c.phase !== 'ended' ? (
        <div className={`tiles n${Math.min(9, c.people.length + 1)}`}>
          {c.people.map((p) => <Tile key={p.user_id} p={p} />)}
          <Tile p={{ user_id: me, talking: false, mic: c.mic, cam: !!own, stream: own ?? undefined }} mine />
        </div>
      ) : (
        <div className="solo">
          {!video && <ChatFace chat={c.chat} size={170} />}
          {own && !ringing && <div className="self"><View stream={own} mine /></div>}
        </div>
      )}
      {c.phase !== 'ended' && (ringing ? (
        <div className="ctl wide">
          <Round name="Decline" icon="end" kind="no" onClick={() => calls.decline()} />
          <Round name="Accept" icon={c.video ? 'video' : 'calls'} kind="yes" onClick={() => void calls.accept()} />
        </div>
      ) : (
        <div className="ctl">
          <Round name={c.cam ? 'Stop video' : 'Start video'} icon="video" on={c.cam} onClick={() => void calls.setCam(!c.cam)} />
          <Round name={c.mic ? 'Mute' : 'Unmute'} icon={c.mic ? 'mic' : 'micOff'} on={!c.mic} onClick={() => void calls.setMic(!c.mic)} />
          <Round name="End" icon="end" kind="no" onClick={() => calls.hangUp()} />
        </div>
      ))}
    </section>
  );
}
function State({ call: c }: { call: ActiveCall }) {
  const [, draw] = useState(0);
  useEffect(() => { const t = setInterval(() => draw((n) => n + 1), 1000); return () => clearInterval(t); }, []);
  if (c.phase === 'ended') return <>{c.text ?? 'Call ended'}</>;
  if (c.phase === 'reconnecting') return <>Reconnecting…</>;
  if (c.phase === 'connecting') return <>Connecting…</>;
  if (c.phase === 'ringing' || !c.startedAt) return <>{c.chat.startsWith('group:') && c.phase === 'active' ? 'Waiting for others…' : c.heard ? 'Ringing…' : 'Calling…'}</>;
  return <>{clock((Date.now() - c.startedAt) / 1000)}</>;
}
function SmallCall({ call, open }: { call: ActiveCall; open(): void }) {
  const client = useClient(), name = useChatName(call.chat);
  return <div className="small-call" role="region" aria-label="Running call"><button className="grow cut" onClick={open}><Icon name={call.video ? 'video' : 'calls'} /><b className="cut">{name}</b><State call={call} /></button>
    <button className="ib no" onClick={() => client.calls.hangUp()} aria-label="End"><Icon name="end" /></button></div>;
}
const Round = ({ name, icon, on, kind = '', onClick }: { name: string; icon: IconName; on?: boolean; kind?: string; onClick(): void }): ReactNode =>
  <div><button className={kind} aria-label={name} aria-pressed={on} onClick={onClick}><Icon name={icon} /></button>{name}</div>;

function Tile({ p, mine }: { p: Person; mine?: boolean }) {
  const video = p.cam && !!p.stream?.getVideoTracks().length;
  return <div className={`tile ${p.talking ? 'talk' : ''}`} data-user={p.user_id}>{video ? <View stream={p.stream!} mine={mine} /> : <Face user={p.user_id} size={96} />}<span>{!p.mic && <Icon name="micOff" label="Muted" />}{mine ? 'You' : <Name user={p.user_id} />}</span></div>;
}
function View({ stream, mine }: { stream: MediaStream; mine?: boolean }) {
  const ref = useRef<HTMLVideoElement>(null);
  useEffect(() => { const v = ref.current!; if (v.srcObject !== stream) v.srcObject = stream; void v.play().catch(() => {}); }, [stream]);
  return <video ref={ref} className={mine ? 'mine' : ''} muted playsInline autoPlay />;
}
function Sound({ stream }: { stream: MediaStream }) {
  const ref = useRef<HTMLAudioElement>(null);
  useEffect(() => { const a = ref.current!; a.srcObject = stream; void a.play().catch(() => {}); }, [stream]);
  return <audio ref={ref} autoPlay />;
}

/** Two short tones, again and again, until someone answers. */
function useRing(call: ActiveCall | null): void {
  const rings = call?.phase === 'ringing', incoming = !!call?.incoming;
  useEffect(() => {
    if (!rings) return;
    const audio = new AudioContext();
    const tone = (at: number, hz: number, long: number, loud: number) => {
      const o = audio.createOscillator(), g = audio.createGain();
      o.frequency.value = hz;
      g.gain.setValueAtTime(0, at);
      g.gain.linearRampToValueAtTime(loud, at + 0.02);
      g.gain.setValueAtTime(loud, at + long - 0.05);
      g.gain.linearRampToValueAtTime(0, at + long);
      o.connect(g).connect(audio.destination);
      o.start(at);
      o.stop(at + long);
    };
    const ring = () => {
      if (audio.state !== 'running') return; // the browser allows sound only after a click on the page
      const t = audio.currentTime + 0.05;
      if (incoming) { tone(t, 660, 0.35, 0.12); tone(t + 0.45, 880, 0.45, 0.12); } else tone(t, 425, 1, 0.04);
    };
    void audio.resume().then(ring, () => {});
    const timer = setInterval(ring, incoming ? 2000 : 4000);
    return () => { clearInterval(timer); void audio.close(); };
  }, [rings, incoming]);
}
