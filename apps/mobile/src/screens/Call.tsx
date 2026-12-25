import { useEffect, useState } from 'react';
import { BackHandler, Platform, StyleSheet, Vibration, View } from 'react-native';
import { useSafeAreaInsets } from 'react-native-safe-area-context';
import { useKeepAwake } from 'expo-keep-awake';
import { AudioSession } from '@livekit/react-native';
import { RTCView, type MediaStream as NativeStream } from '@livekit/react-native-webrtc';
import { chatName, chatRef, clock, userName, type ActiveCall, type Person } from '@chat/core';
import { useChat, useClient } from '@chat/core/react';
import { prefs } from '../prefs.ts';
import { startRing, stopRing } from '../sound.ts';
import { Icon, type IconName } from '../ui/icons.tsx';
import { ChatFace, Face, s, Tap, Txt } from '../ui/parts.tsx';
import { callColors as c } from '../ui/theme.ts';

const address = (x: MediaStream) => (x as unknown as NativeStream).toURL();
const hasPicture = (x: MediaStream | undefined) => !!x && x.getVideoTracks().length > 0;

/** Rings, and lies over everything while there is a call. */
export function CallLayer() {
  const call = useChat((st) => st.call), ringing = call?.incoming && call.phase === 'ringing' ? call.id : null;
  useEffect(() => {
    if (!ringing) return;
    void startRing().catch(() => {});
    if (prefs().callSounds) Vibration.vibrate([400, 800, 400, 1400], true);
    return () => { stopRing(); Vibration.cancel(); };
  }, [ringing]);
  return call ? <CallScreen key={call.id} call={call} /> : null;
}

function CallScreen({ call }: { call: ActiveCall }) {
  useKeepAwake();
  const client = useClient(), edge = useSafeAreaInsets(), group = call.chat.startsWith('group:'), id = chatRef(call.chat).id;
  const v = useChat((st) => ({ name: chatName(st, call.chat), caller: call.caller ? userName(st, call.caller) : '' }));
  const [, tick] = useState(0), [speaker, setSpeaker] = useState(call.video), on = call.phase !== 'ringing' && call.phase !== 'ended', running = on || (!call.incoming && call.phase === 'ringing');
  useEffect(() => { const t = setInterval(() => tick((n) => n + 1), 1000); return () => clearInterval(t); }, []);
  useEffect(() => { const b = BackHandler.addEventListener('hardwareBackPress', () => true); return () => b.remove(); }, []); // the page below must not move

  useEffect(() => {
    if (!running || Platform.OS !== 'android') return; // iOS: see platform/globals.ts
    void AudioSession.configureAudio({ android: { audioTypeOptions: { manageAudioFocus: true, audioMode: 'inCommunication', audioFocusMode: 'gain', audioStreamType: 'voiceCall', audioAttributesUsageType: 'voiceCommunication', audioAttributesContentType: 'speech' } } })
      .then(() => AudioSession.startAudioSession()).catch(() => {});
    return () => { void AudioSession.stopAudioSession().catch(() => {}); };
  }, [running]);
  useEffect(() => {
    if (!running) return;
    const set = () => void AudioSession.selectAudioOutput(Platform.OS === 'ios' ? (speaker ? 'force_speaker' : 'default') : speaker ? 'speaker' : 'earpiece').catch(() => {});
    set();
    const later = setTimeout(set, 1200); // the way of the sound is chosen again when the call connects
    return () => clearTimeout(later);
  }, [speaker, running, call.phase]);

  const text = call.phase === 'ended' ? call.text ?? 'Call ended' : call.phase === 'reconnecting' ? 'Reconnecting…' : call.phase === 'connecting' ? 'Connecting…'
    : call.phase === 'active' ? (call.startedAt ? clock((Date.now() - call.startedAt) / 1000) : 'Waiting for others…')
      : call.incoming ? group ? `${v.caller}, ${call.video ? 'video call' : 'voice call'}` : call.video ? 'Video call' : 'Voice call' : call.heard ? 'Ringing…' : 'Calling…';
  const other = call.people[0], big = !group && call.phase !== 'ended' && other?.cam && hasPicture(other.stream) ? other.stream : undefined;
  const flip = () => { const t = call.local?.getVideoTracks()[0] as unknown as { _switchCamera?: () => void } | undefined; t?._switchCamera?.(); };
  return (
    <View accessibilityViewIsModal style={[StyleSheet.absoluteFill, { backgroundColor: c.ground, paddingTop: edge.top + 14, paddingBottom: edge.bottom + 12, zIndex: 10 }]}>
      {big ? <RTCView streamURL={address(big)} objectFit="cover" zOrder={0} style={StyleSheet.absoluteFill} /> : null}
      <View style={[{ alignItems: 'center', paddingHorizontal: 20, gap: 3 }, big && p.shade]}>
        <Txt size={24} bold color="#fff" numberOfLines={2} style={{ textAlign: 'center' }}>{v.name}</Txt>
        <Txt size={16} color={big ? '#fff' : c.soft} accessibilityLiveRegion="polite" style={{ fontVariant: ['tabular-nums'] }}>{text}</Txt>
        {!group && other && !other.mic && call.phase === 'active' ? <View style={s.line}><Icon name="micOff" size={15} color={c.soft} /><Txt size={13.5} color={c.soft}>{v.name.split(' ')[0]} is muted</Txt></View> : null}
      </View>
      {group && on ? <Tiles call={call} /> : <View style={[s.grow, p.middle]}>{big ? null : <ChatFace chat={group ? call.chat : `direct:${id}`} size={152} />}</View>}
      {call.phase !== 'ended' && call.cam && hasPicture(call.local) && !(group && on) ? <View style={[p.self, { bottom: edge.bottom + 132 }]}><RTCView streamURL={address(call.local!)} mirror objectFit="cover" zOrder={1} style={s.grow} /></View> : null}

      {call.phase === 'ended' ? <View style={{ height: 96 }} /> : call.incoming && call.phase === 'ringing' ? (
        <View style={[p.controls, { justifyContent: 'space-evenly' }]}>
          <Control icon="end" label="Decline" back={c.end} onPress={() => client.calls.decline()} />
          <Control icon={call.video ? 'video' : 'calls'} label="Accept" back={c.ok} onPress={() => void client.calls.accept()} />
        </View>
      ) : (
        <View style={[p.controls, big && p.shade, big && { paddingHorizontal: 8 }]}>
          <Control icon="speaker" label="Speaker" on={speaker} onPress={() => setSpeaker(!speaker)} />
          <Control icon={call.cam ? 'video' : 'videoOff'} label={call.cam ? 'Stop video' : 'Video'} on={call.cam} onPress={() => void client.calls.setCam(!call.cam)} />
          {call.cam ? <Control icon="flip" label="Flip" onPress={flip} /> : null}
          <Control icon={call.mic ? 'mic' : 'micOff'} label={call.mic ? 'Mute' : 'Unmute'} on={!call.mic} onPress={() => void client.calls.setMic(!call.mic)} />
          <Control icon="end" label="End" back={c.end} onPress={() => client.calls.hangUp()} />
        </View>
      )}
    </View>
  );
}
function Control({ icon, label, on, back, onPress }: { icon: IconName; label: string; on?: boolean; back?: string; onPress: () => void }) {
  return (
    <Tap accessibilityLabel={label} accessibilityState={on === undefined ? undefined : { selected: on }} onPress={onPress} style={{ alignItems: 'center', gap: 7, width: 68 }}>
      <View style={[p.middle, { width: 58, height: 58, borderRadius: 29, backgroundColor: back ?? (on ? '#fff' : c.button) }]}><Icon name={icon} size={26} color={on && !back ? c.ground : '#fff'} /></View>
      <Txt size={12.5} color="#D5DEE1" maxFontSizeMultiplier={1.1} numberOfLines={1}>{label}</Txt>
    </Tap>
  );
}
function Tiles({ call }: { call: ActiveCall }) {
  const me = useChat((st) => st.userId);
  const all: Person[] = [...call.people, { user_id: me, talking: false, mic: call.mic, cam: call.cam, stream: call.local }];
  const wide = all.length > 2 ? 2 : 1, rows = Math.ceil(all.length / wide);
  return (
    <View style={[s.grow, { flexDirection: 'row', flexWrap: 'wrap', paddingHorizontal: 8, marginVertical: 14 }]}>
      {all.slice(0, 8).map((x, i) => <View key={x.user_id} style={{ width: wide === 2 && !(i === all.length - 1 && all.length % 2) ? '50%' : '100%', height: `${100 / Math.min(rows, 4)}%`, padding: 4 }}><Tile x={x} me={x.user_id === me} /></View>)}
    </View>
  );
}
function Tile({ x, me }: { x: Person; me: boolean }) {
  const name = useChat((st) => userName(st, x.user_id));
  return (
    <View style={[s.grow, p.middle, { backgroundColor: c.tile, borderRadius: 10, overflow: 'hidden' }]}>
      {x.cam && hasPicture(x.stream) ? <RTCView streamURL={address(x.stream!)} mirror={me} objectFit="cover" zOrder={0} style={StyleSheet.absoluteFill} /> : <Face user={x.user_id} size={74} />}
      <View style={[s.line, { position: 'absolute', left: 6, bottom: 6, gap: 5, borderRadius: 8, paddingHorizontal: 6, paddingVertical: 2 }, x.cam && { backgroundColor: 'rgba(8,18,22,.5)' }]}>{x.mic ? null : <Icon name="micOff" size={14} color="#fff" />}<Txt size={13.5} color="#fff" numberOfLines={1}>{name}</Txt></View>
      {x.talking ? <View pointerEvents="none" style={[StyleSheet.absoluteFill, { borderWidth: 2, borderColor: c.talk, borderRadius: 10 }]} /> : null}
    </View>
  );
}
const p = StyleSheet.create({
  middle: { alignItems: 'center', justifyContent: 'center' },
  controls: { flexDirection: 'row', justifyContent: 'center', gap: 4, paddingTop: 10, minHeight: 96 },
  self: { position: 'absolute', right: 14, width: 98, height: 138, borderRadius: 12, overflow: 'hidden', backgroundColor: c.tile },
  shade: { backgroundColor: 'rgba(8,18,22,.4)', alignSelf: 'center', borderRadius: 12, paddingVertical: 8 },
});
