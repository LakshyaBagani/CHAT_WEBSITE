import { Room as LiveRoom, RoomEvent, Track, type Participant } from 'livekit-client';
import type { Person, Room } from './calls.ts';

/** A group call with the LiveKit library, the same in the browser and on the phone. */
export function liveKitRoom(stream: (tracks: MediaStreamTrack[]) => MediaStream): Room {
  const room = new LiveRoom({ adaptiveStream: false, dynacast: true });
  const streams = new Map<string, { id: string; stream: MediaStream }>();
  let left = false;
  const person = (p: Participant): Person => {
    const tracks = [...p.trackPublications.values()].filter((t) => t.track && !t.isMuted).map((t) => t.track!.mediaStreamTrack);
    const id = tracks.map((t) => t.id).join();
    if (streams.get(p.identity)?.id !== id) streams.set(p.identity, { id, stream: stream(tracks) });
    return { user_id: p.identity, talking: p.isSpeaking, mic: p.isMicrophoneEnabled, cam: p.isCameraEnabled, stream: streams.get(p.identity)!.stream };
  };
  return {
    async connect(url, token) { await room.connect(url, token); },
    async setMic(on) { await room.localParticipant.setMicrophoneEnabled(on); },
    async setCam(on) {
      await room.localParticipant.setCameraEnabled(on);
      const t = room.localParticipant.getTrackPublication(Track.Source.Camera)?.track?.mediaStreamTrack;
      return on && t ? stream([t]) : undefined;
    },
    onPeople(f) {
      const tell = () => f([...room.remoteParticipants.values()].map(person));
      for (const e of [RoomEvent.Connected, RoomEvent.ParticipantConnected, RoomEvent.ParticipantDisconnected, RoomEvent.TrackSubscribed, RoomEvent.TrackUnsubscribed, RoomEvent.TrackMuted, RoomEvent.TrackUnmuted, RoomEvent.ActiveSpeakersChanged] as const) room.on(e, tell);
    },
    onLost(f) { room.on(RoomEvent.Disconnected, () => { if (!left) f(); }); },
    async leave() { left = true; await room.disconnect(); },
  };
}
