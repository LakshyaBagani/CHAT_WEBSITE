import { mediaDevices, MediaStream, RTCPeerConnection } from '@livekit/react-native-webrtc';
import type { CallMedia } from '@chat/core';
import { liveKitRoom } from '@chat/core/livekit';

// The classes of this library do what those of a browser do, but their types differ a little.
const stream = (tracks: MediaStreamTrack[]) => new MediaStream(tracks as never) as unknown as globalThis.MediaStream;

export const callMedia: CallMedia = {
  peer: (config) => new RTCPeerConnection(config as never) as unknown as globalThis.RTCPeerConnection,
  capture: ({ audio, video }) => mediaDevices.getUserMedia({ audio, video: video && { facingMode: 'user', width: 1280, height: 720, frameRate: 30 } }) as unknown as Promise<globalThis.MediaStream>,
  stream,
  room: async () => liveKitRoom(stream),
};
