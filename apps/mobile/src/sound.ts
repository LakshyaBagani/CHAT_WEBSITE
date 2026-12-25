import { createAudioPlayer, setAudioModeAsync, type AudioPlayer } from 'expo-audio';
import { prefs } from './prefs.ts';

let message: AudioPlayer | null = null, ring: AudioPlayer | null = null;
const quiet = { playsInSilentMode: false, allowsRecording: false, interruptionMode: 'mixWithOthers' as const, shouldPlayInBackground: false, shouldRouteThroughEarpiece: false };

export async function playMessage(): Promise<void> {
  if (!prefs().messageSounds) return;
  message ??= createAudioPlayer(require('../assets/message.wav'));
  await message.seekTo(0);
  message.play();
}
export async function startRing(): Promise<void> {
  if (!prefs().callSounds) return;
  await setAudioModeAsync(quiet).catch(() => {});
  ring ??= createAudioPlayer(require('../assets/ring.wav'));
  ring.loop = true;
  await ring.seekTo(0);
  ring.play();
}
export function stopRing(): void { ring?.pause(); }
export const forPlaying = (): Promise<void> => setAudioModeAsync({ ...quiet, playsInSilentMode: true, interruptionMode: 'doNotMix' });
export const forRecording = (): Promise<void> => setAudioModeAsync({ ...quiet, playsInSilentMode: true, allowsRecording: true, interruptionMode: 'doNotMix' });
