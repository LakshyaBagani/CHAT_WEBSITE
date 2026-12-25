import { registerGlobals, setLogLevel, setupIOSAudioManagement, type AppleAudioConfiguration } from '@livekit/react-native';
import { AudioDeviceModule } from '@livekit/react-native-webrtc';
import { isDevice } from 'expo-device';
import { Platform } from 'react-native';

// WebRTC under the names that a browser uses. LiveKit needs them.
registerGlobals({ autoConfigureAudioSession: false });
// iOS: WebRTC itself starts and stops the sound of a call. A second start from here can block both for good.
// The session can record from its first moment. When it begins with playing only, as is the default,
// iOS may offer no microphone at the later change, and then the call has no sound in either direction.
// The sound begins at the ear; the call page moves it to the speaker.
const calling = { audioCategory: 'playAndRecord', audioCategoryOptions: ['mixWithOthers', 'allowBluetooth', 'allowBluetoothA2DP', 'allowAirPlay'], audioMode: 'voiceChat' } satisfies AppleAudioConfiguration;
setupIOSAudioManagement(false, { recording: calling, recordingWithoutVoiceProcessing: { ...calling, audioMode: 'default' }, playout: calling });
// The iOS simulator cannot run Apple's echo cancelling: with it on, a call there has no sound.
if (Platform.OS === 'ios' && !isDevice) void AudioDeviceModule.setVoiceProcessingEnabled(false).catch(() => {});
setLogLevel('warn');
