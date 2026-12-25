import type { ExpoConfig } from 'expo/config';

// Android blocks plain http in a release build. Only a build for a gateway on your own machine needs it.
const plainHttp = !!process.env.EXPO_PUBLIC_GATEWAY?.startsWith('http://');

// The native projects (ios/ and android/) are generated from this file.
const config: ExpoConfig = {
  name: 'Chat App',
  slug: 'chat-app',
  scheme: 'chatapp',
  version: '0.1.0',
  orientation: 'portrait',
  userInterfaceStyle: 'automatic',
  icon: './assets/icon.png',
  backgroundColor: '#FFFFFF',
  experiments: { tsconfigPaths: false }, // metro.config.js finds the core
  ios: {
    bundleIdentifier: 'dev.chatapp.mobile',
    supportsTablet: false,
    infoPlist: {
      UIBackgroundModes: ['audio'],
      ITSAppUsesNonExemptEncryption: false,
    },
  },
  android: {
    package: 'dev.chatapp.mobile',
    adaptiveIcon: { foregroundImage: './assets/icon-front.png', backgroundColor: '#0B6B75' },
    permissions: ['BLUETOOTH_CONNECT', 'MODIFY_AUDIO_SETTINGS'],
  },
  plugins: [
    ['expo-build-properties', { ios: { deploymentTarget: '16.4' }, android: { minSdkVersion: 26, ...(plainHttp && { usesCleartextTraffic: true }) } }],
    ['@livekit/react-native-expo-plugin', { android: { audioType: 'communication' } }],
    ['@config-plugins/react-native-webrtc', { cameraPermission: 'Used for video calls, photos and to scan a code.', microphonePermission: 'Used for calls and voice messages.' }],
    ['expo-camera', { cameraPermission: 'Used for video calls, photos and to scan a code.', microphonePermission: 'Used for calls and voice messages.' }],
    ['expo-audio', { microphonePermission: 'Used for calls and voice messages.' }],
    ['expo-image-picker', { photosPermission: 'Used to send photos and videos that you pick.', cameraPermission: 'Used for video calls, photos and to scan a code.' }],
    ['expo-contacts', { contactsPermission: 'Finds which of your contacts use the app. Their names stay on your phone.' }],
    ['expo-sqlite', { enableFTS: true }],
    'expo-secure-store',
    'expo-video',
    'expo-localization',
    'react-native-quick-crypto',
  ],
};
export default config;
