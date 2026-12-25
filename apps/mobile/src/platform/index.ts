import * as SecureStore from 'expo-secure-store';
import { File, Paths } from 'expo-file-system';
import { Client, type Platform, type Session, type Socket } from '@chat/core';
import { deviceCrypto } from './crypto.ts';
import { openDatabase } from './database.ts';
import { DeviceFiles } from './files.ts';
import { callMedia } from './media.ts';
import { SqliteStorage } from './storage.ts';

const gateway = process.env.EXPO_PUBLIC_GATEWAY || (__DEV__ ? 'http://localhost:18080' : '');
if (!gateway) throw new Error('Set EXPO_PUBLIC_GATEWAY before you build the app.');

const sessionName = 'session';
const secure = { keychainAccessible: SecureStore.AFTER_FIRST_UNLOCK_THIS_DEVICE_ONLY };
// iOS keeps the key chain when an app is deleted. Without its database an old login is of no use.
const installed = () => new File(Paths.document, 'installed');

const platform: Platform = {
  kind: 'phone', gateway, version: '0.1.0',
  storage: new SqliteStorage(openDatabase),
  files: new DeviceFiles(),
  crypto: deviceCrypto,
  session: {
    async load() {
      const text = await SecureStore.getItemAsync(sessionName);
      if (!text) return null;
      if (!installed().exists) { await SecureStore.deleteItemAsync(sessionName); return null; }
      return JSON.parse(text) as Session;
    },
    async save(s) {
      if (!installed().exists) installed().create();
      await SecureStore.setItemAsync(sessionName, JSON.stringify(s), secure);
    },
    clear: () => SecureStore.deleteItemAsync(sessionName),
  },
  connect(url, headers, on): Socket {
    // React Native takes headers as a third argument. The types of the browser do not have it.
    const Open = WebSocket as unknown as new (url: string, protocols: undefined, o: { headers: Record<string, string> }) => WebSocket;
    const s = new Open(url, undefined, { headers });
    s.onopen = () => on.open();
    s.onmessage = (e) => on.message(String(e.data));
    s.onclose = (e) => on.close(e.code ?? 1006, e.reason ?? '');
    return { send: (t) => s.send(t), close: () => s.close() };
  },
};

export const client = new Client(platform);
client.calls.media = callMedia;
