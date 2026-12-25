import { useSyncExternalStore } from 'react';
import { File, Paths } from 'expo-file-system';

/** Choices that belong to this phone, not to the account. */
export interface Prefs { theme: 'system' | 'light' | 'dark'; messageSounds: boolean; callSounds: boolean; banners: boolean }

const file = new File(Paths.document, 'prefs.json');
const load = (): Partial<Prefs> => { try { return file.exists ? JSON.parse(file.textSync()) : {}; } catch { return {}; } };
let now: Prefs = { theme: 'system', messageSounds: true, callSounds: true, banners: true, ...load() };
const watchers = new Set<() => void>();

export const prefs = (): Prefs => now;
export function setPrefs(change: Partial<Prefs>): void {
  now = { ...now, ...change };
  watchers.forEach((f) => f());
  file.writeSync(JSON.stringify(now));
}
export const usePrefs = (): Prefs => useSyncExternalStore((f) => { watchers.add(f); return () => watchers.delete(f); }, prefs);
