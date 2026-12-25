import { Alert } from 'react-native';
import { client } from './platform/index.ts';
import { errorText } from './format.ts';

/** Asks before something that cannot be undone. */
export const ask = (title: string, text: string, yes: string, f: () => void): void =>
  Alert.alert(title, text, [{ text: 'Cancel', style: 'cancel' }, { text: yes, style: 'destructive', onPress: f }]);
/** Runs something and tells the user if it failed. True when it worked. */
export async function attempt(f: () => Promise<unknown>): Promise<boolean> {
  try { await f(); return true; } catch (e) { client.notify(errorText(e)); return false; }
}
