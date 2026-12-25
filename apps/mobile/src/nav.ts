import { createNavigationContainerRef, StackActions } from '@react-navigation/native';
import type { ChatKey } from '@chat/core';

export type Pages = {
  Home: undefined;
  Chat: { chat: ChatKey; at?: string };
  Info: { chat: ChatKey };
  EditGroup: { group: string };
  GroupRules: { group: string };
  NewGroup: undefined;
  AddMembers: { group: string };
  AddContact: undefined;
  Forward: { chat: ChatKey; message: string };
  Media: { chat: ChatKey; message: string };
  SendFiles: { chat: ChatKey; files: Picked[]; reply?: string };
  Profile: undefined;
  Account: undefined;
  DeleteAccount: undefined;
  Blocked: undefined;
  Notifications: undefined;
  Appearance: undefined;
  Devices: undefined;
  LinkDevice: { newPhone?: boolean };
};
export interface Picked { kind: 'photo' | 'video'; uri: string; mime: string; name: string; width: number; height: number; duration_ms?: number }

declare global { namespace ReactNavigation { interface RootParamList extends Pages {} } }

export const nav = createNavigationContainerRef<Pages>();
/** Shows a chat right above the list, so that "back" always goes to the list. */
export function showChat(chat: ChatKey, at?: string): void {
  if (!nav.isReady()) return;
  if (nav.canGoBack()) nav.dispatch(StackActions.popToTop());
  nav.dispatch(StackActions.push('Chat', { chat, at }));
}
