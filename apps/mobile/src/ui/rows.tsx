import { View } from 'react-native';
import { userName, type ChatKey, type Client, type tickOf } from '@chat/core';
import { useChat } from '@chat/core/react';
import { attempt } from '../ask.ts';
import { dayAndTime, showNumber } from '../format.ts';
import { showChat } from '../nav.ts';
import { Icon, Ticks, type IconName } from './icons.tsx';
import { Face, Row, type Choice } from './parts.tsx';
import { useColors } from './theme.ts';

export const mediaIcon: Record<string, IconName> = { photo: 'photo', video: 'video', voice: 'mic', document: 'doc' };
/** The ticks of a message, or a sign that it has not been sent. */
export function State({ tick, over }: { tick: ReturnType<typeof tickOf>; over?: boolean }) {
  const c = useColors(), soft = over ? '#fff' : c.soft;
  if (tick === 'failed') return <Icon name="warn" size={15} color={c.end} />;
  if (tick === 'sending' || tick === 'uploading') return <Icon name="clock" size={13} color={soft} />;
  return <View accessible accessibilityLabel={tick === 'sent' ? 'Sent' : tick === 'read' ? 'Read' : 'Delivered'}><Ticks two={tick !== 'sent'} color={tick === 'read' ? (over ? '#6FD0FF' : c.read) : soft} /></View>;
}
export function ContactRow({ user, right, onPress }: { user: string; right?: React.ReactNode; onPress?: () => void }) {
  const v = useChat((st) => ({ name: userName(st, user), about: st.users[user]?.about || showNumber(st.contacts[user]?.phone ?? '') }));
  return <Row left={<Face user={user} size={44} />} title={v.name} sub={v.about || undefined} right={right} onPress={onPress ?? (() => showChat(`direct:${user}`))} />;
}

export const muteChoices = (client: Client, chat: ChatKey): Choice[] => ([['8h', 'For 8 hours'], ['1w', 'For 1 week'], ['always', 'Always']] as const).map(([how, title]) => ({ title, onPress: () => void attempt(() => client.mute(chat, how)) }));

export const seenText = (p: { online: boolean; last_seen_ms: number } | undefined): string => (!p ? '' : p.online ? 'online' : p.last_seen_ms ? `last seen ${dayAndTime(p.last_seen_ms)}` : '');

