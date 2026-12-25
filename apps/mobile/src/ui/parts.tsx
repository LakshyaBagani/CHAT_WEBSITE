import { useEffect, useState, type ReactNode } from 'react';
import {
  ActivityIndicator, Modal, Platform, Pressable, StyleSheet, Text, TextInput, View, type PressableProps, type StyleProp, type TextInputProps, type TextProps, type ViewStyle,
} from 'react-native';
import { Image } from 'expo-image';
import { useSafeAreaInsets } from 'react-native-safe-area-context';
import { useNavigation } from '@react-navigation/native';
import { chatName, chatRef, userName, type ChatKey } from '@chat/core';
import { useChat, useClient } from '@chat/core/react';
import { Icon, type IconName } from './icons.tsx';
import { faceColor, useColors } from './theme.ts';

type TxtProps = TextProps & { size?: number; bold?: boolean | 'medium'; soft?: boolean; color?: string };
export function Txt({ size = 15, bold, soft, color, style, ...rest }: TxtProps) {
  const c = useColors();
  return <Text maxFontSizeMultiplier={1.4} {...rest} style={[{ fontSize: size, color: color ?? (soft ? c.soft : c.ink), fontWeight: bold === 'medium' ? '500' : bold ? '600' : '400' }, style]} />;
}

/** Something to press. Without a label its text is the label. */
export function Tap({ style, dim = true, ...rest }: Omit<PressableProps, 'style'> & { style?: StyleProp<ViewStyle>; dim?: boolean }) {
  return <Pressable accessibilityRole="button" {...rest} style={({ pressed }) => [style, dim && (pressed || rest.disabled) && { opacity: rest.disabled ? 0.45 : 0.6 }]} />;
}
export function IconButton({ icon, label, color, size = 23, onPress, style, disabled }: { icon: IconName; label: string; color?: string; size?: number; onPress: () => void; style?: StyleProp<ViewStyle>; disabled?: boolean }) {
  const c = useColors();
  return <Tap accessibilityLabel={label} hitSlop={4} disabled={disabled} onPress={onPress} style={[s.iconButton, style]}><Icon name={icon} size={size} color={color ?? c.accent} /></Tap>;
}
export function Button({ title, onPress, busy, disabled, plain, bad }: { title: string; onPress: () => void; busy?: boolean; disabled?: boolean; plain?: boolean; bad?: boolean }) {
  const c = useColors(), ink = plain ? (bad ? c.end : c.accent) : bad ? '#fff' : c.accentInk;
  return (
    <Tap onPress={onPress} disabled={disabled || busy} accessibilityLabel={title} style={[s.button, !plain && { backgroundColor: bad ? c.end : c.accent }]}>
      {busy ? <ActivityIndicator color={ink} /> : <Txt size={16} bold color={ink}>{title}</Txt>}
    </Tap>
  );
}
export function Field({ label, error, style, ...rest }: TextInputProps & { label?: string; error?: string | null }) {
  const c = useColors(), [on, setOn] = useState(false);
  return (
    <View style={{ gap: 6 }}>
      {label ? <Txt size={13.5} soft bold="medium">{label}</Txt> : null}
      <TextInput accessibilityLabel={label} placeholderTextColor={c.soft} maxFontSizeMultiplier={1.4} {...rest} onFocus={(e) => { setOn(true); rest.onFocus?.(e); }} onBlur={(e) => { setOn(false); rest.onBlur?.(e); }}
        style={[s.field, { backgroundColor: c.field, color: c.ink, borderColor: error ? c.end : on ? c.accent : c.line }, style]} />
      {error ? <Txt size={13.5} color={c.end}>{error}</Txt> : null}
    </View>
  );
}
export function SearchBox({ value, onChange, label = 'Search' }: { value: string; onChange: (t: string) => void; label?: string }) {
  const c = useColors();
  return (
    <View style={[s.search, { backgroundColor: c.field }]}>
      <Icon name="find" size={17} color={c.soft} />
      <TextInput accessibilityLabel={label} placeholder={label} placeholderTextColor={c.soft} value={value} onChangeText={onChange} autoCorrect={false} autoCapitalize="none" returnKeyType="search" maxFontSizeMultiplier={1.3} style={[s.grow, { color: c.ink, fontSize: 16, padding: 0 }]} />
      {value ? <Tap accessibilityLabel="Clear" hitSlop={10} onPress={() => onChange('')}><Icon name="x" size={17} color={c.soft} /></Tap> : null}
    </View>
  );
}

// ---- Photos of people ----

const known = new Map<string, string>();
function useAvatar(fileId: string | null | undefined): string | undefined {
  const client = useClient(), [, again] = useState(0);
  useEffect(() => {
    if (!fileId || known.has(fileId)) return;
    let live = true;
    client.avatar(fileId).then((uri) => { known.set(fileId, uri); if (live) again((n) => n + 1); }, () => {});
    return () => { live = false; };
  }, [client, fileId]);
  return fileId ? known.get(fileId) : undefined;
}
export function Face({ user, size, name }: { user: string; size: number; name?: string }) {
  const shown = useChat((st) => name ?? (user === st.userId ? st.me?.display_name || 'You' : userName(st, user)));
  const uri = useAvatar(useChat((st) => (user === st.userId ? st.me?.avatar_file_id : st.users[user]?.avatar_file_id)));
  const letters = shown.split(/\s+/).filter((w) => /^\p{L}/u.test(w)).slice(0, 2).map((w) => [...w][0]!.toUpperCase()).join('');
  return (
    <View style={[s.face, { width: size, height: size, borderRadius: size / 2, backgroundColor: faceColor(user) }]}>
      {uri ? <Image source={uri} style={StyleSheet.absoluteFill} contentFit="cover" transition={120} accessible={false} />
        : letters ? <Text allowFontScaling={false} style={{ color: '#fff', fontSize: size * 0.38, fontWeight: '500' }}>{letters}</Text> : <Icon name="contacts" size={size * 0.6} color="#fff" />}
    </View>
  );
}
export function ChatFace({ chat, size }: { chat: ChatKey; size: number }) {
  const { kind, id } = chatRef(chat);
  if (kind === 'direct') return <Face user={id} size={size} />;
  return <View style={[s.face, { width: size, height: size, borderRadius: size / 2, backgroundColor: '#8896A0' }]}><Icon name="group" size={size * 0.55} color="#fff" /></View>;
}
export const useChatName = (chat: ChatKey): string => useChat((st) => chatName(st, chat));

// ---- Rows and pages ----

export function Row({ left, title, titleColor, sub, right, top, onPress, onLongPress, label }: {
  left?: ReactNode; title: string; titleColor?: string; sub?: ReactNode; right?: ReactNode; top?: ReactNode; onPress?: () => void; onLongPress?: () => void; label?: string;
}) {
  const c = useColors();
  return (
    <Pressable accessibilityRole={onPress ? 'button' : undefined} accessible={!!onPress} accessibilityLabel={label ?? (typeof sub === 'string' ? `${title}, ${sub}` : title)} disabled={!onPress && !onLongPress} onPress={onPress} onLongPress={onLongPress} style={({ pressed }) => [s.row, { backgroundColor: pressed ? c.pick : c.bg }]}>
      {left}
      <View style={[s.rowIn, { borderColor: c.line }]}>
        <View style={s.grow}>
          <View style={s.line}><Txt size={16} bold="medium" numberOfLines={1} color={titleColor} style={s.grow}>{title}</Txt>{top}</View>
          {typeof sub === 'string' ? <Txt size={14} soft numberOfLines={1} style={{ marginTop: 2 }}>{sub}</Txt> : sub}
        </View>
        {right}
      </View>
    </Pressable>
  );
}
export function Action({ icon, title, note, bad, onPress, right }: { icon: IconName; title: string; note?: string; bad?: boolean; onPress?: () => void; right?: ReactNode }) {
  const c = useColors();
  return (
    <Pressable accessible={!!onPress} accessibilityRole={onPress ? 'button' : undefined} accessibilityLabel={note ? `${title}, ${note}` : title} disabled={!onPress} onPress={onPress} style={({ pressed }) => [s.action, { backgroundColor: pressed ? c.pick : c.bg }]}>
      <Icon name={icon} color={bad ? c.end : c.soft} />
      <View style={[s.actionIn, { borderColor: c.line }]}>
        <View style={s.grow}><Txt size={16} color={bad ? c.end : undefined}>{title}</Txt>{note ? <Txt size={13.5} soft style={{ marginTop: 1 }}>{note}</Txt> : null}</View>
        {right}
      </View>
    </Pressable>
  );
}
export function Card({ title, children, pad = true }: { title?: string; children: ReactNode; pad?: boolean }) {
  const c = useColors();
  return <View style={{ marginBottom: 10 }}>{title ? <Txt size={13.5} soft bold="medium" style={{ paddingHorizontal: 18, paddingVertical: 8 }}>{title}</Txt> : null}<View style={[{ backgroundColor: c.bg }, pad && { padding: 18 }]}>{children}</View></View>;
}
export function Page({ title, children, right, close }: { title: string; children: ReactNode; right?: ReactNode; close?: boolean }) {
  const c = useColors(), top = useSafeAreaInsets().top, nav = useNavigation();
  return (
    <View style={[s.grow, { backgroundColor: c.rail }]}>
      <View style={[s.header, { paddingTop: top, height: 52 + top, backgroundColor: c.bg, borderColor: c.line }]}>
        <IconButton icon={close ? 'x' : 'back'} label={close ? 'Close' : 'Back'} onPress={() => nav.goBack()} />
        <Txt size={17} bold numberOfLines={1} style={s.grow}>{title}</Txt>
        {right}
      </View>
      {children}
    </View>
  );
}
export const Empty = ({ children }: { children: ReactNode }) => <Txt soft style={{ textAlign: 'center', padding: 32, lineHeight: 21 }}>{children}</Txt>;
export function Round({ on }: { on: boolean }) {
  const c = useColors();
  return <View style={[s.round, { borderColor: on ? c.accent : c.soft, backgroundColor: on ? c.accent : 'transparent' }]}>{on ? <Icon name="check" size={15} width={2.4} color={c.accentInk} /> : null}</View>;
}

// ---- A menu from the bottom ----

export interface Choice { icon?: IconName; title: string; bad?: boolean; onPress: () => void }
export function Sheet({ open, onClose, children }: { open: boolean; onClose: () => void; children: ReactNode }) {
  const c = useColors(), bottom = useSafeAreaInsets().bottom;
  return (
    <Modal visible={open} transparent animationType="fade" onRequestClose={onClose} statusBarTranslucent navigationBarTranslucent>
      <Pressable accessibilityLabel="Close the menu" onPress={onClose} style={[s.grow, { backgroundColor: c.shade }]} />
      <View style={{ backgroundColor: c.shade }}><View style={[s.sheet, { backgroundColor: c.bg, paddingBottom: bottom + 8 }]}>{children}</View></View>
    </Modal>
  );
}
/** iOS shows nothing new while a modal goes away, so an action waits for that. */
export const afterSheet = (f: () => void): void => { setTimeout(f, Platform.OS === 'ios' ? 350 : 50); };
export function Choices({ list, onClose }: { list: Choice[]; onClose: () => void }) {
  const c = useColors();
  return list.map((x) => (
    <Pressable key={x.title} accessibilityRole="button" accessibilityLabel={x.title} onPress={() => { onClose(); afterSheet(x.onPress); }} style={({ pressed }) => [s.choice, pressed && { backgroundColor: c.hover }]}>
      {x.icon ? <Icon name={x.icon} color={x.bad ? c.end : c.soft} /> : null}<Txt size={16} color={x.bad ? c.end : undefined}>{x.title}</Txt>
    </Pressable>
  ));
}

export const s = StyleSheet.create({
  grow: { flex: 1, minWidth: 0 },
  line: { flexDirection: 'row', alignItems: 'center', gap: 6 },
  iconButton: { width: 40, height: 40, borderRadius: 20, alignItems: 'center', justifyContent: 'center' },
  button: { minHeight: 48, borderRadius: 24, alignItems: 'center', justifyContent: 'center', paddingHorizontal: 24 },
  field: { minHeight: 48, borderWidth: 1, borderRadius: 8, paddingHorizontal: 14, paddingVertical: 10, fontSize: 16 },
  search: { flexDirection: 'row', alignItems: 'center', gap: 9, height: 38, borderRadius: 9, paddingHorizontal: 11 },
  face: { alignItems: 'center', justifyContent: 'center', overflow: 'hidden' },
  row: { flexDirection: 'row', alignItems: 'center', gap: 13, paddingLeft: 16 },
  rowIn: { flex: 1, minWidth: 0, flexDirection: 'row', alignItems: 'center', gap: 10, paddingVertical: 12, paddingRight: 16, minHeight: 68, borderBottomWidth: StyleSheet.hairlineWidth },
  action: { flexDirection: 'row', alignItems: 'center', gap: 18, paddingLeft: 20 },
  actionIn: { flex: 1, flexDirection: 'row', alignItems: 'center', gap: 10, paddingVertical: 13, paddingRight: 16, borderBottomWidth: StyleSheet.hairlineWidth },
  header: { flexDirection: 'row', alignItems: 'center', gap: 6, paddingHorizontal: 8, borderBottomWidth: StyleSheet.hairlineWidth },
  round: { width: 23, height: 23, borderRadius: 12, borderWidth: 1.6, alignItems: 'center', justifyContent: 'center' },
  sheet: { borderTopLeftRadius: 16, borderTopRightRadius: 16, paddingTop: 10 },
  choice: { flexDirection: 'row', alignItems: 'center', gap: 16, paddingHorizontal: 22, minHeight: 50 },
});
