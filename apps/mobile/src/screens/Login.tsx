import { useEffect, useRef, useState, type ComponentRef, type ReactNode } from 'react';
import { KeyboardAvoidingView, Pressable, ScrollView, StyleSheet, TextInput, View } from 'react-native';
import { useSafeAreaInsets } from 'react-native-safe-area-context';
import * as Device from 'expo-device';
import { ApiError } from '@chat/core';
import { useChat, useClient } from '@chat/core/react';
import { demoNumber, errorText, homePrefix, showNumber, toNumber, whileTyping } from '../format.ts';
import { Icon } from '../ui/icons.tsx';
import { Button, Field, IconButton, Tap, Txt } from '../ui/parts.tsx';
import { useColors } from '../ui/theme.ts';

export function Frame({ children, foot }: { children: ReactNode; foot?: ReactNode }) {
  const c = useColors(), edge = useSafeAreaInsets();
  return (
    <KeyboardAvoidingView behavior="padding" style={{ flex: 1, backgroundColor: c.bg }}>
      <ScrollView keyboardShouldPersistTaps="handled" contentContainerStyle={{ flexGrow: 1, paddingTop: edge.top + 44, paddingHorizontal: 26, paddingBottom: 20 }}>{children}</ScrollView>
      {foot ? <View style={{ paddingHorizontal: 26, paddingBottom: Math.max(edge.bottom, 16), gap: 6 }}>{foot}</View> : null}
    </KeyboardAvoidingView>
  );
}
export function Logo() {
  const c = useColors();
  return <View style={[s.logo, { backgroundColor: c.accent }]}><Icon name="chats" size={31} color={c.accentInk} /></View>;
}
export const Head = ({ title, text }: { title: string; text?: string }) => <View style={{ gap: 8, marginBottom: 26 }}><Txt accessibilityRole="header" size={25} style={{ fontWeight: '700', letterSpacing: -0.3 }}>{title}</Txt>{text ? <Txt soft size={16} style={{ lineHeight: 23 }}>{text}</Txt> : null}</View>;

const reasons: Record<string, string> = {
  removed: 'This phone was removed from your account.', account_deleted: 'Your account was deleted.', expired: 'Please log in again.', logged_out: 'You were logged out. Your account may be in use on another phone.',
};
const hasDemo = process.env.EXPO_PUBLIC_DEMO === '1';
const waitText = (e: unknown): string => {
  if (!(e instanceof ApiError) || !e.retryAfterMs || !['otp_limit', 'wait'].includes(e.code)) return errorText(e);
  const s = Math.ceil(e.retryAfterMs / 1000);
  return `Too many tries. Try again in ${s < 90 ? `${s} seconds` : `${Math.ceil(s / 60)} minutes`}.`;
};

export function Login() {
  const client = useClient(), c = useColors();
  const ended = useChat((st) => st.ended);
  const [phone, setPhone] = useState(homePrefix), [challenge, setChallenge] = useState<string | null>(null), [code, setCode] = useState('');
  const [error, setError] = useState<string | null>(null), [busy, setBusy] = useState(false), [wait, setWait] = useState(0), [demo, setDemo] = useState(false);
  const box = useRef<ComponentRef<typeof TextInput>>(null);
  const number = toNumber(phone);

  useEffect(() => {
    if (!wait) return;
    const t = setTimeout(() => setWait(wait - 1), 1000);
    return () => clearTimeout(t);
  }, [wait]);

  const ask = async (to = number) => {
    if (!to) return setError('This does not look like a phone number.');
    setBusy(true); setError(null);
    try { const a = await client.requestCode(to); setChallenge(a.challenge); setCode(a.demoCode ?? ''); setDemo(!!a.demoCode); setWait(30); } catch (e) { setError(waitText(e)); } finally { setBusy(false); }
  };
  const tryDemo = () => { const n = demoNumber(); setPhone(whileTyping(n)); void ask(n); };
  const check = async (value: string) => {
    if (!challenge || busy) return;
    setBusy(true); setError(null);
    try {
      // The old phone stays logged in until the user says what happens with its chats.
      const a = await client.verifyCode(challenge, value, Device.deviceName ?? Device.modelName ?? 'Phone', true);
      if (a.old_phone) await client.remember('old_phone', true);
    } catch (e) {
      setCode('');
      if (e instanceof ApiError && e.code === 'wrong_code') setError(e.details.tries_left ? `That code is not right. ${e.details.tries_left} tries left.` : 'That code is not right.');
      else if (e instanceof ApiError && e.code === 'expired') { setError('This code is too old. Ask for a new one.'); setWait(0); } else setError(waitText(e));
      setBusy(false);
    }
  };

  if (!challenge) return (
    <Frame foot={<>
      <Button title="Continue" onPress={() => void ask()} busy={busy} disabled={!number} />
      {hasDemo ? <Tap disabled={busy} onPress={tryDemo} style={{ alignItems: 'center', paddingVertical: 10 }}><Txt color={c.accent} bold="medium">Try the demo without a phone number</Txt></Tap> : null}
    </>}>
      <Logo />
      <Head title="Enter your phone number" text="We will send you a code by SMS." />
      {ended ? <View style={[s.note, { backgroundColor: c.tint }]}><Txt>{reasons[ended] ?? 'You were logged out.'}</Txt></View> : null}
      <Field label="Phone number" value={phone} onChangeText={(t) => { setError(null); setPhone(whileTyping(t)); }} error={error} keyboardType="phone-pad" textContentType="telephoneNumber" autoComplete="tel" autoFocus style={{ fontSize: 20, height: 54 }} />
    </Frame>
  );
  return (
    <Frame foot={<Button title="Continue" onPress={() => check(code)} busy={busy} disabled={code.length < 6} />}>
      <IconButton icon="back" label="Back" onPress={() => { setChallenge(null); setError(null); }} style={{ marginLeft: -12, marginBottom: 10 }} />
      <Head title="Verify your number" text={demo ? `${showNumber(number ?? phone)} is a demo number, so no SMS is sent. Your code is filled in. Others can use this number too, so do not write anything private.` : `Enter the 6-digit code sent to\n${showNumber(number ?? phone)}`} />
      <Pressable accessible={false} onPress={() => box.current?.focus()} style={s.code}>
        {Array.from({ length: 6 }, (_, i) => (
          <View key={i} style={[s.digit, { backgroundColor: c.field, borderColor: error ? c.end : i === Math.min(code.length, 5) ? c.accent : c.line }]}><Txt size={23} bold="medium" allowFontScaling={false}>{code[i] ?? ''}</Txt></View>
        ))}
        <TextInput ref={box} accessibilityLabel="Code" value={code} onChangeText={(t) => { const v = t.replace(/\D/g, '').slice(0, 6); setCode(v); setError(null); if (v.length === 6) void check(v); }}
          keyboardType="number-pad" textContentType="oneTimeCode" autoComplete="sms-otp" autoFocus caretHidden style={s.hidden} />
      </Pressable>
      {error ? <Txt color={c.end} style={{ marginBottom: 14 }}>{error}</Txt> : null}
      <Tap disabled={wait > 0 || busy} onPress={() => void ask()} style={{ alignSelf: 'flex-start', paddingVertical: 8 }}><Txt color={c.accent} bold="medium">{wait > 0 ? `Send a new code in ${wait} s` : 'Send a new code'}</Txt></Tap>
    </Frame>
  );
}

const s = StyleSheet.create({
  logo: { width: 60, height: 60, borderRadius: 16, alignItems: 'center', justifyContent: 'center', marginBottom: 28 },
  note: { borderRadius: 8, padding: 13, marginBottom: 20 },
  code: { flexDirection: 'row', gap: 8, marginBottom: 18 },
  digit: { flex: 1, height: 54, borderRadius: 8, borderWidth: 1.2, alignItems: 'center', justifyContent: 'center' },
  hidden: { position: 'absolute', left: 0, right: 0, top: 0, bottom: 0, opacity: 0.011, fontSize: 1 },
});
