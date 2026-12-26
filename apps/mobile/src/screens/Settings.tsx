import { useEffect, useState } from 'react';
import { ScrollView, Switch, View } from 'react-native';
import { useIsFocused, useNavigation } from '@react-navigation/native';
import { CameraView, useCameraPermissions } from 'expo-camera';
import { useSafeAreaInsets } from 'react-native-safe-area-context';
import { useChat, useClient } from '@chat/core/react';
import { ApiError } from '@chat/core';
import type { NativeStackScreenProps } from '@react-navigation/native-stack';
import { ask, attempt } from '../ask.ts';
import { dayAndTime, errorText, showNumber } from '../format.ts';
import { pickAvatar } from '../media.ts';
import type { Pages } from '../nav.ts';
import { setPrefs, usePrefs, type Prefs } from '../prefs.ts';
import { Icon } from '../ui/icons.tsx';
import { Action, Button, Card, Empty, Face, Field, Page, Round, Row, s, Tap, Txt } from '../ui/parts.tsx';
import { useColors } from '../ui/theme.ts';
import { ContactRow } from '../ui/rows.tsx';

const themes: Record<Prefs['theme'], string> = { system: 'Same as the phone', light: 'Light', dark: 'Dark' };

export function Settings() {
  const c = useColors(), nav = useNavigation(), client = useClient(), { theme } = usePrefs();
  const me = useChat((st) => st.me);
  return (
    <ScrollView>
      <Txt accessibilityRole="header" size={29} style={{ fontWeight: '700', letterSpacing: -0.4, paddingHorizontal: 16, paddingTop: 10, paddingBottom: 12 }}>Settings</Txt>
      {me ? (
        <Tap accessibilityLabel="Edit profile" onPress={() => nav.navigate('Profile')} style={[s.line, { gap: 14, paddingHorizontal: 16, paddingBottom: 18, borderBottomWidth: 8, borderColor: c.rail }]}>
          <Face user={me.user_id} size={64} />
          <View style={s.grow}><Txt size={18} bold numberOfLines={1}>{me.display_name}</Txt><Txt soft numberOfLines={1} style={{ marginTop: 2 }}>{me.about || showNumber(me.phone)}</Txt></View>
          <Icon name="next" color={c.soft} />
        </Tap>
      ) : null}
      <Action icon="contacts" title="Account" note="Phone number, new phone, delete account" onPress={() => nav.navigate('Account')} />
      <Action icon="lock" title="Privacy" note="Blocked contacts" onPress={() => nav.navigate('Blocked')} />
      <Action icon="bell" title="Notifications" note="Message and call sounds" onPress={() => nav.navigate('Notifications')} />
      <Action icon="lap" title="Linked devices" note="Use the app in a browser" onPress={() => nav.navigate('Devices')} />
      <Action icon="theme" title="Appearance" note={themes[theme]} onPress={() => nav.navigate('Appearance')} />
      <Action icon="out" title="Log out" note="Your chats stay on this phone" bad onPress={() => ask('Log out?', 'You stop getting messages on this phone. Linked browsers are not logged out.', 'Log out', () => void attempt(() => client.logOut()))} />
    </ScrollView>
  );
}

export function Profile() {
  const client = useClient(), nav = useNavigation(), me = useChat((st) => st.me)!, [name, setName] = useState(me.display_name), [about, setAbout] = useState(me.about), [busy, setBusy] = useState(false);
  const run = async (f: () => Promise<unknown>) => { setBusy(true); const ok = await attempt(f); setBusy(false); return ok; };
  const changed = name.trim() !== me.display_name || about.trim() !== me.about;
  return (
    <Page title="Profile">
      <ScrollView keyboardShouldPersistTaps="handled" automaticallyAdjustKeyboardInsets>
        <Card>
          <View style={{ alignItems: 'center', gap: 6, marginBottom: 20 }}>
            <Face user={me.user_id} size={120} />
            <View style={{ flexDirection: 'row' }}>
              <Button title={me.avatar_file_id ? 'Change photo' : 'Add a photo'} plain disabled={busy} onPress={async () => { const p = await pickAvatar(); if (p) await run(() => client.setAvatar(p)); }} />
              {me.avatar_file_id ? <Button title="Remove" plain bad disabled={busy} onPress={() => void run(() => client.setAvatar(null))} /> : null}
            </View>
          </View>
          <View style={{ gap: 16 }}>
            <Field label="Name" value={name} onChangeText={setName} maxLength={50} />
            <Field label="About" value={about} onChangeText={setAbout} maxLength={140} multiline placeholder="A few words about you" />
            <Button title="Save" busy={busy} disabled={!changed || !name.trim()} onPress={async () => { if (await run(() => client.updateMe({ display_name: name.trim(), about: about.trim() }))) nav.goBack(); }} />
          </View>
        </Card>
      </ScrollView>
    </Page>
  );
}

export function Account() {
  const nav = useNavigation(), phone = useChat((st) => st.me?.phone ?? '');
  return (
    <Page title="Account">
      <Card pad={false}><Action icon="calls" title={showNumber(phone)} note="Your phone number" /></Card>
      <Card pad={false}>
        <Action icon="phone" title="Move to a new phone" note="Copy your chats and files" onPress={() => nav.navigate('LinkDevice', { newPhone: true })} />
        <Action icon="del" title="Delete account" bad onPress={() => nav.navigate('DeleteAccount')} />
      </Card>
    </Page>
  );
}
export function DeleteAccount() {
  const client = useClient(), phone = useChat((st) => st.me?.phone ?? '');
  const [challenge, setChallenge] = useState<string | null>(null), [code, setCode] = useState(''), [busy, setBusy] = useState(false);
  const run = async (f: () => Promise<unknown>) => { setBusy(true); await attempt(f); setBusy(false); };
  return (
    <Page title="Delete account">
      <ScrollView keyboardShouldPersistTaps="handled">
        <Card>
          <View style={{ gap: 16 }}>
            <Txt style={{ lineHeight: 22 }}>Your profile, your groups and the chats on this phone are deleted. You are logged out on all devices. This cannot be undone.</Txt>
            {challenge ? <>
              <Field label={`Code sent to ${showNumber(phone)}`} value={code} onChangeText={(t) => setCode(t.replace(/\D/g, '').slice(0, 6))} keyboardType="number-pad" textContentType="oneTimeCode" />
              <Button title="Delete my account" bad busy={busy} disabled={code.length < 6} onPress={() => void run(() => client.deleteAccount(challenge, code))} />
            </> : <Button title="Send me a code" busy={busy} onPress={() => void run(async () => { const a = await client.requestDeleteCode(); setChallenge(a.challenge_id); setCode(a.demo_code ?? ''); })} />}
          </View>
        </Card>
      </ScrollView>
    </Page>
  );
}

export function Blocked() {
  const c = useColors(), client = useClient(), ids = useChat((st) => Object.keys(st.blocked));
  return (
    <Page title="Blocked contacts">
      <ScrollView>
        {ids.map((id) => <ContactRow key={id} user={id} right={<Tap accessibilityLabel="Unblock" onPress={() => void attempt(() => client.block(id, false))} hitSlop={8}><Txt color={c.accent} bold="medium">Unblock</Txt></Tap>} />)}
        <Empty>{ids.length ? 'They cannot message or call you.' : 'You have not blocked anyone. You can block someone from their contact info.'}</Empty>
      </ScrollView>
    </Page>
  );
}
export function Notifications() {
  const c = useColors(), p = usePrefs();
  const line = (icon: 'bell' | 'calls' | 'chats', title: string, note: string, key: 'messageSounds' | 'callSounds' | 'banners') => (
    <Action icon={icon} title={title} note={note} right={<Switch accessibilityLabel={title} value={p[key]} onValueChange={(on) => setPrefs({ [key]: on })} trackColor={{ true: c.accent }} />} />
  );
  return (
    <Page title="Notifications">
      <Card pad={false}>
        {line('chats', 'Message banners', 'Show new messages from other chats at the top', 'banners')}
        {line('bell', 'Message sounds', 'Play a sound for a new message', 'messageSounds')}
        {line('calls', 'Call sounds', 'Ring for an incoming call', 'callSounds')}
      </Card>
      <Txt size={13.5} soft style={{ paddingHorizontal: 20, lineHeight: 19 }}>You can mute a single chat from its info page.</Txt>
    </Page>
  );
}
export function Appearance() {
  const { theme } = usePrefs();
  return <Page title="Appearance"><Card pad={false}>{(Object.keys(themes) as Prefs['theme'][]).map((k) => <Row key={k} title={themes[k]} right={<Round on={theme === k} />} onPress={() => setPrefs({ theme: k })} />)}</Card></Page>;
}

export function Devices() {
  const c = useColors(), client = useClient(), nav = useNavigation(), devices = useChat((st) => st.devices);
  useEffect(() => { void attempt(() => client.loadDevices()); }, [client]);
  const websites = (devices ?? []).filter((d) => d.kind === 'web');
  return (
    <Page title="Linked devices">
      <ScrollView>
        <Card>
          <Txt style={{ lineHeight: 22, marginBottom: 16 }}>Open the website on your computer, then link it with this phone. You can link up to 3 browsers.</Txt>
          <Button title="Link a device" onPress={() => nav.navigate('LinkDevice', {})} disabled={websites.length >= 3} />
        </Card>
        {websites.length ? (
          <Card title={`${websites.length} of 3 in use`} pad={false}>
            {websites.map((d) => (
              <Row key={d.device_id} left={<Icon name="lap" size={26} color={c.soft} />} title={d.name} sub={`Last active ${dayAndTime(d.last_active_at_ms)}`}
                right={<Tap accessibilityLabel={`Log out ${d.name}`} hitSlop={8} onPress={() => ask(`Log out ${d.name}?`, 'The chats in this browser are deleted. They stay on your phone.', 'Log out', () => void attempt(() => client.removeDevice(d.device_id)))}><Txt color={c.end} bold="medium">Log out</Txt></Tap>} />
            ))}
          </Card>
        ) : devices ? <Empty>No linked devices.</Empty> : null}
      </ScrollView>
    </Page>
  );
}

/** Links a website by its QR code or its typed code, or sends the chats to a new phone. */
export function LinkDevice({ navigation, route }: NativeStackScreenProps<Pages, 'LinkDevice'>) {
  const c = useColors(), client = useClient(), focused = useIsFocused(), bottom = useSafeAreaInsets().bottom, { newPhone } = route.params;
  const [allowed, request] = useCameraPermissions(), [typing, setTyping] = useState(false), [code, setCode] = useState(''), [busy, setBusy] = useState(false), [error, setError] = useState<string | null>(null);
  useEffect(() => { if (allowed && !allowed.granted && allowed.canAskAgain) void request(); }, [allowed, request]);
  const use = async (value: string) => {
    if (busy || error) return;
    setBusy(true);
    try {
      if (newPhone) { void client.history.claim(value).catch((e) => client.notify(errorText(e))); navigation.popToTop(); return; }
      await client.approveLink(value);
      client.notify('The device is linked. Your chats are being copied to it.');
      navigation.goBack();
    } catch (e) {
      setError(e instanceof ApiError && e.code === 'code_expired' ? 'This code is not right or too old. Use the one that the website shows now.' : errorText(e));
      setBusy(false);
    }
  };
  const input = (t: string) => { const v = t.toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 8); setError(null); setCode(v.length > 4 ? `${v.slice(0, 4)}-${v.slice(4)}` : v); };
  const camera = allowed?.granted && focused && !typing;
  return (
    <Page title={newPhone ? 'Move to a new phone' : 'Link a device'}>
      <ScrollView keyboardShouldPersistTaps="handled" contentContainerStyle={{ flexGrow: 1, paddingBottom: bottom + 16 }}>
        <Card><Txt style={{ lineHeight: 22 }}>{newPhone ? 'Log in on your new phone with the same number and choose Copy my chats. Then scan the code that it shows.' : 'Open the website on your computer and scan the code that it shows.'}</Txt></Card>
        {typing ? (
          <Card><View style={{ gap: 16 }}>
            <Field label="Code from the website" value={code} onChangeText={input} error={error} autoFocus autoCapitalize="characters" autoCorrect={false} autoComplete="off" placeholder="ABCD-EFGH" style={{ fontSize: 24, letterSpacing: 3, textAlign: 'center', height: 58 }} />
            <Button title="Link" busy={busy} disabled={code.length < 9} onPress={() => void use(code)} />
          </View></Card>
        ) : (
          <View style={{ margin: 18, borderRadius: 14, overflow: 'hidden', aspectRatio: 1, backgroundColor: '#0E171B', alignItems: 'center', justifyContent: 'center' }}>
            {camera ? <CameraView style={{ position: 'absolute', inset: 0 }} barcodeScannerSettings={{ barcodeTypes: ['qr'] }} onBarcodeScanned={({ data }) => void use(data)} /> : <Txt color="#A7B6BC" style={{ textAlign: 'center', padding: 24 }}>Allow the camera in your settings to scan the code.</Txt>}
            {camera ? <Icon name="scan" size={230} width={0.5} color="#fff" /> : null}
          </View>
        )}
        {error && !typing ? <View style={{ paddingHorizontal: 20, gap: 4 }}><Txt color={c.end} style={{ textAlign: 'center' }}>{error}</Txt><Button title="Scan again" plain onPress={() => setError(null)} /></View> : null}
        {newPhone ? null : <Button title={typing ? 'Scan the code' : 'Type the code instead'} plain onPress={() => { setTyping(!typing); setError(null); }} />}
      </ScrollView>
    </Page>
  );
}
