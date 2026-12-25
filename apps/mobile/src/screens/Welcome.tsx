import { useEffect, useState } from 'react';
import { ActivityIndicator, Pressable, View } from 'react-native';
import { useChat, useClient } from '@chat/core/react';
import { attempt } from '../ask.ts';
import { pickAvatar } from '../media.ts';
import { Icon } from '../ui/icons.tsx';
import { Button, Face, Field, Txt } from '../ui/parts.tsx';
import { QrCode } from '../ui/qr.tsx';
import { useColors } from '../ui/theme.ts';
import { Frame, Head } from './Login.tsx';

/** After the first login: a name and a photo. */
export function FirstProfile() {
  const client = useClient(), c = useColors(), me = useChat((st) => st.me);
  const [name, setName] = useState(''), [busy, setBusy] = useState(false);
  const photo = async () => { const p = await pickAvatar(); if (p) { setBusy(true); await attempt(() => client.setAvatar(p)); setBusy(false); } };
  const save = async () => { setBusy(true); await attempt(() => client.updateMe({ display_name: name.trim() })); setBusy(false); };
  return (
    <Frame foot={<Button title="Continue" onPress={save} busy={busy} disabled={!name.trim()} />}>
      <Head title="Your profile" text="This is what other people see." />
      <Pressable accessibilityRole="button" accessibilityLabel="Add a photo" onPress={photo} style={{ alignSelf: 'center', marginBottom: 28 }}>
        {me?.avatar_file_id ? <Face user={me.user_id} size={116} /> : <View style={{ width: 116, height: 116, borderRadius: 58, backgroundColor: c.tint, alignItems: 'center', justifyContent: 'center' }}><Icon name="camera" size={38} color={c.accent} /></View>}
      </Pressable>
      <Field label="Name" value={name} onChangeText={setName} maxLength={50} autoComplete="name" textContentType="name" returnKeyType="done" onSubmitEditing={() => { if (name.trim()) void save(); }} />
    </Frame>
  );
}

/** The number was in use on another phone: copy its chats or start without them. */
export function OldPhone({ onDone }: { onDone: () => void }) {
  const client = useClient(), c = useColors(), t = useChat((st) => st.transfer);
  const [busy, setBusy] = useState(false), [now, setNow] = useState(Date.now());
  useEffect(() => { const i = setInterval(() => setNow(Date.now()), 1000); return () => clearInterval(i); }, []);
  const offer = async () => { setBusy(true); await attempt(() => client.history.offer()); setBusy(false); };
  const done = async () => { await client.remember('old_phone', undefined); client.store.set({ transfer: null }); onDone(); };
  const skip = async () => {
    setBusy(true);
    // The old phone is logged out when a transfer is closed, so there has to be one.
    const ok = await attempt(async () => { if (!client.store.get().transfer) await client.history.offer(); await client.history.skip(); });
    setBusy(false);
    if (ok) await done();
  };
  const waiting = t?.state === 'waiting' && t.qr, late = !!t?.expires && now > t.expires;
  if (t?.state === 'finished') return <Frame foot={<Button title="Go to your chats" onPress={done} />}><Head title="Your chats are here" text="Everything was copied. Your old phone is logged out." /></Frame>;
  if (t?.state === 'running') return (
    <Frame>
      <Head title="Copying your chats" text="Keep both phones on and the app open." />
      <View style={{ alignItems: 'center', gap: 16, paddingTop: 30 }}><ActivityIndicator size="large" color={c.accent} /><Txt soft>{t.total ? `${t.done} of ${t.total} parts` : `${t.done} parts so far`}</Txt></View>
    </Frame>
  );
  return (
    <Frame foot={<>
      {!waiting || late ? <Button title={late ? 'Show a new code' : 'Copy my chats'} onPress={offer} busy={busy} /> : null}
      <Button title="Start without my old chats" plain onPress={skip} disabled={busy} />
    </>}>
      <Head title="Copy your chats?" text={waiting ? 'On your old phone, open Settings, then Account, then Move to a new phone, and scan this code.' : 'Your account is in use on another phone. You can copy its chats and files to this one. Then the old phone is logged out.'} />
      {t?.state === 'cancelled' ? <Txt color={c.end} style={{ marginBottom: 16 }}>The copy was stopped. Try again.</Txt> : null}
      {waiting && !late ? <View style={{ alignItems: 'center' }}><QrCode text={t.qr!} size={250} /></View> : null}
    </Frame>
  );
}
