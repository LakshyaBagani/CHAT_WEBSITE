import { useEffect, useState } from 'react';
import { ActivityIndicator, AppState, Pressable, View } from 'react-native';
import { SafeAreaProvider, useSafeAreaInsets } from 'react-native-safe-area-context';
import { DarkTheme, DefaultTheme, NavigationContainer } from '@react-navigation/native';
import { createNativeStackNavigator } from '@react-navigation/native-stack';
import { StatusBar } from 'expo-status-bar';
import * as SystemUI from 'expo-system-ui';
import { chatName, describe, firstName, isMuted, type Message } from '@chat/core';
import { ClientProvider, useChat, useClient } from '@chat/core/react';
import { client } from './platform/index.ts';
import { errorText } from './format.ts';
import { nav, showChat, type Pages } from './nav.ts';
import { prefs } from './prefs.ts';
import { playMessage } from './sound.ts';
import { CallLayer } from './screens/Call.tsx';
import { ChatPage } from './screens/Chat.tsx';
import { Home } from './screens/Home.tsx';
import { AddContact, AddMembers, EditGroup, Forward, GroupRules, Info, NewGroup } from './screens/Info.tsx';
import { Login } from './screens/Login.tsx';
import { Media, SendFiles } from './screens/Media.tsx';
import { Account, Appearance, Blocked, DeleteAccount, Devices, LinkDevice, Notifications, Profile } from './screens/Settings.tsx';
import { FirstProfile, OldPhone } from './screens/Welcome.tsx';
import { Button, ChatFace, s, Txt } from './ui/parts.tsx';
import { useColors } from './ui/theme.ts';

const Stack = createNativeStackNavigator<Pages>();

export function App() {
  const [error, setError] = useState<string | null>(null);
  const start = () => { setError(null); client.start().catch((e) => setError(errorText(e))); };
  useEffect(() => {
    if (client.store.get().phase === 'loading') start(); // a hot reload runs this again
    const seen = (state: string | null | undefined) => client.setVisible(state === 'active');
    seen(AppState.currentState);
    const on = AppState.addEventListener('change', seen);
    return () => on.remove();
  }, []);
  return (
    <SafeAreaProvider>
      <ClientProvider client={client}>
        {error ? <View style={[s.grow, { justifyContent: 'center', padding: 30, gap: 20 }]}><Txt style={{ textAlign: 'center' }}>The app could not start. {error}</Txt><Button title="Try again" onPress={start} /></View> : <Root />}
        <CallLayer />
        <Bar />
        <Messages />
      </ClientProvider>
    </SafeAreaProvider>
  );
}

/** Light letters in the status bar on dark pages, and during a call because it lies over the pages. */
const useBar = () => { const c = useColors(), call = useChat((st) => !!st.call); return call || c.dark ? 'light' : 'dark'; };
function Bar() { return <StatusBar style={useBar()} />; }

function Root() {
  const c = useColors(), bar = useBar();
  const v = useChat((st) => ({ phase: st.phase, user: st.userId, named: st.me ? !!st.me.display_name : null, transfer: st.transfer?.role === 'receiving' }));
  const [old, setOld] = useState<boolean | null>(null);
  useEffect(() => {
    if (v.phase !== 'ready') return setOld(null);
    // The login page writes this right after the login.
    const look = () => client.recall<boolean>('old_phone').then((x) => setOld(!!x), () => setOld(false));
    const t = setTimeout(look, 250);
    return () => clearTimeout(t);
  }, [v.phase, v.user]);
  useEffect(() => { void SystemUI.setBackgroundColorAsync(c.bg); }, [c.bg]);

  if (v.phase === 'signed_out') return <Login />;
  if (v.phase === 'loading' || old === null || (v.named === null && !old)) return <View style={[s.grow, { backgroundColor: c.bg, alignItems: 'center', justifyContent: 'center' }]}><ActivityIndicator color={c.accent} /></View>;
  if (old || v.transfer) return <OldPhone onDone={() => setOld(false)} />;
  if (!v.named) return <FirstProfile />;
  const base = c.dark ? DarkTheme : DefaultTheme;
  return (
    <NavigationContainer ref={nav} theme={{ ...base, colors: { ...base.colors, primary: c.accent, background: c.bg, card: c.bg, text: c.ink, border: c.line } }}>
      <Stack.Navigator screenOptions={{ headerShown: false, statusBarStyle: bar }}>
        <Stack.Screen name="Home" component={Home} />
        <Stack.Screen name="Chat" component={ChatPage} />
        <Stack.Screen name="Info" component={Info} />
        <Stack.Screen name="EditGroup" component={EditGroup} />
        <Stack.Screen name="GroupRules" component={GroupRules} />
        <Stack.Screen name="NewGroup" component={NewGroup} />
        <Stack.Screen name="AddMembers" component={AddMembers} />
        <Stack.Screen name="Profile" component={Profile} />
        <Stack.Screen name="Account" component={Account} />
        <Stack.Screen name="DeleteAccount" component={DeleteAccount} />
        <Stack.Screen name="Blocked" component={Blocked} />
        <Stack.Screen name="Notifications" component={Notifications} />
        <Stack.Screen name="Appearance" component={Appearance} />
        <Stack.Screen name="Devices" component={Devices} />
        <Stack.Screen name="LinkDevice" component={LinkDevice} />
        <Stack.Group screenOptions={{ presentation: 'fullScreenModal', animation: 'slide_from_bottom' }}>
          <Stack.Screen name="AddContact" component={AddContact} />
          <Stack.Screen name="Forward" component={Forward} />
          <Stack.Screen name="Media" component={Media} options={{ animation: 'fade', statusBarStyle: 'light' }} />
          <Stack.Screen name="SendFiles" component={SendFiles} options={{ statusBarStyle: 'light' }} />
        </Stack.Group>
      </Stack.Navigator>
    </NavigationContainer>
  );
}

/** New messages from other chats at the top, and short texts such as errors at the bottom. */
function Messages() {
  const c = useColors(), edge = useSafeAreaInsets(), app = useClient();
  const [m, setM] = useState<Message | null>(null), [text, setText] = useState<string | null>(null);
  useEffect(() => {
    app.notify = setText;
    app.onMessage = (x) => {
      const st = app.store.get();
      if (!app.isVisible || st.open === x.chat || isMuted(st.chats[x.chat]) || st.transfer?.role === 'receiving') return;
      if (!st.call) void playMessage().catch(() => {});
      if (prefs().banners) setM(x);
    };
    return () => { app.notify = () => {}; app.onMessage = () => {}; };
  }, [app]);
  useEffect(() => { if (!m) return; const t = setTimeout(() => setM(null), 4000); return () => clearTimeout(t); }, [m]);
  useEffect(() => { if (!text) return; const t = setTimeout(() => setText(null), 4500); return () => clearTimeout(t); }, [text]);
  const v = useChat((st) => (m ? { name: chatName(st, m.chat), text: `${m.chat.startsWith('group:') ? `${firstName(st, m.sender)}: ` : ''}${describe(st, m)}` } : null));
  const box = { position: 'absolute' as const, left: 10, right: 10, zIndex: 20, borderRadius: 14, shadowColor: '#000', shadowOpacity: 0.2, shadowRadius: 14, shadowOffset: { width: 0, height: 5 }, elevation: 8 };
  return (
    <>
      {m && v ? (
        <Pressable accessibilityRole="button" accessibilityLabel={`New message, ${v.name}, ${v.text}`} onPress={() => { setM(null); showChat(m.chat); }} style={[box, s.line, { top: edge.top + 4, gap: 12, padding: 11, backgroundColor: c.dark ? c.pick : c.bg }]}>
          <ChatFace chat={m.chat} size={40} /><View style={s.grow}><Txt bold numberOfLines={1}>{v.name}</Txt><Txt size={14} soft numberOfLines={2}>{v.text}</Txt></View>
        </Pressable>
      ) : null}
      {text ? <Pressable accessibilityRole="alert" onPress={() => setText(null)} style={[box, { bottom: edge.bottom + 74, padding: 14, backgroundColor: c.dark ? '#E6ECEE' : '#1C282D' }]}><Txt color={c.dark ? '#111B1F' : '#fff'}>{text}</Txt></Pressable> : null}
    </>
  );
}
