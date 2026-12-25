import { useEffect, useState } from 'react';
import { FlatList, KeyboardAvoidingView, ScrollView, StyleSheet, TextInput, useWindowDimensions, View } from 'react-native';
import { useSafeAreaInsets } from 'react-native-safe-area-context';
import type { NativeStackScreenProps } from '@react-navigation/native-stack';
import { Image } from 'expo-image';
import { useVideoPlayer, VideoView } from 'expo-video';
import { userName, type Message } from '@chat/core';
import { useChat, useClient } from '@chat/core/react';
import { attempt } from '../ask.ts';
import { dayAndTime } from '../format.ts';
import { previewUri, ready, share } from '../media.ts';
import type { Pages, Picked } from '../nav.ts';
import { Icon } from '../ui/icons.tsx';
import { Empty, IconButton, Page, s, Tap, Txt } from '../ui/parts.tsx';
import { useColors } from '../ui/theme.ts';
import { useFile } from './Bubble.tsx';

/** One photo or video on the whole screen. */
export function Media({ route: { params: { chat, message } }, navigation }: NativeStackScreenProps<Pages, 'Media'>) {
  const m = useChat((st) => st.windows[chat]?.messages.find((x) => x.id === message));
  useEffect(() => { if (!m?.content?.media) navigation.goBack(); }, [m, navigation]); // deleted in the meantime
  return m?.content?.media ? <Shown m={m} back={() => navigation.goBack()} /> : <View style={[s.grow, { backgroundColor: '#000' }]} />;
}
function Shown({ m, back }: { m: Message; back: () => void }) {
  const media = m.content!.media!, edge = useSafeAreaInsets(), size = useWindowDimensions(), { uri, busy, progress, gone, load } = useFile(m, true);
  const name = useChat((st) => userName(st, m.sender));
  return (
    <View style={[s.grow, { backgroundColor: '#000' }]}>
      {media.kind === 'video' ? (uri ? <Film uri={uri} /> : <View style={[s.grow, p.middle]}><Txt color="#fff">{gone ? 'This video could not be loaded.' : `Loading${progress ? ` ${Math.round(progress * 100)}%` : '…'}`}</Txt></View>)
        : (
          <ScrollView style={s.grow} contentContainerStyle={{ flexGrow: 1 }} maximumZoomScale={4} minimumZoomScale={1} centerContent showsHorizontalScrollIndicator={false} showsVerticalScrollIndicator={false}>
            <Image source={uri ?? previewUri(media.preview)} accessibilityLabel="Photo" style={{ width: size.width, height: size.height }} contentFit="contain" />
          </ScrollView>
        )}
      <View style={[s.line, p.top, { paddingTop: edge.top }]}>
        <IconButton icon="back" label="Back" color="#fff" onPress={back} />
        <View style={s.grow}><Txt color="#fff" bold numberOfLines={1}>{name}</Txt><Txt size={12.5} color="#C8D2D6">{dayAndTime(m.at)}</Txt></View>
        {uri ? <IconButton icon="out" label="Share or save" color="#fff" onPress={() => void attempt(() => share(uri, media))} /> : null}
        {gone && !busy ? <IconButton icon="load" label="Try again" color="#fff" onPress={() => void load()} /> : null}
      </View>
      {media.caption ? <View pointerEvents="none" style={[p.foot, { paddingBottom: edge.bottom + (media.kind === 'video' ? 70 : 14) }]}><Txt color="#fff" size={16} style={{ textAlign: 'center' }}>{media.caption}</Txt></View> : null}
    </View>
  );
}
function Film({ uri }: { uri: string }) {
  const player = useVideoPlayer(uri, (v) => v.play());
  return <VideoView player={player} style={s.grow} contentFit="contain" nativeControls />;
}

/** Shows what was picked, with room for a caption, before it is sent. */
export function SendFiles({ route: { params: { chat, files, reply } }, navigation }: NativeStackScreenProps<Pages, 'SendFiles'>) {
  const c = useColors(), client = useClient(), edge = useSafeAreaInsets(), size = useWindowDimensions();
  const [list, setList] = useState(files), [at, setAt] = useState(0), [caption, setCaption] = useState(''), [busy, setBusy] = useState(false);
  const f: Picked | undefined = list[Math.min(at, list.length - 1)];
  const send = async () => {
    setBusy(true);
    const about = reply ? client.store.get().windows[chat]?.messages.find((m) => m.id === reply) : undefined;
    // The caption belongs to the first file.
    const ok = await attempt(async () => { for (const [i, x] of list.entries()) await client.sendFile(chat, await ready(x, i ? '' : caption.trim()), i ? undefined : about); });
    setBusy(false);
    if (ok) navigation.goBack();
  };
  if (!f) return <Page title="Send" close><Empty>Nothing is picked.</Empty></Page>;
  return (
    <KeyboardAvoidingView behavior="padding" style={[s.grow, { backgroundColor: '#0E171B' }]}>
      <View style={{ paddingTop: edge.top, flexDirection: 'row', justifyContent: 'space-between', paddingHorizontal: 8 }}>
        <IconButton icon="x" label="Cancel" color="#fff" onPress={() => navigation.goBack()} />
        {list.length > 1 ? <IconButton icon="del" label="Remove this one" color="#fff" onPress={() => { setList(list.filter((x) => x !== f)); setAt(0); }} /> : null}
      </View>
      <View style={[s.grow, p.middle]}>{f.kind === 'photo' ? <Image key={f.uri} source={f.uri} style={{ width: size.width, height: '100%' }} contentFit="contain" /> : <View style={{ width: size.width, flex: 1 }}><Film key={f.uri} uri={f.uri} /></View>}</View>
      {list.length > 1 ? <FlatList horizontal style={{ flexGrow: 0 }} contentContainerStyle={{ gap: 6, padding: 10 }} data={list} keyExtractor={(x) => x.uri} renderItem={({ item, index }) => <Tap accessibilityLabel={`Show ${index + 1}`} onPress={() => setAt(index)} style={{ borderWidth: 2, borderColor: item === f ? '#46B5BE' : 'transparent', borderRadius: 8, overflow: 'hidden' }}>{item.kind === 'photo' ? <Image source={item.uri} style={{ width: 50, height: 50 }} /> : <View style={[p.middle, { width: 50, height: 50, backgroundColor: '#26343A' }]}><Icon name="video" color="#fff" /></View>}</Tap>} /> : null}
      <View style={{ flexDirection: 'row', alignItems: 'flex-end', gap: 8, padding: 10, paddingBottom: Math.max(edge.bottom, 10) }}>
        <TextInput accessibilityLabel="Caption" placeholder="Add a caption" placeholderTextColor="#A7B6BC" value={caption} onChangeText={setCaption} multiline maxLength={1024} style={{ flex: 1, minHeight: 44, maxHeight: 120, borderRadius: 22, backgroundColor: '#26343A', color: '#fff', fontSize: 16, paddingHorizontal: 16, paddingTop: 12, paddingBottom: 12 }} />
        <Tap accessibilityLabel="Send" disabled={busy} onPress={() => void send()} style={[p.middle, { width: 46, height: 46, borderRadius: 23, backgroundColor: c.accent }]}><Icon name="send" color={c.accentInk} /></Tap>
      </View>
    </KeyboardAvoidingView>
  );
}
const p = StyleSheet.create({
  middle: { alignItems: 'center', justifyContent: 'center' },
  top: { position: 'absolute', left: 0, right: 0, top: 0, paddingHorizontal: 8, paddingBottom: 8, backgroundColor: 'rgba(0,0,0,.45)' },
  foot: { position: 'absolute', left: 0, right: 0, bottom: 0, padding: 16, backgroundColor: 'rgba(0,0,0,.45)' },
});
