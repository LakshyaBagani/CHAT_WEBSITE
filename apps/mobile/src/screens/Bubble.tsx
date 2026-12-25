import { useEffect, useMemo, useState } from 'react';
import { ActivityIndicator, Linking, Platform, Pressable, StyleSheet, View } from 'react-native';
import { Image } from 'expo-image';
import { useNavigation } from '@react-navigation/native';
import { useAudioPlayer, useAudioPlayerStatus } from 'expo-audio';
import { clock, tickOf, userName, type ChatKey, type MediaContent, type Message } from '@chat/core';
import { useChat, useClient } from '@chat/core/react';
import { attempt } from '../ask.ts';
import { sizeOf, timeOf } from '../format.ts';
import { previewUri, share } from '../media.ts';
import { forPlaying } from '../sound.ts';
import { Icon } from '../ui/icons.tsx';
import { Face, s, Tap, Txt } from '../ui/parts.tsx';
import { nameColor, useColors } from '../ui/theme.ts';
import { State } from '../ui/rows.tsx';

const picture = 262;

/** A file of a message: where it is on this phone, or how to get it. */
export function useFile(m: Message, now: boolean) {
  const client = useClient(), id = m.content!.media!.file_id, [uri, setUri] = useState<string | null>(null), [busy, setBusy] = useState(false), [gone, setGone] = useState(false);
  const progress = useChat((st) => st.progress[m.id]);
  const load = async (): Promise<string | null> => {
    setBusy(true); setGone(false);
    try { const u = await client.file(m); setUri(u); return u; } catch (e) { setGone(true); if (!now) throw e; return null; } finally { setBusy(false); }
  };
  useEffect(() => {
    let live = true;
    void client.hasFile(m).then((u) => { if (!live) return; setUri(u); if (!u && now && !m.status) void load(); });
    return () => { live = false; };
  }, [id]);
  return { uri, busy: busy || m.status === 'uploading', progress, gone, load };
}

export function Quote({ chat, sender, text, title, onPress, onHold }: { chat: ChatKey; sender: string; text: string; title?: string; onPress?: () => void; onHold?: () => void }) {
  const c = useColors(), name = useChat((st) => userName(st, sender)), color = chat.startsWith('group:') && !title ? nameColor(c, sender) : c.accent;
  return (
    <Pressable accessibilityRole={onPress ? 'button' : undefined} disabled={!onPress} onPress={onPress} onLongPress={onHold} delayLongPress={280} style={[p.quote, { borderColor: color, backgroundColor: c.quote }]}>
      <Txt size={13} bold color={color} numberOfLines={1}>{title ?? name}</Txt><Txt size={13.5} soft numberOfLines={2}>{text}</Txt>
    </Pressable>
  );
}

export function Bubble({ m, first, group, onChoose, onJump }: { m: Message; first: boolean; group: boolean; onChoose: (m: Message) => void; onJump: (id: string) => void }) {
  const c = useColors();
  const v = useChat((st) => ({ mine: m.sender === st.userId, name: group && m.sender !== st.userId ? userName(st, m.sender) : '', tick: m.sender === st.userId && !m.deleted ? tickOf(st, m) : null, isMe: st.userId }));
  const { content: x } = m, media = x?.media, visual = media?.kind === 'photo' || media?.kind === 'video' || !!x?.gif, text = x?.text?.text ?? media?.caption;
  const reactions = useMemo(() => {
    const n = new Map<string, number>();
    for (const r of Object.values(m.reactions ?? {})) if (r.emoji) n.set(r.emoji, (n.get(r.emoji) ?? 0) + 1);
    return [...n];
  }, [m.reactions]);
  const meta = (over: boolean) => (
    <View style={[s.line, { gap: 3 }, over && p.over]}>
      {m.edited && !m.deleted ? <Txt size={11} color={over ? '#fff' : c.soft} maxFontSizeMultiplier={1.2}>Edited</Txt> : null}
      <Txt size={11} color={over ? '#fff' : c.soft} maxFontSizeMultiplier={1.2}>{timeOf(m.at)}</Txt>
      {v.tick ? <State tick={v.tick} over={over} /> : null}
    </View>
  );
  const back = v.mine ? c.out : c.in;
  // The time stands on the last line of the text when there is room: the same words, invisible, keep its place.
  const room = `\u00A0\u00A0\u00A0${m.edited && !m.deleted ? 'Edited\u00A0\u00A0' : ''}${timeOf(m.at).replace(/\s/g, '\u00A0')}${v.mine ? '\u00A0MM' : ''}`;
  return (
    <View style={{ flexDirection: 'row', gap: 6, marginTop: first ? 9 : 2, justifyContent: v.mine ? 'flex-end' : 'flex-start' }}>
      {group && !v.mine ? <View style={{ width: 26 }}>{first ? <Face user={m.sender} size={26} /> : null}</View> : null}
      <View style={{ maxWidth: '82%', alignItems: v.mine ? 'flex-end' : 'flex-start' }}>
        <Pressable onLongPress={m.deleted ? undefined : () => onChoose(m)} onPress={v.tick === 'failed' ? () => onChoose(m) : undefined} delayLongPress={280}
          accessible={!media || !!m.deleted} accessibilityLabel={media && !m.deleted ? undefined : `${v.mine ? 'You' : v.name || ''} ${m.deleted ? 'Deleted message' : text ?? 'GIF'}, ${timeOf(m.at)}${v.tick ? `, ${v.tick}` : ''}`.trim()} accessibilityActions={[{ name: 'longpress', label: 'More' }]} onAccessibilityAction={() => { if (!m.deleted) onChoose(m); }}
          style={({ pressed }) => [p.bubble, { backgroundColor: back, opacity: pressed ? 0.85 : 1 }, !c.dark && p.lift, first && (v.mine ? { borderTopRightRadius: 0 } : { borderTopLeftRadius: 0 }), visual && !m.deleted && { padding: 4 }]}>
          {v.name && first ? <Txt size={13} bold color={nameColor(c, m.sender)} numberOfLines={1} style={visual ? { paddingHorizontal: 5, paddingVertical: 3 } : { marginBottom: 1 }}>{v.name}</Txt> : null}
          {x?.forwarded && !m.deleted ? <View style={[s.line, { gap: 4, marginBottom: 2 }, visual && { paddingHorizontal: 5 }]}><Icon name="forward" size={13} color={c.soft} /><Txt size={12.5} soft style={{ fontStyle: 'italic' }}>Forwarded</Txt></View> : null}
          {x?.reply_to && !m.deleted ? <Quote chat={m.chat} sender={x.reply_to.sender_id} text={x.reply_to.snippet} onPress={() => onJump(x.reply_to!.message_id)} onHold={() => onChoose(m)} /> : null}
          {m.deleted ? <Txt size={15} soft style={{ fontStyle: 'italic' }}>{m.deleted === 'admin' ? 'Deleted by admin' : v.mine ? 'You deleted this message' : 'This message was deleted'}<Txt size={11} color={unseen}>{room}</Txt></Txt>
            : media?.kind === 'photo' || media?.kind === 'video' ? <Visual m={m} media={media} onHold={() => onChoose(m)} />
              : media?.kind === 'voice' ? <Voice m={m} media={media} /> : media ? <Document m={m} media={media} onHold={() => onChoose(m)} /> : x?.gif ? <Image source={x.gif.url} style={[fit(x.gif.width, x.gif.height), { borderRadius: 6 }]} accessibilityLabel="GIF" /> : null}
          {text && !m.deleted ? <View style={visual ? { paddingHorizontal: 5, paddingTop: 5, paddingBottom: 2, maxWidth: picture } : media ? { paddingTop: 5 } : undefined}><Body text={text} mentions={x?.mentions} room={room} /></View> : null}
          <View style={visual && !text && !m.deleted ? p.corner : text || m.deleted ? [p.time, visual && { right: 8, bottom: 5 }] : { alignSelf: 'flex-end', marginTop: 2 }}>{meta(visual && !text && !m.deleted)}</View>
        </Pressable>
        {reactions.length && !m.deleted ? (
          <Tap accessibilityLabel={`Reactions: ${reactions.map(([e, n]) => `${n} ${e}`).join(', ')}`} onPress={() => onChoose(m)} style={[p.reactions, { backgroundColor: c.in, borderColor: c.line }]}>
            {reactions.map(([e]) => <Txt key={e} size={13.5} allowFontScaling={false}>{e}</Txt>)}{Object.values(m.reactions!).filter((r) => r.emoji).length > 1 ? <Txt size={12} soft>{Object.values(m.reactions!).filter((r) => r.emoji).length}</Txt> : null}
          </Tap>
        ) : null}
        {v.tick === 'failed' ? <Txt size={12.5} color={c.end} style={{ marginTop: 3 }}>Not sent. Tap for more.</Txt> : null}
      </View>
    </View>
  );
}

const unseen = '#80808001'; // Android draws letters inside a text that are fully transparent

/** Text with its links and the names of mentioned people. */
function Body({ text, mentions, room }: { text: string; mentions?: string[]; room: string }) {
  const c = useColors();
  const names = useChat((st) => (mentions ?? []).map((u) => (u === st.userId ? st.me?.display_name : st.users[u]?.display_name) ?? '').filter(Boolean));
  const parts = useMemo(() => {
    const safe = names.map((n) => `@${n.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}`).sort((a, b) => b.length - a.length);
    return text.split(new RegExp(`(${['https?://[^\\s]+[^\\s.,;:!?)\\]}\'"]', ...safe].join('|')})`, 'g'));
  }, [text, names]);
  const big = /^\p{Extended_Pictographic}[\p{Extended_Pictographic}\p{Emoji_Component}]{0,8}$/u.test(text) && [...text].length <= 6;
  return (
    <Txt size={big ? 34 : 15.5} accessibilityLabel={text} style={big ? undefined : { lineHeight: 21 }}>
      {parts.map((t, i) => (i % 2 ? <Txt key={i} size={15.5} color={c.read} bold={t.startsWith('@') ? 'medium' : undefined} style={t.startsWith('@') ? undefined : { textDecorationLine: 'underline' }} onPress={t.startsWith('@') ? undefined : () => void Linking.openURL(t)}>{t}</Txt> : t))}
      <Txt size={11} color={unseen} maxFontSizeMultiplier={1.2}>{room}</Txt>
    </Txt>
  );
}

const fit = (w: number, h: number) => { const r = Math.min(Math.max((w || 4) / (h || 3), 0.66), 1.9); return { width: picture, height: Math.round(picture / r) }; };
function Visual({ m, media, onHold }: { m: Message; media: MediaContent; onHold: () => void }) {
  const nav = useNavigation(), { uri, busy, progress, gone, load } = useFile(m, media.kind === 'photo'), photo = media.kind === 'photo';
  const press = () => { if (uri || !photo) nav.navigate('Media', { chat: m.chat, message: m.id }); else if (!busy) void attempt(load); };
  return (
    <Pressable accessibilityRole="button" accessibilityLabel={photo ? 'Photo' : `Video, ${clock(media.duration_ms / 1000)}`} onPress={press} onLongPress={onHold} delayLongPress={280} style={[fit(media.width, media.height), { borderRadius: 6, overflow: 'hidden', backgroundColor: '#8896A0' }]}>
      {media.preview ? <Image source={previewUri(media.preview)} blurRadius={Platform.OS === 'ios' ? 6 : 3} style={StyleSheet.absoluteFill} contentFit="cover" accessible={false} /> : null}
      {photo && uri ? <Image source={uri} style={StyleSheet.absoluteFill} contentFit="cover" transition={150} recyclingKey={media.file_id} accessible={false} /> : null}
      {busy || gone || !photo ? <View style={[StyleSheet.absoluteFill, { alignItems: 'center', justifyContent: 'center' }]}><View style={p.disc}>{busy ? <Progress part={progress} /> : <Icon name={gone ? 'load' : 'play'} size={26} color="#fff" />}</View></View> : null}
      {!photo ? <View style={[p.over, { position: 'absolute', left: 6, bottom: 6 }]}><Txt size={11} color="#fff">{clock(media.duration_ms / 1000)}</Txt></View> : null}
    </Pressable>
  );
}
function Progress({ part, color = '#fff' }: { part?: number; color?: string }) { return part ? <Txt size={13} bold color={color} allowFontScaling={false}>{Math.round(part * 100)}%</Txt> : <ActivityIndicator color={color} />; }

function Document({ m, media, onHold }: { m: Message; media: MediaContent; onHold: () => void }) {
  const c = useColors(), { uri, busy, progress, load } = useFile(m, false), type = (/\.([a-z0-9]{1,4})$/i.exec(media.file_name)?.[1] ?? 'file').toUpperCase();
  const open = () => attempt(async () => { const u = uri ?? await load(); if (u) await share(u, media); });
  return (
    <Tap accessibilityLabel={`Document ${media.file_name}`} disabled={busy} dim={false} onPress={() => void open()} onLongPress={onHold} delayLongPress={280} style={[s.line, { gap: 11, backgroundColor: c.quote, borderRadius: 6, padding: 10, width: 240 }]}>
      <View style={{ width: 34, height: 40, borderRadius: 4, backgroundColor: type === 'PDF' ? '#C8413B' : '#5C6B72', alignItems: 'center', justifyContent: 'center' }}><Txt size={10.5} color="#fff" style={{ fontWeight: '700' }} allowFontScaling={false}>{type}</Txt></View>
      <View style={s.grow}><Txt numberOfLines={2}>{media.file_name}</Txt><Txt size={12.5} soft>{sizeOf(media.size_bytes)}</Txt></View>
      {busy ? <Progress part={progress} color={c.accent} /> : uri ? null : <Icon name="load" size={20} color={c.soft} />}
    </Tap>
  );
}

let playing: { id: string; pause: () => void } | null = null; // one voice message at a time
function Voice({ m, media }: { m: Message; media: MediaContent }) {
  const c = useColors(), { uri, busy, load } = useFile(m, false), player = useAudioPlayer(null, { updateInterval: 100 }), now = useAudioPlayerStatus(player), [ready, setReady] = useState(false);
  const total = media.duration_ms / 1000 || now.duration || 1, bars = useMemo(() => wave(m.id), [m.id]);
  useEffect(() => { if (now.didJustFinish) { player.pause(); void player.seekTo(0); } }, [now.didJustFinish, player]);
  useEffect(() => () => { if (playing?.id === m.id) playing = null; }, [m.id]);
  const press = () => attempt(async () => {
    if (now.playing) return player.pause();
    const u = uri ?? await load();
    if (!u) return;
    if (playing && playing.id !== m.id) playing.pause();
    playing = { id: m.id, pause: () => player.pause() };
    await forPlaying();
    if (!ready) { player.replace(u); setReady(true); }
    player.play();
  });
  const at = now.currentTime / total;
  return (
    <View style={[s.line, { gap: 9, width: 236, paddingVertical: 3 }]}>
      <Face user={m.sender} size={38} />
      <Tap accessibilityLabel={now.playing ? 'Pause' : 'Play voice message'} hitSlop={8} onPress={() => void press()} disabled={busy}>{busy ? <ActivityIndicator color={c.soft} /> : <Icon name={now.playing ? 'pause' : 'play'} size={27} color={c.soft} />}</Tap>
      <View style={[s.grow, { flexDirection: 'row', alignItems: 'center', gap: 2, height: 28, overflow: 'hidden' }]}>{bars.map((h, i) => <View key={i} style={{ width: 2.5, borderRadius: 2, height: h, backgroundColor: i / bars.length < at ? c.accent : c.soft, opacity: i / bars.length < at ? 1 : 0.45 }} />)}</View>
      <Txt size={12} soft style={{ fontVariant: ['tabular-nums'] }}>{clock(now.playing || now.currentTime ? now.currentTime : total)}</Txt>
    </View>
  );
}
/** The message has no picture of the sound, so each one gets its own even pattern. */
const wave = (id: string): number[] => { let h = 7; for (const x of id) h = (h * 33 + x.charCodeAt(0)) >>> 0; return Array.from({ length: 23 }, (_, i) => 5 + Math.abs(Math.sin(i * 1.7 + (h % 17)) * Math.cos(i * 0.45 + (h % 5))) * 20); };

const p = StyleSheet.create({
  bubble: { borderRadius: 9, paddingHorizontal: 10, paddingVertical: 6, minWidth: 74 },
  lift: { shadowColor: '#0F1C21', shadowOpacity: 0.1, shadowRadius: 1, shadowOffset: { width: 0, height: 1 }, elevation: 1 },
  quote: { borderLeftWidth: 3, borderRadius: 5, paddingHorizontal: 9, paddingVertical: 5, marginBottom: 5, minWidth: 120 },
  time: { position: 'absolute', right: 9, bottom: 5 },
  corner: { position: 'absolute', right: 9, bottom: 9 },
  over: { backgroundColor: 'rgba(8,18,22,.55)', borderRadius: 9, paddingHorizontal: 7, paddingVertical: 2 },
  disc: { width: 50, height: 50, borderRadius: 25, backgroundColor: 'rgba(8,18,22,.55)', alignItems: 'center', justifyContent: 'center' },
  reactions: { flexDirection: 'row', alignItems: 'center', gap: 3, borderRadius: 13, borderWidth: 1, paddingHorizontal: 7, paddingVertical: 2, marginTop: -5, marginHorizontal: 8 },
});
