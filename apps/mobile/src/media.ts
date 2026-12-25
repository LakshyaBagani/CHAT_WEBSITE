import * as ImagePicker from 'expo-image-picker';
import * as DocumentPicker from 'expo-document-picker';
import { ImageManipulator, SaveFormat } from 'expo-image-manipulator';
import { getThumbnailAsync } from 'expo-video-thumbnails';
import * as Sharing from 'expo-sharing';
import { Directory, File, Paths } from 'expo-file-system';
import { fromBase64, type MediaContent, type OutgoingFile } from '@chat/core';
import type { Picked } from './nav.ts';
import { fileSource } from './platform/files.ts';

const longSide = 2048, previewSide = 40;

async function smaller(uri: string, width: number, height: number, side: number, compress: number, base64 = false) {
  const work = ImageManipulator.manipulate(uri);
  if (Math.max(width, height) > side) work.resize(width >= height ? { width: side } : { height: side });
  const image = await work.renderAsync();
  return image.saveAsync({ format: SaveFormat.JPEG, compress, base64 });
}
/** A tiny JPEG that is inside the message and is shown until the file is here. */
const previewOf = async (uri: string, width: number, height: number): Promise<string> => { try { return (await smaller(uri, width, height, previewSide, 0.5, true)).base64 ?? ''; } catch { return ''; } };

const picked = (a: ImagePicker.ImagePickerAsset): Picked => ({
  kind: a.type === 'video' ? 'video' : 'photo', uri: a.uri, width: a.width, height: a.height, duration_ms: a.duration ?? undefined,
  mime: a.mimeType ?? (a.type === 'video' ? 'video/mp4' : 'image/jpeg'), name: a.fileName ?? (a.type === 'video' ? 'video.mp4' : 'photo.jpg'),
});
export async function pickMedia(): Promise<Picked[]> {
  const r = await ImagePicker.launchImageLibraryAsync({ mediaTypes: ['images', 'videos'], allowsMultipleSelection: true, selectionLimit: 10, orderedSelection: true });
  return r.canceled ? [] : r.assets.map(picked);
}
export async function takePhoto(): Promise<Picked[]> {
  if (!(await ImagePicker.requestCameraPermissionsAsync()).granted) throw new Error('Allow the camera in your settings to take a photo.');
  const r = await ImagePicker.launchCameraAsync({ mediaTypes: ['images', 'videos'], videoMaxDuration: 180 }).catch(() => { throw new Error('The camera is not available.'); });
  return r.canceled ? [] : r.assets.map(picked);
}
export async function pickAvatar(): Promise<Uint8Array | null> {
  const r = await ImagePicker.launchImageLibraryAsync({ mediaTypes: ['images'], allowsEditing: true, aspect: [1, 1] });
  const a = r.assets?.[0];
  if (!a) return null;
  const small = await smaller(a.uri, a.width, a.height, 512, 0.85, true);
  return fromBase64(small.base64!);
}
/** Makes a picked photo or video ready to send. Photos are made smaller. */
export async function ready(p: Picked, caption: string): Promise<OutgoingFile> {
  if (p.kind === 'photo' && p.mime !== 'image/gif') {
    const small = await smaller(p.uri, p.width, p.height, longSide, 0.82);
    return { kind: 'photo', source: fileSource(small.uri), mime: 'image/jpeg', name: p.name.replace(/\.[^.]*$/, '') + '.jpg', width: small.width, height: small.height, preview: await previewOf(small.uri, small.width, small.height), caption };
  }
  if (p.kind === 'photo') return { kind: 'photo', source: fileSource(p.uri), mime: p.mime, name: p.name, width: p.width, height: p.height, preview: await previewOf(p.uri, p.width, p.height), caption };
  const frame = await getThumbnailAsync(p.uri, { time: 0, quality: 0.6 }).catch(() => null);
  return {
    kind: 'video', source: fileSource(p.uri), mime: p.mime, name: p.name, duration_ms: p.duration_ms, caption,
    width: frame?.width ?? p.width, height: frame?.height ?? p.height, preview: frame ? await previewOf(frame.uri, frame.width, frame.height) : '',
  };
}
export async function pickDocuments(): Promise<OutgoingFile[]> {
  const r = await DocumentPicker.getDocumentAsync({ multiple: true, copyToCacheDirectory: true });
  return r.canceled ? [] : r.assets.map((a) => ({ kind: 'document', source: fileSource(a.uri), mime: a.mimeType ?? 'application/octet-stream', name: a.name }));
}
export const recorded = (uri: string, duration_ms: number): OutgoingFile => ({ kind: 'voice', source: fileSource(uri), mime: 'audio/mp4', name: 'voice.m4a', duration_ms });
export const forget = (uri: string): void => { try { new File(uri).delete(); } catch { /* it is only a copy */ } };
export const previewUri = (preview: string): string | undefined => (!preview ? undefined : preview.startsWith('data:') ? preview : `data:image/jpeg;base64,${preview}`);
/** Offers a file to the other apps under its own name. The named copy goes away with the next one. */
export async function share(uri: string, media: MediaContent): Promise<void> {
  const dir = new Directory(Paths.cache, 'shared');
  if (dir.exists) dir.delete();
  dir.create();
  const ending = { photo: 'photo.jpg', video: 'video.mp4', voice: 'voice.m4a', document: 'file' }[media.kind];
  const copy = new File(dir, media.file_name.replace(/[/\\:\0]/g, '_').replace(/^\.+/, '') || ending);
  await new File(uri).copy(copy);
  await Sharing.shareAsync(copy.uri, { mimeType: media.mime_type, dialogTitle: media.file_name });
}
