import { toBase64, type OutgoingFile } from '@chat/core';
import { blobSource } from '../platform/files.ts';

// Prepares files for sending. Photos are made smaller, which also removes the place where they were taken.

const largest = 2048, previewSide = 48;
export const limits: Record<OutgoingFile['kind'], number> = { photo: 16 << 20, voice: 16 << 20, video: 100 << 20, document: 2 ** 31 };

function draw(from: CanvasImageSource, w: number, h: number, side: number, quality: number): Promise<Blob> {
  const by = Math.min(1, side / Math.max(w, h)), c = document.createElement('canvas');
  c.width = Math.max(1, Math.round(w * by));
  c.height = Math.max(1, Math.round(h * by));
  const g = c.getContext('2d')!;
  g.fillStyle = '#fff';
  g.fillRect(0, 0, c.width, c.height);
  g.drawImage(from, 0, 0, c.width, c.height);
  return new Promise((resolve, reject) => c.toBlob((b) => (b ? resolve(b) : reject(new Error('The picture could not be read.'))), 'image/jpeg', quality));
}
const text = async (b: Blob) => toBase64(new Uint8Array(await b.arrayBuffer()));

export async function prepare(f: File, asDocument = false): Promise<OutgoingFile> {
  const type = f.type || 'application/octet-stream';
  const plain: OutgoingFile = { kind: 'document', source: blobSource(f), mime: type, name: f.name };
  let out = plain;
  try {
    if (!asDocument && type.startsWith('image/') && type !== 'image/svg+xml') out = await photo(f);
    else if (!asDocument && type.startsWith('video/') && f.size <= limits.video) out = await video(f, type);
  } catch { /* the browser cannot open it, so it goes as a document */ }
  if (out.source.size > limits[out.kind]) throw new Error(`${f.name} is too large. The limit is 2 GB.`);
  if (!out.source.size) throw new Error(`${f.name} is empty.`);
  return out;
}
async function photo(f: File): Promise<OutgoingFile> {
  const p = await createImageBitmap(f), by = Math.min(1, largest / Math.max(p.width, p.height));
  const b = await draw(p, p.width, p.height, largest, 0.85);
  const out: OutgoingFile = {
    kind: 'photo', source: blobSource(b), mime: 'image/jpeg', name: f.name.replace(/\.\w+$/, '') + '.jpg',
    width: p.width * by, height: p.height * by, preview: await text(await draw(p, p.width, p.height, previewSide, 0.6)),
  };
  p.close();
  return out;
}
async function video(f: File, mime: string): Promise<OutgoingFile> {
  const v = document.createElement('video'), url = URL.createObjectURL(f);
  try {
    v.muted = true;
    v.preload = 'auto';
    await new Promise<void>((resolve, reject) => { v.onloadeddata = () => resolve(); v.onerror = () => reject(new Error('video')); setTimeout(() => reject(new Error('video')), 10_000); v.src = url; });
    return {
      kind: 'video', source: blobSource(f), mime, name: f.name, width: v.videoWidth, height: v.videoHeight,
      duration_ms: Number.isFinite(v.duration) ? v.duration * 1000 : 0, preview: await text(await draw(v, v.videoWidth, v.videoHeight, previewSide, 0.6)),
    };
  } finally { URL.revokeObjectURL(url); }
}
/** The middle of a photo, for a profile. */
export async function square(f: File): Promise<Uint8Array> {
  const p = await createImageBitmap(f), side = Math.min(p.width, p.height);
  const middle = await createImageBitmap(p, (p.width - side) / 2, (p.height - side) / 2, side, side);
  return new Uint8Array(await (await draw(middle, side, side, 640, 0.85)).arrayBuffer());
}

// Phones can play mp4. Some browsers only record webm.
const voiceTypes = ['audio/mp4;codecs=mp4a.40.2', 'audio/mp4', 'audio/webm;codecs=opus', 'audio/ogg;codecs=opus'];
export class Recorder {
  readonly startedAt = Date.now();
  private parts: Blob[] = [];
  private stream: MediaStream; private rec: MediaRecorder;
  private constructor(stream: MediaStream, rec: MediaRecorder) {
    this.stream = stream; this.rec = rec;
    rec.ondataavailable = (e) => { if (e.data.size) this.parts.push(e.data); };
    rec.start(1000);
  }
  static async start(): Promise<Recorder> {
    const stream = await navigator.mediaDevices.getUserMedia({ audio: true });
    const mimeType = voiceTypes.find((t) => MediaRecorder.isTypeSupported(t));
    return new Recorder(stream, new MediaRecorder(stream, { mimeType, audioBitsPerSecond: 48_000 }));
  }
  private async stop(): Promise<void> {
    if (this.rec.state !== 'inactive') await new Promise<void>((r) => { this.rec.onstop = () => r(); this.rec.stop(); });
    this.stream.getTracks().forEach((t) => t.stop());
  }
  async cancel(): Promise<void> { await this.stop(); }
  async finish(): Promise<OutgoingFile> {
    const duration_ms = Date.now() - this.startedAt;
    await this.stop();
    const mime = this.rec.mimeType.split(';')[0]!, b = new Blob(this.parts, { type: mime });
    return { kind: 'voice', source: blobSource(b), mime, name: `voice.${mime === 'audio/mp4' ? 'm4a' : mime.split('/')[1]}`, duration_ms };
  }
}
export function saveAs(url: string, name: string): void {
  const a = document.createElement('a');
  a.href = url;
  a.download = name || 'file';
  a.click();
}
