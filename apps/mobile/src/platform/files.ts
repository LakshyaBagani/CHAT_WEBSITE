import { Directory, File, FileMode, Paths } from 'expo-file-system';
import type { Files, Sink, Source } from '@chat/core';

// Players and other apps look at the ending of a file name.
const endings: Record<string, string> = {
  'image/jpeg': 'jpg', 'image/png': 'png', 'image/gif': 'gif', 'image/webp': 'webp', 'image/heic': 'heic', 'video/mp4': 'mp4', 'video/quicktime': 'mov', 'video/webm': 'webm',
  'audio/mp4': 'm4a', 'audio/m4a': 'm4a', 'audio/x-m4a': 'm4a', 'audio/aac': 'aac', 'audio/mpeg': 'mp3', 'audio/ogg': 'ogg', 'audio/webm': 'webm', 'audio/wav': 'wav',
  'application/pdf': 'pdf', 'text/plain': 'txt', 'application/zip': 'zip',
};
const endingOf = (mime: string): string => endings[mime.split(';')[0]!.trim()] ?? 'bin';

/** A file that this device can read, such as a picked photo. */
export interface FileSource extends Source { uri: string }
export function fileSource(uri: string): FileSource {
  const file = new File(uri);
  return {
    uri, size: file.size ?? 0,
    async read(offset, length) {
      const h = file.open(FileMode.ReadOnly);
      try {
        h.offset = offset;
        return await h.readBytes(length);
      } finally { h.close(); }
    },
  };
}

const folderName = 'files';
/** The opened files, in the folder of this app. */
export class DeviceFiles implements Files {
  private names: Map<string, string> | null = null;
  // The path of the app changes with an update on iOS, so it is never saved.
  private get folder(): Directory {
    const d = new Directory(Paths.document, folderName);
    if (!d.exists) d.create({ intermediates: true, idempotent: true });
    return d;
  }
  private get index(): Map<string, string> {
    return (this.names ??= new Map(this.folder.list().filter((f) => f instanceof File && !f.name.endsWith('.part')).map((f) => [f.name.replace(/\.[^.]*$/, ''), f.name])));
  }
  private file(id: string): File | null {
    const name = this.index.get(id);
    return name ? new File(this.folder, name) : null;
  }
  async put(id: string, source: Source, mime: string): Promise<void> {
    const uri = (source as Partial<FileSource>).uri;
    if (!uri) {
      const sink = await this.create(id, mime);
      for (let o = 0; o < source.size; o += 1 << 20) await sink.write(await source.read(o, Math.min(1 << 20, source.size - o)));
      return sink.close();
    }
    await this.remove(id);
    const name = `${id}.${endingOf(mime)}`;
    await new File(uri).copy(new File(this.folder, name));
    this.index.set(id, name);
  }
  async open(id: string): Promise<Source | null> { const f = this.file(id); return f?.exists ? fileSource(f.uri) : null; }
  async create(id: string, mime: string): Promise<Sink> {
    const part = new File(this.folder, `${id}.part`);
    part.create({ overwrite: true });
    const h = part.open(FileMode.WriteOnly);
    return {
      write: (b) => h.writeBytes(b),
      close: async () => {
        h.close();
        await this.remove(id);
        const name = `${id}.${endingOf(mime)}`;
        await part.move(new File(this.folder, name));
        this.index.set(id, name);
      },
      abort: async () => { h.close(); const p = new File(this.folder, `${id}.part`); if (p.exists) p.delete(); },
    };
  }
  async url(id: string): Promise<string | null> { return this.file(id)?.uri ?? null; }
  async rename(from: string, to: string): Promise<void> {
    const old = this.index.get(from);
    if (!old || from === to) return;
    const name = to + old.slice(old.lastIndexOf('.'));
    await new File(this.folder, old).move(new File(this.folder, name));
    this.index.delete(from);
    this.index.set(to, name);
  }
  async remove(id: string): Promise<void> {
    const f = this.file(id);
    if (f?.exists) f.delete();
    this.index.delete(id);
  }
  async clear(): Promise<void> {
    this.folder.delete();
    this.names = null;
    const shared = new Directory(Paths.cache, 'shared'); // the copy made by share()
    if (shared.exists) shared.delete();
  }
}
