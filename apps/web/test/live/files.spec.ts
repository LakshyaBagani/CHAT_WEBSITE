import { bytesSource, type Message } from '@chat/core';
import { until, type MemoryFiles } from '@chat/core/testing';
import { expect, test, type Page } from '@playwright/test';
import { friends, idOf, menu, openWeb, row } from './people.ts';

/** A picture made by the browser, as a file. */
const picture = async (page: Page, w: number, h: number) => Buffer.from(await page.evaluate(async ([w, h]) => {
  const c = Object.assign(document.createElement('canvas'), { width: w, height: h }), g = c.getContext('2d')!;
  const l = g.createLinearGradient(0, 0, w!, h!);
  l.addColorStop(0, '#0B6B75'); l.addColorStop(1, '#F0977C');
  g.fillStyle = l;
  g.fillRect(0, 0, w!, h!);
  const b = await new Promise<Blob>((r) => c.toBlob((x) => r(x!), 'image/png'));
  return new Promise<string>((r) => { const f = new FileReader(); f.onload = () => r((f.result as string).split(',')[1]!); f.readAsDataURL(b); });
}, [w, h]), 'base64');
const drawn = (page: Page, where: string) => page.locator(where).last().evaluate((i: HTMLImageElement) => i.decode().then(() => [i.naturalWidth, i.naturalHeight]));

test('photos and documents in both directions', async ({ browser }) => {
  const [asha, ravi] = await friends('Asha Verma', 'Ravi Shah');
  const chat = `direct:${idOf(asha!)}`, files = ravi!.platform.files as MemoryFiles;
  await ravi!.openChat(chat);
  const page = await openWeb(browser, asha!);
  await page.getByRole('button', { name: 'Contacts', exact: true }).click();
  await row(page, 'Ravi Shah').click();
  const got = async (kind: string): Promise<Message> => {
    const find = () => ravi!.store.get().windows[chat]?.messages.findLast((m) => m.content?.media?.kind === kind);
    await until(kind, find);
    return find()!;
  };

  const png = await picture(page, 3000, 1500);
  await page.getByLabel('Attach').click();
  await page.locator('input[type=file]').first().setInputFiles({ name: 'beach.png', mimeType: 'image/png', buffer: png });
  await expect(page.getByRole('dialog', { name: 'Send to Ravi Shah' }).locator('img')).toBeVisible();
  await page.getByLabel('Caption').fill('At the beach');
  await page.getByRole('dialog').getByLabel('Send').click();
  const photo = await got('photo'), media = photo.content!.media!;
  expect([media.width, media.height, media.caption, media.mime_type]).toEqual([2048, 1024, 'At the beach', 'image/jpeg']);
  expect(media.preview.length).toBeGreaterThan(100);
  await ravi!.file(photo);
  expect(files.data.get(media.file_id)!.slice(0, 2)).toEqual(new Uint8Array([0xff, 0xd8]));

  const bytes = new Uint8Array(3_000_000).map((_, i) => i * 7);
  await page.getByLabel('Attach').click();
  await page.locator('input[data-kind=document]').setInputFiles({ name: 'plan.pdf', mimeType: 'application/pdf', buffer: Buffer.from(bytes) });
  await page.getByRole('dialog').getByLabel('Send').click();
  const doc = await got('document');
  await ravi!.file(doc);
  expect(Buffer.compare(files.data.get(doc.content!.media!.file_id)!, bytes)).toBe(0);

  // The other way: a photo is shown at once, a document is saved.
  await ravi!.sendFile(chat, { kind: 'photo', source: bytesSource(new Uint8Array(png)), mime: 'image/png', name: 'answer.png', width: 3000, height: 1500 });
  await expect(page.locator('.m:not(.me) .pic button img')).toBeVisible();
  expect(await drawn(page, '.m:not(.me) .pic button img')).toEqual([3000, 1500]);
  await page.locator('.m:not(.me) .pic button').click();
  await expect(page.getByRole('dialog', { name: 'Photo' }).locator('img')).toBeVisible();
  await page.keyboard.press('Escape');
  await ravi!.sendFile(chat, { kind: 'document', source: bytesSource(bytes), mime: 'text/html', name: 'page.html' });
  const download = page.waitForEvent('download');
  await page.getByLabel('Save page.html').click();
  expect((await download).suggestedFilename()).toBe('page.html');
  expect(page.context().pages()).toHaveLength(1); // a file from someone else never opens as a page

  await page.reload();
  await row(page, 'Asha').or(row(page, 'Ravi Shah')).first().click();
  await expect(page.locator('.m.me .pic button img')).toBeVisible();
  await menu(page, 'At the beach', 'Forward');
  await page.getByRole('dialog').getByText('Ravi Shah').click();
  await page.getByRole('dialog').getByRole('button', { name: 'Forward' }).click();
  await until('the forwarded photo', () => ravi!.store.get().windows[chat]!.messages.some((m) => m.content?.forwarded && m.content.media));
});

test('a voice message is recorded, sent and played', async ({ browser }) => {
  const [asha, ravi] = await friends('Asha Verma', 'Ravi Shah');
  const chat = `direct:${idOf(asha!)}`;
  await ravi!.openChat(chat);
  const page = await openWeb(browser, asha!);
  await page.getByRole('button', { name: 'Contacts', exact: true }).click();
  await row(page, 'Ravi Shah').click();
  await page.getByLabel('Record a voice message').click();
  await until('the recording sign', () => Object.values(ravi!.store.get().typing[chat] ?? {}).some((t) => t.kind === 'voice'));
  await page.waitForTimeout(1500);
  await page.getByLabel('Send').click();
  await until('the voice message', () => ravi!.store.get().windows[chat]?.messages.some((m) => m.content?.media?.kind === 'voice'));
  const media = ravi!.store.get().windows[chat]!.messages.at(-1)!.content!.media!;
  expect(media.duration_ms).toBeGreaterThan(1200);
  expect(media.mime_type).toMatch(/^audio\/(mp4|webm)$/);
  await page.getByLabel('Play voice message').click();
  await expect(page.locator('.wave .on').first()).toBeVisible();
});

test('a profile photo and name are shown to others', async ({ browser }) => {
  const [asha, ravi] = await friends('Asha Verma', 'Ravi Shah');
  const page = await openWeb(browser, asha!);
  await page.getByRole('button', { name: 'Settings', exact: true }).click();
  await page.getByRole('button', { name: /^Profile/ }).click();
  await page.locator('input[type=file]').setInputFiles({ name: 'me.png', mimeType: 'image/png', buffer: await picture(page, 900, 600) });
  await expect(page.locator('.photo-edit img')).toBeVisible();
  expect(await drawn(page, '.photo-edit img')).toEqual([600, 600]);
  await page.getByLabel('Name').fill('Asha V.');
  await page.getByLabel('About').fill('On a train');
  await page.getByRole('button', { name: 'Save' }).click();
  await expect(page.getByRole('button', { name: 'Save' })).toBeDisabled();
  await until('the new profile', async () => { ravi!.needUsers([idOf(asha!)], true); await new Promise((r) => setTimeout(r, 1000)); return ravi!.store.get().users[idOf(asha!)]?.about === 'On a train'; }, 30_000);
  expect(ravi!.store.get().users[idOf(asha!)]!.avatar_file_id).toBeTruthy();
});
