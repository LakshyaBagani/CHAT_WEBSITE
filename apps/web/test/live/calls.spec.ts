import { expect, test, type Page } from '@playwright/test';
import { friends, idOf, openWeb, row } from './people.ts';

/** Pictures really arrive: the video goes on. */
const moves = async (page: Page, where: string) => {
  const video = page.locator(where).first();
  await expect(video).toBeVisible();
  const time = () => video.evaluate((v: HTMLVideoElement) => (v.videoWidth > 0 ? v.currentTime : 0));
  await expect.poll(time).toBeGreaterThan(0);
  const before = await time();
  await expect.poll(time).toBeGreaterThan(before + 0.5);
};

test('a video call between two browsers', async ({ browser }) => {
  const [asha, ravi] = await friends('Asha Verma', 'Ravi Shah');
  const [a, b] = await Promise.all([openWeb(browser, asha!), openWeb(browser, ravi!)]);
  await a.getByRole('button', { name: 'Contacts', exact: true }).click();
  await row(a, 'Ravi Shah').click();
  await a.getByLabel('Video call').click();
  await expect(b.getByTestId('call-state')).toHaveText('Incoming video call');
  await expect(a.getByTestId('call-state')).toHaveText('Ringing…');
  await b.getByRole('button', { name: 'Accept' }).click();
  await expect(a.getByTestId('call-state')).toHaveText(/^0:\d\d$/);
  await Promise.all([moves(a, '.call.full > video'), moves(b, '.call.full > video'), moves(a, '.self video')]);
  expect(await a.locator('audio').first().evaluate((x: HTMLAudioElement) => (x.srcObject as MediaStream).getAudioTracks()[0]!.muted)).toBe(false);

  await b.getByRole('button', { name: 'Mute' }).click();
  await expect(a.getByText('Ravi Shah is muted')).toBeVisible();
  await b.getByRole('button', { name: 'Stop video' }).click();
  await expect(a.locator('.call.full')).toHaveCount(0);
  await b.getByRole('button', { name: 'Start video' }).click();
  await moves(a, '.call.full > video');
  await a.getByLabel('Make the call small').click(); // the chat can be used during a call
  await expect(a.getByRole('region', { name: 'Running call' })).toContainText('Ravi Shah');
  await a.getByLabel('End').click();
  await expect(b.getByTestId('call-state')).toHaveText('Call ended');
  await expect(b.locator('.call')).toHaveCount(0);
  await b.getByRole('button', { name: 'Calls', exact: true }).click();
  await expect(row(b, 'Asha Verma')).toContainText('Incoming, 0:');
});

test('declined and missed calls', async ({ browser }) => {
  const [asha, ravi] = await friends('Asha Verma', 'Ravi Shah');
  const page = await openWeb(browser, asha!);
  await ravi!.calls.start(`direct:${idOf(asha!)}`, false);
  await expect(page.getByTestId('call-state')).toHaveText('Incoming voice call');
  await page.getByRole('button', { name: 'Decline' }).click();
  await expect.poll(() => ravi!.store.get().call?.text).toBe('Call declined');
  await expect.poll(() => ravi!.store.get().call).toBeNull();
  await ravi!.calls.start(`direct:${idOf(asha!)}`, false);
  await expect(page.getByTestId('call-state')).toHaveText('Incoming voice call');
  ravi!.calls.hangUp();
  await expect(page.locator('.call')).toHaveCount(0);
  await expect(row(page, 'Ravi Shah')).toContainText('Missed voice call');
});

test('a group call with three browsers', async ({ browser }) => {
  test.setTimeout(90_000);
  const [asha, ravi, mina] = await friends('Asha Verma', 'Ravi Shah', 'Mina Das');
  await asha!.createGroup('Family', '', [idOf(ravi!), idOf(mina!)]);
  const [a, b, c] = await Promise.all([asha!, ravi!, mina!].map((p) => openWeb(browser, p)));
  await Promise.all([a!, b!, c!].map((p) => row(p, 'Family').click()));
  await a!.getByLabel('Video call').click();
  await expect(b!.getByTestId('call-state')).toContainText('Incoming group video call');
  await b!.getByRole('button', { name: 'Accept' }).click();
  await c!.getByRole('button', { name: 'Decline' }).click();
  await moves(a!, `.tile[data-user="${idOf(ravi!)}"] video`);
  await moves(b!, `.tile[data-user="${idOf(asha!)}"] video`);
  await c!.getByRole('button', { name: 'Join' }).click(); // later, from the chat
  await expect(a!.locator('.tile')).toHaveCount(3);
  await moves(a!, `.tile[data-user="${idOf(mina!)}"] video`);
  await moves(c!, `.tile[data-user="${idOf(asha!)}"] video`);
  await b!.getByRole('button', { name: 'End' }).click();
  await expect(a!.locator('.tile')).toHaveCount(2);
  await a!.getByRole('button', { name: 'End' }).click();
  await c!.getByRole('button', { name: 'End' }).click();
  // The media server keeps an empty room for 20 seconds, for people who come back.
  await expect(b!.getByText('Group call is running')).toHaveCount(0, { timeout: 35_000 });
});
