import { until } from '@chat/core/testing';
import { expect, test } from '@playwright/test';
import { bubble, friends, idOf, menu, openWeb, row, write } from './people.ts';

test('a browser is linked, gets the old chats and keeps them after a reload', async ({ browser }) => {
  const [asha, ravi] = await friends('Asha Verma', 'Ravi Shah');
  await ravi!.sendText(`direct:${idOf(asha!)}`, 'Written before the browser was linked');
  await until('the message', () => asha!.store.get().chats[`direct:${idOf(ravi!)}`]?.last);
  const page = await openWeb(browser, asha!);
  await row(page, 'Ravi Shah').click(); // the name comes from the phone
  await expect(bubble(page, 'Written before')).toBeVisible();
  await expect(page.getByText('Your chats are here')).toBeHidden();
  await page.reload();
  await row(page, 'Ravi Shah').click();
  await expect(bubble(page, 'Written before')).toBeVisible();
  // Scripts on the page can never read the login.
  const saved = await page.evaluate(() => JSON.stringify({ ...localStorage }) + document.cookie);
  expect(saved).toContain('device_id');
  expect(saved).not.toMatch(/token|chat_at|chat_rt|eyJ/);
});

test('messages, ticks, replies, reactions, edits and deletes', async ({ browser }) => {
  const [asha, ravi] = await friends('Asha Verma', 'Ravi Shah');
  const chat = `direct:${idOf(asha!)}`;
  const page = await openWeb(browser, asha!);
  await page.getByRole('button', { name: 'Contacts', exact: true }).click();
  await row(page, 'Ravi Shah').click();
  await write(page, 'Hello <b>Ravi</b> & all');
  await expect(bubble(page, 'Hello <b>Ravi</b> & all').getByLabel('Delivered')).toBeVisible();
  await expect(page.getByTestId('chat-status')).toHaveText('online');
  await ravi!.openChat(chat);
  await expect(bubble(page, 'Hello').getByLabel('Read')).toBeVisible();

  ravi!.sendTyping(chat, 'text');
  await expect(page.getByTestId('chat-status')).toHaveText('typing…');
  await ravi!.sendText(chat, 'See https://example.com/a?b=1.');
  await expect(page.getByRole('link', { name: 'https://example.com/a?b=1', exact: true })).toHaveAttribute('rel', /noopener/);

  await menu(page, 'See https', 'Reply');
  await write(page, 'Thanks for the link');
  await expect(bubble(page, 'Thanks for').locator('.q')).toContainText('See https');
  await menu(page, 'See https', 'React 👍');
  await expect(bubble(page, 'See https').getByLabel('👍 1')).toBeVisible();
  const last = () => ravi!.store.get().windows[chat]!.messages;
  await until('the reaction', () => last().some((m) => Object.values(m.reactions ?? {}).some((r) => r.emoji === '👍')));

  await menu(page, 'Thanks for the link', 'Edit');
  await page.getByLabel('Message', { exact: true }).fill('Thanks, got it');
  await page.getByRole('button', { name: 'Save' }).click();
  await expect(bubble(page, 'Thanks, got it')).toContainText('Edited');
  await until('the edit', () => last().some((m) => m.content?.text?.text === 'Thanks, got it'));
  await menu(page, 'Thanks, got it', 'Delete');
  await page.getByRole('dialog').getByRole('button', { name: 'Delete' }).click();
  await expect(page.getByText('You deleted this message').last()).toBeVisible();
  await until('the delete', () => last().some((m) => m.deleted));

  // A draft stays with its chat, and search finds the message.
  await page.getByLabel('Message', { exact: true }).fill('not finished');
  await page.keyboard.press('Escape');
  await page.getByRole('button', { name: 'Chats', exact: true }).click();
  await expect(row(page, 'Ravi Shah')).toContainText('Draft: not finished');
  await page.getByLabel('Search chats and messages').fill('exam');
  await page.locator('.part', { hasText: 'Messages' }).locator('~ .row').first().click();
  await expect(page.locator('.slot.mark')).toContainText('See https');
  await expect(page.getByLabel('Message', { exact: true })).toHaveValue('not finished');
});

test('long chats load while scrolling, and a reply leads to its message', async ({ browser }) => {
  const [asha, ravi] = await friends('Asha Verma', 'Ravi Shah');
  const chat = `direct:${idOf(asha!)}`;
  const first = await ravi!.sendText(chat, 'The very first message');
  await until('the first', () => !ravi!.store.get().chats[chat]!.last!.status);
  // Half from each side, because one person can send 60 messages a minute.
  const lines = async (from: typeof asha, to: string) => { for (let i = 1; i <= 28; i++) await from!.sendText(to, `Line ${i}`); };
  await Promise.all([lines(ravi, chat), lines(asha, `direct:${idOf(ravi!)}`)]);
  await until('all lines', async () => [asha, ravi].every((p) => Object.values(p!.store.get().chats).every((c) => c.last && !c.last.status)) && (await asha!.platform.storage.all('messages')).length === 57, 40_000);
  const about = (await ravi!.platform.storage.get('messages', first))!;
  await ravi!.sendText(chat, 'About the first one', { reply: about });
  const page = await openWeb(browser, asha!);
  await expect(page.getByText('Your chats are here')).toBeVisible();
  await row(page, 'Ravi Shah').click();
  await expect(bubble(page, 'About the first one')).toBeInViewport();
  expect(await page.locator('.m').count()).toBeLessThanOrEqual(50);
  await bubble(page, 'About the first one').locator('.q').click();
  await expect(page.locator('.slot.mark')).toContainText('The very first message');
  await expect(page.locator('.slot.mark')).toBeInViewport();
  await page.getByLabel('Go to the newest message').click();
  await expect(bubble(page, 'About the first one')).toBeInViewport();
});

test('messages written offline are sent later', async ({ browser }) => {
  const [asha, ravi] = await friends('Asha Verma', 'Ravi Shah');
  const chat = `direct:${idOf(asha!)}`;
  const page = await openWeb(browser, asha!);
  await page.getByRole('button', { name: 'Contacts', exact: true }).click();
  await row(page, 'Ravi Shah').click();
  await write(page, 'one');
  await expect(bubble(page, 'one').getByLabel('Delivered')).toBeVisible();
  await page.context().setOffline(true);
  await page.reload().catch(() => {}); // the server for the page is away too
  await page.context().setOffline(false);
  await page.goto('/');
  // The page is here, but the backend is not.
  let away = true;
  await page.routeWebSocket('**/v1/ws', (ws) => { if (away) void ws.close({ code: 1012, reason: '' }); else ws.connectToServer(); });
  await page.reload();
  await row(page, 'Ravi Shah').click();
  await expect(page.getByText('Connecting…')).toBeVisible();
  for (const t of ['two', 'three', 'four']) await write(page, t);
  await expect(bubble(page, 'four').getByLabel('Sending')).toBeVisible();
  await page.reload(); // they are in the database already
  await row(page, 'Ravi Shah').click();
  await expect(bubble(page, 'four').getByLabel('Sending')).toBeVisible();
  away = false;
  await expect(bubble(page, 'four').getByLabel('Delivered')).toBeVisible({ timeout: 40_000 });
  await ravi!.openChat(chat);
  expect(ravi!.store.get().windows[chat]!.messages.map((m) => m.content?.text?.text)).toEqual(['one', 'two', 'three', 'four']);
});

test('one tab at a time, and logging out from the phone deletes the chats', async ({ browser }) => {
  const [asha, ravi] = await friends('Asha Verma', 'Ravi Shah');
  const page = await openWeb(browser, asha!);
  await ravi!.sendText(`direct:${idOf(asha!)}`, 'private');
  await expect(row(page, 'private')).toBeVisible();
  const second = await page.context().newPage();
  await second.goto('/');
  await expect(row(second, 'private')).toBeVisible();
  await expect(page.getByText('open in another tab')).toBeVisible();
  await page.close();
  await asha!.loadDevices();
  await asha!.removeDevice(asha!.store.get().devices!.find((d) => d.kind === 'web')!.device_id);
  await expect(second.getByRole('heading', { name: 'Log in with your phone' })).toBeVisible();
  await expect(second.getByText('logged out from your phone')).toBeVisible();
  expect(await second.evaluate(async () => (await indexedDB.databases()).map((d) => d.name).filter((n) => n !== 'chat-files'))).toEqual([]);
  expect(await second.evaluate(() => localStorage.getItem('session'))).toBeNull();
});
