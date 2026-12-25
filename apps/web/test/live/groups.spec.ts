import { until } from '@chat/core/testing';
import { expect, test } from '@playwright/test';
import { bubble, friends, idOf, openWeb, row, write } from './people.ts';

test('a group is created and run from the website', async ({ browser }) => {
  const [asha, ravi, mina] = await friends('Asha Verma', 'Ravi Shah', 'Mina Das');
  const page = await openWeb(browser, asha!);
  await page.getByLabel('New group').click();
  const dialog = page.getByRole('dialog');
  await dialog.getByText('Ravi Shah').click();
  await dialog.getByRole('button', { name: 'Next' }).click();
  await dialog.getByLabel('Group name').fill('Book club');
  await dialog.getByRole('button', { name: 'Create group' }).click();
  await expect(page.locator('.chead')).toContainText('Book club');
  await until('the group', () => Object.values(ravi!.store.get().groups).some((g) => g.name === 'Book club'));
  const id = Object.keys(ravi!.store.get().groups)[0]!, key = `group:${id}`;

  // A mention is chosen from the list.
  await page.getByLabel('Message', { exact: true }).pressSequentially('Hi @rav');
  await page.getByRole('option', { name: 'Ravi Shah' }).waitFor();
  await page.keyboard.press('Enter');
  await page.keyboard.type('pick a book');
  await page.keyboard.press('Enter');
  await expect(bubble(page, 'pick a book').locator('.at')).toHaveText('@Ravi Shah');
  await ravi!.openChat(key);
  await until('the mention', () => ravi!.store.get().windows[key]?.messages.some((m) => m.content?.mentions?.includes(idOf(ravi!))));

  await page.locator('.who').click();
  const info = page.getByRole('complementary', { name: 'Group info' });
  await info.getByRole('button', { name: 'Add members' }).click();
  await page.getByRole('dialog').getByText('Mina Das').click();
  await page.getByRole('dialog').getByRole('button', { name: /^Add/ }).click();
  await expect(info).toContainText('3 members');
  await expect(page.getByRole('log').getByText('You added Mina Das')).toBeVisible();
  await until('Mina to get the group', () => mina!.store.get().groups[id]);

  await info.getByLabel('Send messages').selectOption('admins');
  await until('the new rule', () => ravi!.store.get().groups[id]!.send_policy === 'admins');
  await info.getByLabel('Options for Ravi Shah').click();
  await info.getByRole('menuitem', { name: 'Make admin' }).click();
  await expect(info.locator('.p', { hasText: 'Ravi Shah' })).toContainText('Admin');
  await info.getByRole('button', { name: 'Change name' }).click();
  await page.getByRole('dialog').getByLabel('Group name').fill('Night readers');
  await page.getByRole('dialog').getByRole('button', { name: 'Save' }).click();
  await expect(page.locator('.chead')).toContainText('Night readers');

  await info.getByLabel('Options for Mina Das').click();
  await info.getByRole('menuitem', { name: 'Remove from group' }).click();
  await page.getByRole('dialog').getByRole('button', { name: 'Remove' }).click();
  await expect(info).toContainText('2 members');
  await until('Mina to be out', () => mina!.store.get().groups[id]!.left);

  await info.getByRole('button', { name: 'Leave group' }).click();
  await page.getByRole('dialog').getByRole('button', { name: 'Leave group' }).click();
  await expect(page.getByText('You are no longer in this group.')).toBeVisible();
});

test('mute, block and delete a chat', async ({ browser }) => {
  const [asha, ravi] = await friends('Asha Verma', 'Ravi Shah');
  const chat = `direct:${idOf(ravi!)}`;
  await ravi!.sendText(`direct:${idOf(asha!)}`, 'Hello there');
  const page = await openWeb(browser, asha!);
  await row(page, 'Ravi Shah').click();
  await page.locator('.who').click();
  const info = page.getByRole('complementary', { name: 'Contact info' });
  await info.getByRole('button', { name: 'Mute notifications' }).click();
  await page.getByRole('button', { name: '8 hours' }).click();
  await expect(row(page, 'Ravi Shah').getByLabel('Muted')).toBeVisible();
  await until('the mute on the phone', () => (asha!.store.get().chats[chat]?.mutedUntil ?? 0) > Date.now());
  await info.getByRole('button', { name: 'Block Ravi Shah' }).click();
  await page.getByRole('dialog').getByRole('button', { name: 'Block' }).click();
  await expect(page.getByText('You blocked Ravi Shah.')).toBeVisible();
  await page.locator('.closed').getByRole('button', { name: 'Unblock' }).click();
  await write(page, 'Friends again');
  await expect(bubble(page, 'Friends again').getByLabel('Delivered')).toBeVisible();
  await info.getByRole('button', { name: 'Delete chat' }).click();
  await page.getByRole('dialog').getByRole('button', { name: 'Delete chat' }).click();
  await expect(page.getByText('No messages here yet')).toBeVisible();
  await until('the phone to delete it too', () => !asha!.store.get().chats[chat]?.last);
});
