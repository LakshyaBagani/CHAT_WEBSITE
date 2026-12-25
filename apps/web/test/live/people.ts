import type { Client } from '@chat/core';
import { newPhone } from '@chat/core/testing';
import { expect, type Browser, type Page } from '@playwright/test';

export type Phone = Client & { number: string };
/** Two phones that have each other's number. */
export async function friends(...names: string[]): Promise<Phone[]> {
  const phones = await Promise.all(names.map((n) => newPhone(n)));
  await Promise.all(phones.map((p) => p.matchContacts(phones.filter((x) => x !== p).map((x) => ({ name: x.store.get().me!.display_name, phone: x.number })))));
  return phones;
}
export const idOf = (p: Client): string => p.store.get().userId;
/** Opens the website and links it to a phone with the typed code. */
export async function openWeb(browser: Browser, phone: Client, size = { width: 1280, height: 800 }): Promise<Page> {
  const context = await browser.newContext({ viewport: size });
  const page = await context.newPage();
  page.on('pageerror', (e) => { throw e; });
  await page.goto('/');
  const code = page.getByTestId('link-code');
  await expect(code).toHaveText(/^[A-Z0-9]{4}-[A-Z0-9]{4}$/);
  await phone.approveLink(await code.innerText());
  await expect(page.getByRole('heading', { name: 'Chats', exact: true })).toBeVisible();
  return page;
}
export const row = (page: Page, name: string) => page.locator('.side .row', { hasText: name }).first();
export const bubble = (page: Page, text: string) => page.locator('.m', { has: page.locator('.b', { hasText: text }) }).last();
export async function write(page: Page, text: string): Promise<void> {
  await page.getByLabel('Message', { exact: true }).fill(text);
  await page.getByLabel('Message', { exact: true }).press('Enter');
}
export async function menu(page: Page, text: string, item: string): Promise<void> {
  const b = bubble(page, text);
  await b.locator('.b').hover();
  await b.getByLabel('Message options').click();
  await b.getByRole('menuitem', { name: item, exact: true }).click();
}
