import { Contact, ContactField, getPermissionsAsync, requestPermissionsAsync } from 'expo-contacts';
import type { Client } from '@chat/core';
import { toNumber } from './format.ts';

/** Reads the address book and finds who has an account. False without the permission. */
export async function syncContacts(client: Client, mayAsk: boolean): Promise<boolean> {
  const { granted } = await (mayAsk ? requestPermissionsAsync() : getPermissionsAsync());
  if (!granted) return false;
  const people = await Contact.getAllDetails([ContactField.FULL_NAME, ContactField.PHONES] as const);
  const book = new Map<string, string>();
  for (const p of people) for (const n of p.phones ?? []) {
    const phone = n.number && toNumber(n.number);
    if (phone && !book.has(phone)) book.set(phone, p.fullName || phone);
  }
  await client.matchContacts([...book].map(([phone, name]) => ({ phone, name })));
  return true;
}
