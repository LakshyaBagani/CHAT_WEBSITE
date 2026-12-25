import { createContext, createElement, useContext, useRef, useSyncExternalStore, type ReactNode } from 'react';
import type { Client } from './client.ts';
import type { State } from './state.ts';

const Context = createContext<Client | null>(null);
export const ClientProvider = ({ client, children }: { client: Client; children: ReactNode }) => createElement(Context.Provider, { value: client }, children);
export function useClient(): Client {
  const c = useContext(Context);
  if (!c) throw new Error('ClientProvider is missing');
  return c;
}
const same = (a: unknown, b: unknown): boolean => {
  if (Object.is(a, b)) return true;
  if (typeof a !== 'object' || typeof b !== 'object' || !a || !b || Array.isArray(a) !== Array.isArray(b)) return false;
  const x = Object.keys(a), y = Object.keys(b);
  return x.length === y.length && x.every((k) => Object.is((a as any)[k], (b as any)[k]));
};
/** A part of the state. The view is drawn again only when that part has changed. */
export function useChat<T>(select: (s: State) => T): T {
  const { store } = useClient();
  const last = useRef<{ value: T } | null>(null);
  const get = () => {
    const value = select(store.get());
    if (last.current && same(last.current.value, value)) return last.current.value;
    last.current = { value };
    return value;
  };
  return useSyncExternalStore(store.subscribe, get, get);
}
