import { deleteDatabaseAsync, openDatabaseAsync } from 'expo-sqlite';
import type { Sql } from './storage.ts';

export async function openDatabase(userId: string): Promise<Sql> {
  const name = `chats-${userId}.db`;
  const db = await openDatabaseAsync(name);
  return {
    exec: (sql) => db.execAsync(sql),
    run: async (sql, params) => { await db.runAsync(sql, params); },
    all: (sql, params) => db.getAllAsync(sql, params),
    transaction: (f) => db.withTransactionAsync(f),
    remove: async () => { await db.closeAsync(); await deleteDatabaseAsync(name); },
  };
}
