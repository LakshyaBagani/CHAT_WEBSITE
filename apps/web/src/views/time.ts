const day = 24 * 3600_000;
const start = (t: number) => new Date(t).setHours(0, 0, 0, 0);
const daysAgo = (t: number, now = Date.now()) => Math.round((start(now) - start(t)) / day);

export const hour = (t: number): string => new Date(t).toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' });
export function dayName(t: number): string {
  const n = daysAgo(t);
  if (n <= 0) return 'Today';
  if (n === 1) return 'Yesterday';
  if (n < 7) return new Date(t).toLocaleDateString([], { weekday: 'long' });
  return new Date(t).toLocaleDateString([], { day: 'numeric', month: 'long', year: 'numeric' });
}
/** For lists: the hour of today, else the day. */
export function shortTime(t: number): string {
  const n = daysAgo(t);
  return n <= 0 ? hour(t) : n < 7 ? dayName(t) : new Date(t).toLocaleDateString([], { day: 'numeric', month: 'numeric', year: '2-digit' });
}
const lower = (s: string) => (/^(Today|Yesterday)$/.test(s) ? s.toLowerCase() : s);
export const when = (t: number): string => `${lower(dayName(t))} at ${hour(t)}`;
export const sameDay = (a: number, b: number): boolean => start(a) === start(b);
export const size = (bytes: number): string => (bytes < 1000 ? `${bytes} B` : bytes < 1e6 ? `${Math.round(bytes / 1000)} KB` : bytes < 1e9 ? `${(bytes / 1e6).toFixed(1)} MB` : `${(bytes / 1e9).toFixed(1)} GB`);
