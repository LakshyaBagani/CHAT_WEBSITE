import { AsYouType, getCountryCallingCode, parsePhoneNumberFromString, type CountryCode } from 'libphonenumber-js/min';
import { getLocales } from 'expo-localization';

const time = new Intl.DateTimeFormat(undefined, { hour: 'numeric', minute: '2-digit' });
const weekday = new Intl.DateTimeFormat(undefined, { weekday: 'long' });
const date = new Intl.DateTimeFormat(undefined, { day: 'numeric', month: 'short', year: 'numeric' });
const dayStart = (at: number) => new Date(at).setHours(0, 0, 0, 0);
/** Whole days between a time and today. Clocks may change on a day, so it rounds. */
const daysAgo = (at: number) => Math.round((dayStart(Date.now()) - dayStart(at)) / 86_400_000);

export const timeOf = (at: number): string => time.format(at);
export const sameDay = (a: number, b: number): boolean => dayStart(a) === dayStart(b);
export function dayOf(at: number): string {
  const d = daysAgo(at);
  return d <= 0 ? 'Today' : d === 1 ? 'Yesterday' : d < 7 ? weekday.format(at) : date.format(at);
}
export const shortTime = (at: number): string => (daysAgo(at) <= 0 ? timeOf(at) : dayOf(at));
export const dayAndTime = (at: number): string => { const d = dayOf(at); return `${daysAgo(at) < 2 ? d.toLowerCase() : d} at ${timeOf(at)}`; };
export const sizeOf = (bytes: number): string => (bytes < 1000 ? `${bytes} B` : bytes < 1e6 ? `${Math.round(bytes / 1000)} KB` : bytes < 1e9 ? `${(bytes / 1e6).toFixed(1)} MB` : `${(bytes / 1e9).toFixed(1)} GB`);

const region = (getLocales()[0]?.regionCode ?? 'US') as CountryCode;
export const homePrefix = (): string => { try { return `+${getCountryCallingCode(region)} `; } catch { return '+'; } };
export const whileTyping = (text: string): string => new AsYouType().input(`+${text.replace(/\D/g, '')}`);
/** The number as the server wants it (E.164), or null. A number without + belongs to the country of this phone. */
export function toNumber(text: string): string | null {
  const n = parsePhoneNumberFromString(text, region);
  return n?.isPossible() ? n.number : null;
}
export const showNumber = (phone: string): string => parsePhoneNumberFromString(phone)?.formatInternational() ?? phone;
export const errorText = (e: unknown): string => (e instanceof Error && e.message ? e.message : 'Something went wrong. Try again.');

const demoAreas = [202, 212, 213, 303, 305, 312, 404, 415, 512, 617, 702, 713];
/** A number that nobody can own: +1 xxx 555 01xx is kept for examples. */
export const demoNumber = (random = Math.random): string => `+1${demoAreas[Math.floor(random() * demoAreas.length)]}55501${String(Math.floor(random() * 100)).padStart(2, '0')}`;
