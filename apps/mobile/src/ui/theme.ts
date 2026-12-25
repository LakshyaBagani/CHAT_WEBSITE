import { useColorScheme } from 'react-native';
import { usePrefs } from '../prefs.ts';

const light = {
  dark: false,
  bg: '#FFFFFF', rail: '#F2F4F5', ground: '#ECEFF0', hover: '#F4F6F7', pick: '#E9EDEF', field: '#F1F3F4', line: '#E3E7E9',
  ink: '#111B1F', soft: '#5C6B72', accent: '#0B6B75', accentInk: '#FFFFFF', tint: '#DCEEEE',
  in: '#FFFFFF', out: '#D3ECE9', read: '#1B84DC', end: '#D32F3A', ok: '#1B8A5A', quote: 'rgba(90,110,118,.12)', shade: 'rgba(8,18,22,.45)',
};
export type Colors = typeof light;
const dark: Colors = {
  dark: true,
  bg: '#111A1E', rail: '#182328', ground: '#0A1114', hover: '#182328', pick: '#223036', field: '#1D292E', line: '#223036',
  ink: '#E6ECEE', soft: '#94A4AB', accent: '#46B5BE', accentInk: '#06262A', tint: '#143A3F',
  in: '#1D292E', out: '#0E494F', read: '#5BB8F5', end: '#F0606A', ok: '#23A06B', quote: 'rgba(148,164,171,.14)', shade: 'rgba(0,0,0,.6)',
};
/** The call screen is dark in both themes. */
export const callColors = { ground: '#0E171B', tile: '#1C282D', button: '#26343A', soft: '#A7B6BC', talk: '#46B5BE', end: '#D32F3A', ok: '#1B8A5A' };

export function useColors(): Colors {
  const system = useColorScheme(), { theme } = usePrefs();
  return (theme === 'system' ? system : theme) === 'dark' ? dark : light;
}

// The colour of a name in a group, on light and on dark.
const names: [string, string][] = [
  ['#B0492B', '#F0977C'], ['#1C6FB5', '#7DBBEF'], ['#7A5A12', '#D9B75A'], ['#8A3F8F', '#D79ADB'], ['#3B6E2E', '#93C985'], ['#4B5C9C', '#A6B3E6'], ['#A03560', '#EE92B4'], ['#0B6B75', '#46B5BE'],
];
const faces = ['#5F6FA8', '#8C5E7A', '#4F7F86', '#9A6A45', '#6C7F4C', '#7A6699', '#A3605A', '#567A9C'];
const place = (id: string) => { let h = 0; for (const c of id) h = (h * 31 + c.charCodeAt(0)) >>> 0; return h % 8; };
export const nameColor = (c: Colors, id: string): string => names[place(id)]![c.dark ? 1 : 0];
export const faceColor = (id: string): string => faces[place(id)]!;
