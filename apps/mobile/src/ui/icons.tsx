import Svg, { Path } from 'react-native-svg';

const circle = (x: number, y: number, r: number) => `M${x - r} ${y}a${r} ${r} 0 1 0 ${2 * r} 0a${r} ${r} 0 1 0 ${-2 * r} 0z`;
const box = (x: number, y: number, w: number, h: number, r: number) => `M${x + r} ${y}h${w - 2 * r}a${r} ${r} 0 0 1 ${r} ${r}v${h - 2 * r}a${r} ${r} 0 0 1 ${-r} ${r}h${2 * r - w}a${r} ${r} 0 0 1 ${-r} ${-r}v${2 * r - h}a${r} ${r} 0 0 1 ${r} ${-r}z`;

const lines = {
  chats: 'M20 11.500a8 8 0 0 1-11.700 7.100L4 20l1.400-4.100A8 8 0 1 1 20 11.500z',
  calls: 'M7 4h2.500l1.500 4-2 1.500a11 11 0 0 0 5.500 5.500l1.500-2 4 1.500V17a3 3 0 0 1-3 3A14 14 0 0 1 4 7a3 3 0 0 1 3-3z',
  contacts: `${circle(12, 8.5, 3.5)}M5 19.500c.7-3.700 3.400-5.500 7-5.500s6.300 1.800 7 5.500`,
  settings: `M4 7h9M19 7h1M4 17h1M11 17h9${circle(16, 7, 2.5)}${circle(8, 17, 2.5)}`,
  video: `${box(3, 6.5, 12, 11, 2.5)}M15 11l5.500-3.500v9L15 13`,
  videoOff: 'M5.500 6.500A2.500 2.500 0 0 0 3 9v6a2.500 2.500 0 0 0 2.500 2.500h7A2.500 2.500 0 0 0 14.500 16M9.500 6.500h3A2.500 2.500 0 0 1 15 9v2l5.500-3.500v9L17 14.300M4 4l16 16',
  find: `${circle(11, 11, 6.5)}M16 16l4.500 4.500`,
  plus: 'M12 5v14M5 12h14',
  send: 'M4.500 12 4 5l16.500 7L4 19zM4.500 12H12',
  mic: `${box(9, 3.5, 6, 11, 3)}M5.500 11.500a6.500 6.500 0 0 0 13 0M12 18v2.500`,
  micOff: 'M15 9.500v-3a3 3 0 0 0-5.700-1.300M9 9v2.500a3 3 0 0 0 4.500 2.600M5.500 11.500a6.500 6.500 0 0 0 10.300 5.300M18.500 11.500c0 1-.2 1.900-.6 2.700M12 18v2.500M4 4l16 16',
  x: 'M6 6l12 12M18 6 6 18',
  back: 'M14.500 5.500 8 12l6.500 6.500',
  next: 'M9.500 6l6 6-6 6',
  down: 'M6 9.500l6 6 6-6',
  mute: 'M6 16V11a6 6 0 0 1 9.500-4.900M18 11v5H8M10 19.500h4M4 4l16 16',
  out: 'M10 4.500H5.500v15H10M14.500 8l4 4-4 4M18 12H9.500',
  reply: 'M9.500 6 4.500 11l5 5M5 11h8.500a6 6 0 0 1 6 6v1',
  forward: 'M14.500 6l5 5-5 5M19 11h-8.500a6 6 0 0 0-6 6v1',
  edit: 'M5 19l.8-3.800L16 5l3 3L8.800 18.200z',
  del: 'M5 7h14M9.500 7V4.500h5V7M7 7l.8 12.500h8.400L17 7',
  photo: `${box(4, 5, 16, 14, 2.5)}${circle(9, 10, 1.5)}M5 17l5-4 3 2 3-3 4 4`,
  camera: `M4 9.500A2 2 0 0 1 6 7.500h2l1.500-2.500h5L16 7.500h2a2 2 0 0 1 2 2V17a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2z${circle(12, 13, 3.2)}`,
  flip: 'M4.500 10a8 8 0 0 1 14-2.500M19 4v4h-4M19.500 14a8 8 0 0 1-14 2.500M5 20v-4h4',
  doc: 'M7 3.500h7l4 4v13H7zM14 3.500v4h4',
  lap: `${box(5, 5, 14, 10, 1.5)}M3 18.500h18`,
  phone: `${box(7, 3, 10, 18, 2.5)}M11 18h2`,
  lock: `${box(5.5, 10.5, 13, 9, 2)}M8.500 10.500V8a3.500 3.500 0 0 1 7 0v2.500`,
  bell: 'M6 16v-5a6 6 0 0 1 12 0v5l1 1H5zM10 19.500h4',
  group: `${circle(9, 9, 3)}M3.500 18.500c.5-3 2.500-4.500 5.500-4.500s5 1.500 5.500 4.500M15 6.200a3 3 0 0 1 0 5.600M17 14.300c2 .5 3.200 1.900 3.500 4.200`,
  addPerson: `${circle(10, 8.5, 3.5)}M3.500 19.500c.7-3.700 3-5.500 6.500-5.500 1.500 0 2.900.3 4 1M18 14v6M15 17h6`,
  copy: `${box(8.5, 8.5, 11, 11, 2)}M15.500 8.500v-2a2 2 0 0 0-2-2h-7a2 2 0 0 0-2 2v7a2 2 0 0 0 2 2h2`,
  check: 'M5 12.500l4.500 4.500L19 7.500',
  speaker: 'M4.500 9.500v5H8l4.500 4v-13L8 9.500zM15.500 9a4 4 0 0 1 0 6M18 6.500a7.500 7.500 0 0 1 0 11',
  scan: 'M4.500 8.500v-2a2 2 0 0 1 2-2h2M15.500 4.500h2a2 2 0 0 1 2 2v2M19.500 15.500v2a2 2 0 0 1-2 2h-2M8.500 19.500h-2a2 2 0 0 1-2-2v-2M4.500 12h15',
  block: `${circle(12, 12, 7.5)}M6.700 6.700l10.600 10.600`,
  warn: `${circle(12, 12, 8)}M12 8v4.500M12 15.800v.2`,
  clock: `${circle(12, 12, 7.5)}M12 8v4.500l3 1.500`,
  load: 'M12 4.500v11M7.500 11l4.500 4.500 4.500-4.500M5 19.500h14',
  theme: `${circle(12, 12, 7.5)}M12 4.500v15M12 8h5M12 12h7.500M12 16h5`,
  incoming: 'M18 6 7 17M7 9v8h8',
  outgoing: 'M6 18 17 7M9 7h8v8',
} as const;
const solid = {
  play: 'M8 5.500 18.500 12 8 18.500z',
  pause: 'M7.500 5.500h3v13h-3zM13.500 5.500h3v13h-3z',
  end: 'M4 14.500c-1.500-3 3-6 8-6s9.500 3 8 6l-3.500-.8v-2.400a14 14 0 0 0-9 0v2.400z',
  stop: 'M7 7h10v10H7z',
} as const;
export type IconName = keyof typeof lines | keyof typeof solid;

export function Icon({ name, size = 22, color, width = 1.7 }: { name: IconName; size?: number; color: string; width?: number }) {
  const full = name in solid;
  return (
    <Svg width={size} height={size} viewBox="0 0 24 24" fill="none">
      <Path d={full ? solid[name as keyof typeof solid] : lines[name as keyof typeof lines]} fill={full ? color : 'none'} stroke={color} strokeWidth={full ? 1 : width} strokeLinecap="round" strokeLinejoin="round" />
    </Svg>
  );
}
export function Ticks({ two, color, size = 16 }: { two: boolean; color: string; size?: number }) {
  return (
    <Svg width={size} height={(size * 11) / 17} viewBox="0 0 17 11" fill="none">
      <Path d={`M1 6l3.300 3.500L11 1.500${two ? 'M8 8.500l1 1 6.700-8' : ''}`} stroke={color} strokeWidth={1.6} strokeLinecap="round" strokeLinejoin="round" />
    </Svg>
  );
}
