import { useMemo } from 'react';
import { View } from 'react-native';
import Svg, { Path } from 'react-native-svg';
import QRCode from 'qrcode/lib/core/qrcode';

export function QrCode({ text, size }: { text: string; size: number }) {
  const { d, n } = useMemo(() => {
    const { modules } = QRCode.create(text, { errorCorrectionLevel: 'M' });
    let d = '';
    for (let y = 0; y < modules.size; y++) for (let x = 0; x < modules.size; x++) if (modules.get(y, x)) d += `M${x} ${y}h1v1h-1z`;
    return { d, n: modules.size };
  }, [text]);
  return <View accessible accessibilityLabel="Code to scan" style={{ backgroundColor: '#fff', padding: 14, borderRadius: 12 }}><Svg width={size} height={size} viewBox={`0 0 ${n} ${n}`}><Path d={d} fill="#111B1F" /></Svg></View>;
}
