// The part of the package without canvas and Node code.
declare module 'qrcode/lib/core/qrcode' {
  const QRCode: { create(text: string, options?: { errorCorrectionLevel?: 'L' | 'M' | 'Q' | 'H' }): { modules: { size: number; get(row: number, column: number): number } } };
  export default QRCode;
}
