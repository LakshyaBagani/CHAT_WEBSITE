import path from 'node:path';
import { defineConfig } from 'vitest/config';

export default defineConfig({
  resolve: { alias: { '@chat/core': path.resolve(import.meta.dirname, '../core/src/index.ts') } },
  test: { include: ['test/**/*.test.ts'] },
});
