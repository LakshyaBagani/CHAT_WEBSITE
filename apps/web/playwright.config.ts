import { defineConfig } from '@playwright/test';

// A real browser against the local backend. Camera and microphone are Chrome's test devices.
export default defineConfig({
  testDir: 'test/live', timeout: 60_000, expect: { timeout: 12_000 }, workers: 4, fullyParallel: true, reporter: 'list',
  use: {
    baseURL: 'http://localhost:3000', channel: process.env.CHAT_BROWSER ?? 'chrome', viewport: { width: 1280, height: 800 }, actionTimeout: 12_000, trace: 'retain-on-failure',
    permissions: ['microphone', 'camera', 'clipboard-read', 'clipboard-write'],
    launchOptions: { args: ['--use-fake-device-for-media-stream', '--use-fake-ui-for-media-stream', '--autoplay-policy=no-user-gesture-required'] },
  },
  webServer: { command: 'npx vite build && npx vite preview', url: 'http://localhost:3000', reuseExistingServer: true },
});
