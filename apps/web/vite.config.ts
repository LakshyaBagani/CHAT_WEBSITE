import react from '@vitejs/plugin-react';
import { defineConfig } from 'vite';

// The page and the gateway have the same address, so the login cookies work and nothing needs CORS.
const gateway = process.env.CHAT_GATEWAY ?? 'http://localhost:18080';
const server = { port: 3000, strictPort: true, proxy: { '/v1': { target: gateway, ws: true } } };

export default defineConfig({ plugins: [react()], server, preview: server, build: { target: 'es2022' } });
