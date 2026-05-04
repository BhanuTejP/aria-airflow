import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

export default defineConfig({
  plugins: [react()],
  base: '/assistant/ui/',
  build: {
    outDir: '../backend/assistant_plugin/static',
    emptyOutDir: true,
  },
  server: {
    proxy: {
      '/assistant': 'http://localhost:8080',
    },
  },
  test: {
    environment: 'jsdom',
    globals: true,
    setupFiles: [],
  },
});
