import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';
import cssInjectedByJs from 'vite-plugin-css-injected-by-js';
import { resolve } from 'path';

export default defineConfig({
  plugins: [react(), cssInjectedByJs()],
  base: '/assistant/ui/',
  build: {
    lib: {
      entry: resolve(__dirname, 'src/widget.tsx'),
      name: 'AirflowAssistantWidget',
      fileName: () => 'widget.js',
      formats: ['iife'],
    },
    outDir: '../backend/assistant_plugin/static',
    emptyOutDir: false,
    rollupOptions: {
      output: {
        inlineDynamicImports: true,
      },
    },
  },
});
