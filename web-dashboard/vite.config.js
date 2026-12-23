import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'

// 本地开发时 /api 代理到 ai-rca；生产由 Nginx 容器同源反代（见 nginx.conf）。
export default defineConfig({
  plugins: [vue()],
  server: {
    port: 5173,
    proxy: {
      '/api': {
        target: 'http://localhost:8000',
        changeOrigin: true,
      },
    },
  },
  build: {
    outDir: 'dist',
    sourcemap: false,
    chunkSizeWarningLimit: 2000,
  },
  test: {
    environment: 'node',
    include: ['tests/**/*.test.js'],
  },
})