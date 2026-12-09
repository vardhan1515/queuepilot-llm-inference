import { defineConfig } from 'vite'

export default defineConfig({
  base: '/console/',
  build: { license: { fileName: 'third-party-licenses.md' } },
})
