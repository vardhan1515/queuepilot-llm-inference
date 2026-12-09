import { defineConfig } from '@playwright/test'

const python = process.env.QUEUEPILOT_DEMO_PYTHON

export default defineConfig({
  testDir: 'tests',
  testMatch: '**/demo.spec.ts',
  workers: 1,
  timeout: 45_000,
  use: { baseURL: 'http://127.0.0.1:8087', screenshot: 'only-on-failure' },
  webServer: {
    command: `${python ? `"${python}"` : 'uv run --locked python'} -m queuepilot demo --port 8087`,
    cwd: '..',
    url: 'http://127.0.0.1:8087/health/ready',
    timeout: 30_000,
  },
})
