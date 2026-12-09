import { defineConfig } from '@playwright/test'

export default defineConfig({
  testDir: 'tests',
  testIgnore: '**/demo.spec.ts',
  workers: 1,
  timeout: 45_000,
  use: {
    baseURL: 'http://127.0.0.1:8077',
    screenshot: 'only-on-failure',
    video: process.env.QUEUEPILOT_CONSOLE_RECORD ? 'on' : 'retain-on-failure',
    launchOptions: { slowMo: process.env.QUEUEPILOT_CONSOLE_RECORD ? 380 : 0 },
  },
  webServer: {
    command: 'uv run --locked python scripts/console_fixture.py',
    cwd: '..',
    url: 'http://127.0.0.1:8077/health/ready',
    timeout: 30_000,
  },
})
