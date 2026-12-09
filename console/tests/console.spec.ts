import { readFile } from 'node:fs/promises'
import { expect, test } from '@playwright/test'

test('connect, manage workers, simulate and export a persisted run', async ({ page }, info) => {
  await page.goto('/console/')
  await expect(page.getByRole('heading', { name: 'Overview' })).toBeVisible()
  await page.getByLabel('Admin key').fill('console-admin-fixture')
  await page.getByRole('button', { name: 'Connect' }).click()
  await expect(page.getByText('Ready workers')).toBeVisible()

  await page.getByRole('button', { name: 'Workers', exact: true }).click()
  await page.getByRole('button', { name: 'Drain mock' }).click()
  await expect(page.getByRole('cell', { name: 'Draining' })).toBeVisible()
  await page.getByRole('button', { name: 'Resume mock' }).click()
  await expect(page.getByRole('cell', { name: 'Healthy' })).toBeVisible()

  await page.getByRole('button', { name: 'Experiment Builder' }).focus()
  await page.keyboard.press('Enter')
  await page.getByLabel('Requests', { exact: true }).fill('12')
  await page.getByRole('button', { name: 'Run simulation' }).click()
  await expect(page.getByRole('heading', { name: 'Experiment Results' })).toBeVisible()
  await expect(page.getByRole('heading', { name: 'Latency' })).toBeVisible()
  await expect(page.getByText('12', { exact: true }).first()).toBeVisible()
  const selected = await page.getByLabel('Experiment run').inputValue()

  const jsonLoaded = page.waitForEvent('download')
  await page.getByRole('button', { name: 'Download JSON' }).click()
  const exported = await jsonLoaded
  const data = JSON.parse(await readFile((await exported.path())!, 'utf-8'))
  expect(data.id).toBe(selected)
  expect(data.summary.offered).toBe(12)
  expect(data.manifest.trace_sha256).toMatch(/^[a-f0-9]{64}$/)

  const csvLoaded = page.waitForEvent('download')
  await page.getByRole('button', { name: 'Download CSV' }).click()
  const csv = await csvLoaded
  expect(await readFile((await csv.path())!, 'utf-8')).toContain('offered,12')
  if (process.env.QUEUEPILOT_CONSOLE_RECORD) {
    await page.screenshot({ path: info.outputPath('results.png'), fullPage: true })
  }
})
