import { test, expect } from '@playwright/test'

const CUSTOMER_URL = 'http://localhost:5174'
const QUEUE_ID = process.env.TEST_QUEUE_ID ?? ''

test('anonymous customer cancels token', async ({ page }) => {
  test.skip(!QUEUE_ID, 'TEST_QUEUE_ID not set')

  await page.goto(`${CUSTOMER_URL}/queue/${QUEUE_ID}`)
  await page.click('text=Join Now (Anonymous)')
  await page.waitForURL(/\/token\//)

  page.on('dialog', dialog => dialog.accept())
  await page.click('text=Cancel my place')
  await page.waitForURL(`${CUSTOMER_URL}/cancelled`)
  await expect(page.locator('text=Token Cancelled')).toBeVisible()
})
