import { test, expect } from '@playwright/test'

const STAFF_URL = 'http://localhost:5173'
const CUSTOMER_URL = 'http://localhost:5174'

const STAFF_EMAIL = 'agent@hospital.demo'
const STAFF_PASSWORD = 'demo'
const QUEUE_ID = process.env.TEST_QUEUE_ID ?? ''

test('customer joins queue → staff calls next → customer sees TOKEN_CALLED', async ({ browser }) => {
  test.skip(!QUEUE_ID, 'TEST_QUEUE_ID not set — run: export TEST_QUEUE_ID=$(curl http://localhost:8091/v1/queues | jq -r .data[0].id)')

  const staffCtx = await browser.newContext()
  const customerCtx = await browser.newContext()

  const staffPage = await staffCtx.newPage()
  const customerPage = await customerCtx.newPage()

  // Staff logs in
  await staffPage.goto(`${STAFF_URL}/login`)
  await staffPage.fill('input[type="email"]', STAFF_EMAIL)
  await staffPage.fill('input[type="password"]', STAFF_PASSWORD)
  await staffPage.click('button[type="submit"]')
  await staffPage.waitForURL(`${STAFF_URL}/dashboard`)

  // Customer joins anonymously
  await customerPage.goto(`${CUSTOMER_URL}/queue/${QUEUE_ID}`)
  await customerPage.click('text=Join Now (Anonymous)')
  await customerPage.waitForURL(/\/token\//)

  const tokenNumber = await customerPage.locator('h1').first().textContent()
  expect(tokenNumber).toMatch(/T-\d+/)

  // Staff clicks Call Next
  await staffPage.click('button:has-text("Call Next")')

  // Customer sees "Your turn!" within 3 seconds (WebSocket delivery)
  await expect(customerPage.locator('text=Your turn!')).toBeVisible({ timeout: 3000 })

  await staffCtx.close()
  await customerCtx.close()
})
