/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import { expect, Page, test } from '@playwright/test';

const PROGRAM = [
  'const nodes = await recon.call("api_v1_datanodes", {});',
  'return { total: nodes.data.totalCount };'
].join('\n');

async function mockCodeModeServer(page: Page, calls: { generate: number; tool: number; summarize: number }) {
  await page.route('**/api/v1/features/disabledFeatures', async (route) => {
    await route.fulfill({ json: [] });
  });
  await page.route('**/api/v1/chatbot/health', async (route) => {
    await route.fulfill({ json: { enabled: true, llmClientAvailable: true, codeModeEnabled: true } });
  });
  await page.route('**/api/v1/chatbot/models', async (route) => {
    await route.fulfill({ json: { models: ['gemini-2.5-flash'] } });
  });
  await page.route('**/api/v1/chatbot/code/generate', async (route) => {
    calls.generate += 1;
    const query = route.request().postDataJSON().query as string;
    if (query.startsWith('What is')) {
      await route.fulfill({ json: { kind: 'answer', response: 'Ozone is an object store.', success: true } });
      return;
    }
    await route.fulfill({ json: { kind: 'code', executionId: 'e1', code: PROGRAM } });
  });
  await page.route('**/api/v1/chatbot/code/summarize', async (route) => {
    calls.summarize += 1;
    await route.fulfill({ json: { response: 'There are 4 datanodes.', success: true } });
  });
}

async function openWithCodeModeOn(page: Page) {
  await page.goto('/#/Assistant');
  await expect(page.locator('text=Welcome to Recon AI')).toBeVisible();
  // Code Mode is on by default.
}

test('Code Mode runs the program in the sandbox and shows the answer and program', async ({ page }) => {
  const calls = { generate: 0, tool: 0, summarize: 0 };
  await mockCodeModeServer(page, calls);
  await page.route('**/api/v1/chatbot/code/tool', async (route) => {
    calls.tool += 1;
    await route.fulfill({ json: { data: { totalCount: 4 }, next: null, truncated: false, recordsProcessed: 4 } });
  });
  await openWithCodeModeOn(page);

  await page.fill('textarea', 'How many datanodes?');
  await page.keyboard.press('Enter');

  await expect(page.getByText('There are 4 datanodes.')).toBeVisible();
  await page.getByText('Program (1 tool call)', { exact: true }).click();
  await expect(page.locator('.message-program-tools')).toContainText('api_v1_datanodes × 1');
  await expect(page.locator('.message-program pre')).toContainText('api_v1_datanodes');
  await expect(page.locator('.code-mode-partial-warning')).toHaveCount(0);
  expect(calls).toEqual({ generate: 1, tool: 1, summarize: 1 });
});

test('Code Mode answers a general question without running a program', async ({ page }) => {
  const calls = { generate: 0, tool: 0, summarize: 0 };
  await mockCodeModeServer(page, calls);
  await openWithCodeModeOn(page);

  await page.fill('textarea', 'What is Ozone?');
  await page.keyboard.press('Enter');

  await expect(page.getByText('Ozone is an object store.')).toBeVisible();
  await expect(page.locator('.message-program')).toHaveCount(0);
  expect(calls.tool + calls.summarize).toBe(0);
});

test('Stop during a tool call ends the run without a summary', async ({ page }) => {
  const calls = { generate: 0, tool: 0, summarize: 0 };
  await mockCodeModeServer(page, calls);
  await page.route('**/api/v1/chatbot/code/tool', async (route) => {
    calls.tool += 1;
    await new Promise((resolve) => setTimeout(resolve, 5000));
    await route.abort().catch(() => undefined);
  });
  await openWithCodeModeOn(page);

  await page.fill('textarea', 'How many datanodes?');
  await page.keyboard.press('Enter');
  await expect.poll(() => calls.tool).toBe(1);
  await page.locator('.stop-btn').click();

  await expect(page.locator('.send-btn')).toBeVisible();
  await expect(page.getByText('There are 4 datanodes.')).toHaveCount(0);
  expect(calls.summarize).toBe(0);
});

test('A page that blocks workers shows the sandbox message and does not repair', async ({ page }) => {
  const calls = { generate: 0, tool: 0, summarize: 0 };
  await mockCodeModeServer(page, calls);
  // The operator's Content-Security-Policy forbids workers, so the sandbox cannot start.
  await page.route('**/', async (route) => {
    if (route.request().resourceType() !== 'document') {
      await route.continue();
      return;
    }
    const response = await route.fetch();
    await route.fulfill({
      response,
      headers: { ...response.headers(), 'content-security-policy': "worker-src 'none'" }
    });
  });
  await openWithCodeModeOn(page);

  await page.fill('textarea', 'How many datanodes?');
  await page.keyboard.press('Enter');

  await expect(page.getByText(/could not start its sandbox/)).toBeVisible();
  expect(calls).toEqual({ generate: 1, tool: 0, summarize: 0 });
});
