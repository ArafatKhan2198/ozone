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

import { expect, test } from '@playwright/test';

const SAMPLE = [
  'const cluster = await recon.call("api_v1_clusterState", {});',
  'const tasks = await recon.call("api_v1_task_status", {});',
  'return { containers: cluster.data.containers, taskCount: tasks.data.length };'
].join('\n');

test.beforeEach(async ({ page }) => {
  await page.route('**/api/v1/features/disabledFeatures', async (route) => {
    await route.fulfill({ json: [] });
  });
  await page.route('**/api/v1/chatbot/health', async (route) => {
    await route.fulfill({ json: { enabled: false, llmClientAvailable: false } });
  });
  await page.route('**/api/v1/clusterState', async (route) => {
    await route.fulfill({ json: { containers: 7 } });
  });
  await page.route('**/api/v1/task/status', async (route) => {
    await route.fulfill({ json: [{ taskName: 'a' }, { taskName: 'b' }] });
  });
});

test('sample program joins two mocked Recon responses', async ({ page }) => {
  await page.goto('/#/CodeModeSpike');
  await page.getByTestId('code-input').fill(SAMPLE);
  await page.getByTestId('code-run').click();
  await expect(page.getByTestId('code-result')).toContainText('"containers": 7');
  await expect(page.getByTestId('code-result')).toContainText('"taskCount": 2');
});

test('the program sees no network, cookies or storage in the real worker', async ({ page }) => {
  await page.goto('/#/CodeModeSpike');
  await page.evaluate(() => {
    sessionStorage.setItem('probe', 'page-secret');
    document.cookie = 'probe=page-secret';
  });
  const names = ['fetch', 'XMLHttpRequest', 'WebSocket', 'document', 'localStorage', 'sessionStorage',
    'indexedDB', 'navigator', 'postMessage', 'importScripts'];
  await page.getByTestId('code-input').fill(
    `return {${names.map((name) => ` ${name}: typeof ${name}`).join(',')} };`
  );
  await page.getByTestId('code-run').click();
  const result = page.getByTestId('code-result');
  for (const name of names) {
    await expect(result).toContainText(`"${name}": "undefined"`);
  }
  await expect(result).not.toContainText('page-secret');
});

test('the program cannot reach worker or module APIs of the real worker', async ({ page }) => {
  await page.goto('/#/CodeModeSpike');
  await page.getByTestId('code-input').fill([
    'const names = ["Worker", "SharedWorker", "importScripts", "WebAssembly", "self", "postMessage",',
    '  "close", "caches", "crypto", "BroadcastChannel", "EventSource", "Notification"];',
    'const seen = {};',
    'for (const name of names) { seen[name] = typeof globalThis[name]; }',
    'let dynamicImport = "loaded";',
    'try { await import("/api/v1/datanodes"); } catch (e) { dynamicImport = "blocked"; }',
    'return { seen, dynamicImport };'
  ].join('\n'));
  await page.getByTestId('code-run').click();
  const result = page.getByTestId('code-result');
  await expect(result).toContainText('"dynamicImport": "blocked"');
  for (const name of ['Worker', 'SharedWorker', 'importScripts', 'WebAssembly', 'self', 'postMessage', 'close',
    'caches', 'BroadcastChannel', 'EventSource']) {
    await expect(result).toContainText(`"${name}": "undefined"`);
  }
});

test('a memory bomb ends the run and the page stays responsive', async ({ page }) => {
  await page.goto('/#/CodeModeSpike');
  await page.evaluate(() => {
    (window as unknown as { __ticks: number }).__ticks = 0;
    window.setInterval(() => {
      (window as unknown as { __ticks: number }).__ticks += 1;
    }, 50);
  });
  await page.getByTestId('code-input').fill('let s = "x"; while (true) { s = s + s; }');
  await page.getByTestId('code-run').click();
  await expect(page.getByTestId('code-result')).toContainText(/memory|interrupt|too long/i, { timeout: 15000 });
  const before = await page.evaluate(() => (window as unknown as { __ticks: number }).__ticks);
  await page.waitForFunction((ticks) => (window as unknown as { __ticks: number }).__ticks > ticks + 2, before);
});

test('a tight loop is interrupted and the page stays responsive', async ({ page }) => {
  await page.goto('/#/CodeModeSpike');
  await page.evaluate(() => {
    (window as unknown as { __ticks: number }).__ticks = 0;
    window.setInterval(() => {
      (window as unknown as { __ticks: number }).__ticks += 1;
    }, 50);
  });
  await page.getByTestId('code-input').fill('while (true) {}');
  await page.getByTestId('code-run').click();
  await page.waitForFunction(() => (window as unknown as { __ticks: number }).__ticks > 3);
  await expect(page.getByTestId('code-result')).toContainText(/interrupt/i, { timeout: 10000 });
});

test('Stop terminates the worker', async ({ page }) => {
  await page.goto('/#/CodeModeSpike');
  await page.getByTestId('code-input').fill('while (true) {}');
  await page.getByTestId('code-run').click();
  await page.getByTestId('code-stop').click();
  await expect(page.getByTestId('code-result')).toContainText('Stopped');
});
test('the real worker cannot spawn workers, import modules or call Recon on its own', async ({ page }) => {
  const reconRequests: string[] = [];
  page.on('request', (request) => {
    if (request.url().includes('/api/v1/datanodes')) {
      reconRequests.push(request.url());
    }
  });
  await page.goto('/#/CodeModeSpike');
  await page.getByTestId('code-input').fill([
    'let imported = "loaded";',
    'try { await import("/api/v1/datanodes"); } catch (e) { imported = "blocked"; }',
    'let spawned = typeof Worker + typeof SharedWorker + typeof self + typeof close;',
    'return { imported, spawned };'
  ].join('\n'));
  await page.getByTestId('code-run').click();

  const result = page.getByTestId('code-result');
  await expect(result).toContainText('"imported": "blocked"');
  await expect(result).toContainText('"spawned": "undefinedundefinedundefinedundefined"');
  expect(reconRequests).toEqual([]);
});
