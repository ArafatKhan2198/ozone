/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to You under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { generate, type GenerateEvent } from '@/v2/pages/dashboards/utils/agent';

function mockStream(chunks: string[]) {
  let i = 0;
  vi.stubGlobal(
    'fetch',
    vi.fn(() =>
      Promise.resolve({
        ok: true,
        body: {
          getReader: () => ({
            read: async () => {
              if (i >= chunks.length) {
                return { done: true, value: undefined };
              }
              const value = new TextEncoder().encode(chunks[i]);
              i += 1;
              return { done: false, value };
            },
          }),
        },
      }),
    ) as unknown as typeof fetch,
  );
}

beforeEach(() => {
  vi.stubGlobal('localStorage', {
    getItem: vi.fn(() => null),
    setItem: vi.fn(),
    removeItem: vi.fn(),
  });
});

afterEach(() => {
  vi.unstubAllGlobals();
});

describe('agent generate stream', () => {
  it('parses an NDJSON line split across two chunks once', async () => {
    const line = JSON.stringify({ event: 'step', text: 'analyst running' });
    const splitAt = 14;
    mockStream([line.slice(0, splitAt), `${line.slice(splitAt)}\n`]);
    const events: GenerateEvent[] = [];
    const outcome = await generate('test', (ev) => events.push(ev), new AbortController().signal);
    expect(events).toEqual([{ event: 'step', text: 'analyst running' }]);
    expect(outcome).toBe('incomplete');
  });

  it('returns incomplete when the stream ends without done or error', async () => {
    const line = `${JSON.stringify({ event: 'step', text: 'still working' })}\n`;
    mockStream([line]);
    const events: GenerateEvent[] = [];
    const outcome = await generate('test', (ev) => events.push(ev), new AbortController().signal);
    expect(events).toHaveLength(1);
    expect(outcome).toBe('incomplete');
  });
});