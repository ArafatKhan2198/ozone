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

import axios from 'axios';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { LIMITS } from '@/v2/constants/dashboards.constants';
import { makeSubstituteContext } from '@/v2/pages/dashboards/utils/promql';
import { queryInstant } from '@/v2/pages/dashboards/utils/queryClient';

const time = { from: 'now-1h', to: 'now' };
const ctx = makeSubstituteContext(time, {});

type Pending = { url: string; signal: AbortSignal; resolve: (v: unknown) => void };

function mockAxios(): Pending[] {
  const pending: Pending[] = [];
  vi.spyOn(axios, 'get').mockImplementation(((url: string, cfg: { signal: AbortSignal }) =>
    new Promise<unknown>((resolve, reject) => {
      cfg.signal.addEventListener('abort', () => reject(new axios.CanceledError('canceled')));
      pending.push({ url, signal: cfg.signal, resolve });
    })) as typeof axios.get);
  return pending;
}

const ok = { status: 200, data: { status: 'success', data: { resultType: 'vector', result: [] } } };

afterEach(() => {
  vi.restoreAllMocks();
});

describe('queryClient shared requests', () => {
  it('one panel aborting does not cancel another panel waiting for the same query', async () => {
    const pending = mockAxios();
    const first = new AbortController();
    const second = new AbortController();
    const p1 = queryInstant('up', ctx, time, first.signal);
    const p2 = queryInstant('up', ctx, time, second.signal);
    expect(pending.length).toBe(1);
    first.abort();
    await expect(p1).rejects.toMatchObject({ name: 'CanceledError' });
    expect(pending[0].signal.aborted).toBe(false);
    pending[0].resolve(ok);
    await expect(p2).resolves.toMatchObject({ status: 'success' });
  });

  it('aborts the request when the last caller stops waiting', async () => {
    const pending = mockAxios();
    const only = new AbortController();
    const p = queryInstant('up2', ctx, time, only.signal);
    only.abort();
    await expect(p).rejects.toMatchObject({ name: 'CanceledError' });
    expect(pending[0].signal.aborted).toBe(true);
  });

  it('runs at most the configured number of requests at once', async () => {
    const pending = mockAxios();
    const calls = Array.from({ length: 6 }, (_, i) => queryInstant(`m${i}`, ctx, time));
    expect(pending.length).toBe(LIMITS.MAX_CONCURRENT_QUERIES);
    pending.slice(0, 4).forEach((p) => p.resolve(ok));
    await vi.waitFor(() => expect(pending.length).toBe(6));
    pending.slice(4).forEach((p) => p.resolve(ok));
    await Promise.all(calls);
  });

  it('turns a 502 into the Prometheus error text', async () => {
    vi.spyOn(axios, 'get').mockResolvedValue({ status: 502, data: { status: 'error', error: 'bad query' } });
    await expect(queryInstant('broken', ctx, time)).rejects.toMatchObject({ message: 'bad query', status: 502 });
  });
});
