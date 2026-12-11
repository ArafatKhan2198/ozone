/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import axios, { AxiosError } from 'axios';
import { LIMITS } from '@/v2/constants/dashboards.constants';
import {
  makeSubstituteContext,
  substitute,
  timeWindowUnix,
  type SubstituteContext,
} from '@/v2/pages/dashboards/utils/promql';

export type QueryError = { message: string; status?: number };

export type PromMatrix = {
  status: string;
  data: { resultType: string; result: { metric: Record<string, string>; values: [number, string][] }[] };
};

export type PromVector = {
  status: string;
  data: { resultType: string; result: { metric: Record<string, string>; value: [number, string] }[] };
};

type InFlight = { promise: Promise<unknown>; controller: AbortController; refs: number };

const inFlight = new Map<string, InFlight>();
let active = 0;
const queue: (() => void)[] = [];

function runQueued<T>(fn: () => Promise<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    const run = () => {
      active += 1;
      fn()
        .then(resolve, reject)
        .finally(() => {
          active -= 1;
          const next = queue.shift();
          if (next) next();
        });
    };
    if (active < LIMITS.MAX_CONCURRENT_QUERIES) {
      run();
    } else {
      queue.push(run);
    }
  });
}

async function fetchProm<T>(url: string, signal: AbortSignal): Promise<T> {
  try {
    const res = await axios.get<T>(url, { signal, validateStatus: () => true });
    if (res.status >= 400) {
      const body = res.data as { error?: string };
      throw { message: body?.error || `HTTP ${res.status}`, status: res.status } as QueryError;
    }
    return res.data;
  } catch (e) {
    if (axios.isCancel(e) || (e as QueryError).status !== undefined) {
      throw e;
    }
    throw { message: (e as AxiosError).message || 'network error' } as QueryError;
  }
}

// One fetch per URL, shared by every caller. The fetch has its own controller and is aborted only when the last
// caller stops waiting, so one panel's cancel cannot cancel another panel's data.
function promGet<T>(url: string, signal?: AbortSignal): Promise<T> {
  let entry = inFlight.get(url);
  if (!entry) {
    const controller = new AbortController();
    const created: InFlight = {
      controller,
      refs: 0,
      promise: runQueued(() => fetchProm<T>(url, controller.signal)).finally(() => {
        if (inFlight.get(url) === created) inFlight.delete(url);
      }),
    };
    created.promise.catch(() => undefined);
    inFlight.set(url, created);
    entry = created;
  }
  const shared = entry;
  shared.refs += 1;
  return new Promise<T>((resolve, reject) => {
    const onAbort = () => {
      shared.refs -= 1;
      if (shared.refs <= 0) {
        if (inFlight.get(url) === shared) inFlight.delete(url);
        shared.controller.abort();
      }
      reject(new axios.CanceledError('canceled'));
    };
    if (signal?.aborted) {
      onAbort();
      return;
    }
    signal?.addEventListener('abort', onAbort, { once: true });
    shared.promise.then(
      (v) => {
        signal?.removeEventListener('abort', onAbort);
        resolve(v as T);
      },
      (err) => {
        signal?.removeEventListener('abort', onAbort);
        reject(err);
      },
    );
  });
}

function metricsUrl(api: string, params: Record<string, string>): string {
  const qs = Object.entries(params)
    .map(([k, v]) => `${encodeURIComponent(k)}=${encodeURIComponent(v)}`)
    .join('&');
  return `/api/v1/metrics/${api}?${qs}`;
}

export async function queryRange(
  expr: string,
  ctx: SubstituteContext,
  time: { from: string; to: string },
  signal?: AbortSignal,
): Promise<PromMatrix> {
  const sub = substitute(expr, ctx);
  const { start, end } = timeWindowUnix(time, ctx.step);
  const url = metricsUrl('query_range', {
    query: sub,
    start: String(start),
    end: String(end),
    step: String(ctx.step),
  });
  return promGet<PromMatrix>(url, signal);
}

export async function queryInstant(
  expr: string,
  ctx: SubstituteContext,
  time: { from: string; to: string },
  signal?: AbortSignal,
): Promise<PromVector> {
  const sub = substitute(expr, ctx);
  const { end } = timeWindowUnix(time, ctx.step);
  const url = metricsUrl('query', { query: sub, time: String(end) });
  return promGet<PromVector>(url, signal);
}

export async function seriesValues(
  metric: string,
  label: string,
  time: { from: string; to: string },
  signal?: AbortSignal,
): Promise<string[]> {
  const ctx = makeSubstituteContext(time, {});
  const { start, end } = timeWindowUnix(time, ctx.step);
  const url = metricsUrl('series', {
    'match[]': metric,
    start: String(start),
    end: String(end),
  });
  const data = await promGet<{ data: Record<string, string>[] }>(url, signal);
  const vals = new Set<string>();
  for (const s of data.data ?? []) {
    if (s[label] !== undefined) vals.add(String(s[label]));
  }
  return [...vals].sort();
}

export async function promUp(signal?: AbortSignal): Promise<{ up: number; total: number }> {
  const url = metricsUrl('query', { query: 'up' });
  const data = await promGet<PromVector>(url, signal);
  let up = 0;
  let total = 0;
  for (const r of data.data?.result ?? []) {
    total += 1;
    if (parseFloat(r.value[1]) === 1) up += 1;
  }
  return { up, total };
}