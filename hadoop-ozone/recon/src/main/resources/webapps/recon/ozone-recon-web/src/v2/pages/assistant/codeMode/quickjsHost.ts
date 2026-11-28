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

import baseVariant from '@jitl/quickjs-wasmfile-release-sync';
import wasmUrl from '@jitl/quickjs-wasmfile-release-sync/wasm?url';
import {
  newQuickJSWASMModuleFromVariant,
  newVariant,
  QuickJSContext,
  QuickJSDeferredPromise,
  QuickJSHandle,
  QuickJSRuntime,
  QuickJSWASMModule
} from 'quickjs-emscripten-core';
import { GUEST_PRELUDE } from './guestPrelude';
import { GuestLimits, SANDBOX_UNAVAILABLE } from './protocol';

/** JSON value the guest is allowed to exchange with the host. */
type HostCall = (name: string, args: unknown) => Promise<unknown>;

interface GuestRun {
  result: unknown;
  logs: string[];
  logsTruncated: boolean;
  guestCpuMs: number;
}

const DEFAULT_MEMORY = 256 * 1024 * 1024;
const DEFAULT_STACK = 320 * 1024;
const DEFAULT_SLICE_MS = 2000;
const DEFAULT_TOTAL_CPU_MS = 120000;
const DEFAULT_MAX_RESULT = 64 * 1024;
const DEFAULT_MAX_LOG_LINES = 200;
const DEFAULT_MAX_LOG_CHARS = 16 * 1024;

let modulePromise: Promise<QuickJSWASMModule> | undefined;

function loadModule(): Promise<QuickJSWASMModule> {
  if (!modulePromise) {
    // Vitest resolves `?url` to a path the runtime cannot open. The browser needs
    // that URL, because the dev server answers the package's default WASM path with HTML.
    const variant = import.meta.env.MODE === 'test'
      ? baseVariant
      : newVariant(baseVariant, {
        wasmLocation: wasmUrl
      });
    modulePromise = newQuickJSWASMModuleFromVariant(variant).catch((error: unknown) => {
      // Do not cache the failure: a later run can try again once the page allows WebAssembly.
      modulePromise = undefined;
      throw new Error(`${SANDBOX_UNAVAILABLE}: ${error instanceof Error ? error.message : String(error)}`);
    });
  }
  return modulePromise;
}

/**
 * Runs one guest program inside a fresh QuickJS runtime.
 * The only host function is recon.call. fetch, the DOM and importScripts are not installed.
 * Time spent waiting on the host is not counted against the guest CPU budget.
 */
export async function runGuest(
  code: string,
  hostCall: HostCall,
  limits: GuestLimits = {}
): Promise<GuestRun> {
  const QuickJS = await loadModule();
  const runtime = QuickJS.newRuntime();
  runtime.setMemoryLimit(limits.memoryBytes ?? DEFAULT_MEMORY);
  runtime.setMaxStackSize(limits.stackBytes ?? DEFAULT_STACK);
  const sliceMs = limits.sliceMs ?? DEFAULT_SLICE_MS;
  const totalCpuMs = limits.totalCpuMs ?? DEFAULT_TOTAL_CPU_MS;
  const logs: string[] = [];
  let logsTruncated = false;
  let logChars = 0;
  let cpuUsed = 0;
  let sliceStart = 0;
  let slicing = false;
  let inflight = 0;
  let wake: (() => void) | null = null;
  let wakeNeeded = false;
  const maxLogLines = limits.maxLogLines ?? DEFAULT_MAX_LOG_LINES;
  const maxLogChars = limits.maxLogChars ?? DEFAULT_MAX_LOG_CHARS;

  const beginSlice = () => {
    sliceStart = Date.now();
    slicing = true;
  };
  const endSlice = () => {
    if (!slicing) {
      return;
    }
    cpuUsed += Date.now() - sliceStart;
    slicing = false;
  };
  const notify = () => {
    if (wake) {
      const resolve = wake;
      wake = null;
      resolve();
      return;
    }
    wakeNeeded = true;
  };
  const pushLog = (line: string) => {
    if (logsTruncated || logs.length >= maxLogLines || logChars >= maxLogChars) {
      logsTruncated = true;
      return;
    }
    const room = maxLogChars - logChars;
    const clipped = line.length > room ? line.slice(0, room) : line;
    logs.push(clipped);
    logChars += clipped.length;
    if (clipped.length < line.length) {
      logsTruncated = true;
    }
  };

  runtime.setInterruptHandler(() => {
    const elapsed = Date.now() - sliceStart;
    return elapsed > sliceMs || cpuUsed + elapsed > totalCpuMs;
  });

  const context = runtime.newContext();
  const owned: QuickJSHandle[] = [];
  const deferreds: QuickJSDeferredPromise[] = [];
  let evalResult: ReturnType<QuickJSContext['evalCode']> | undefined;
  const keep = (handle: QuickJSHandle) => {
    owned.push(handle);
    return handle;
  };
  try {
    installConsole(context, pushLog, keep);
    installRecon(context, hostCall, keep, deferreds, () => {
      inflight += 1;
    }, () => {
      inflight -= 1;
      notify();
    });
    beginSlice();
    try {
      evalResult = context.evalCode(wrapProgram(code));
    } finally {
      endSlice();
    }
    if (evalResult.error) {
      const dumped = context.dump(evalResult.error);
      evalResult.dispose();
      throw new Error(errorText(dumped));
    }
    const text = await waitForGuest(
      context,
      runtime,
      evalResult.value,
      beginSlice,
      endSlice,
      () => inflight,
      () => {
        if (wakeNeeded) {
          wakeNeeded = false;
          return Promise.resolve();
        }
        return new Promise((resolve) => {
          wake = resolve;
        });
      }
    );
    evalResult.dispose();
    if (text.length > (limits.maxResultChars ?? DEFAULT_MAX_RESULT)) {
      return {
        result: {
          truncated: true,
          error: 'result too large'
        },
        logs,
        logsTruncated,
        guestCpuMs: cpuUsed
      };
    }
    return {
      result: JSON.parse(text) as unknown,
      logs,
      logsTruncated,
      guestCpuMs: cpuUsed
    };
  } catch (error) {
    if (error instanceof GuestError) {
      throw error;
    }
    throw new GuestError(
      error instanceof Error ? error.message : String(error),
      logs.slice(),
      logsTruncated,
      cpuUsed
    );
  } finally {
    if (evalResult && evalResult.alive) {
      evalResult.dispose();
    }
    deferreds.forEach((deferred) => deferred.dispose());
    for (let i = owned.length - 1; i >= 0; i -= 1) {
      if (owned[i].alive) {
        owned[i].dispose();
      }
    }
    context.dispose();
    runtime.dispose();
  }
}

/** Failure of a guest program, including logs collected before it stopped. */
export class GuestError extends Error {
  logs: string[];
  logsTruncated: boolean;
  guestCpuMs: number;

  constructor(message: string, logs: string[], logsTruncated: boolean, guestCpuMs: number) {
    super(message);
    this.name = 'GuestError';
    this.logs = logs;
    this.logsTruncated = logsTruncated;
    this.guestCpuMs = guestCpuMs;
  }
}

function wrapProgram(code: string): string {
  return `(async () => {
${GUEST_PRELUDE}
const __value = await (async () => {
${code}
})();
return JSON.stringify(__value === undefined ? null : __value, function (_key, value) {
  if (typeof value === 'bigint') {
    throw new Error('BigInt is not supported');
  }
  if (value instanceof Map) {
    var obj = {};
    value.forEach(function (item, key) { obj[key] = item; });
    return obj;
  }
  if (value instanceof Set) {
    return Array.from(value);
  }
  return value;
});
})()`;
}

function installConsole(
  context: QuickJSContext,
  pushLog: (line: string) => void,
  keep: (handle: QuickJSHandle) => QuickJSHandle
): void {
  const consoleHandle = keep(context.newObject());
  (['log', 'warn', 'error'] as const).forEach((level) => {
    const fn = keep(context.newFunction(level, (...args: QuickJSHandle[]) => {
      pushLog(args.map((arg) => JSON.stringify(context.dump(arg))).join(' '));
      return undefined;
    }));
    context.setProp(consoleHandle, level, fn);
  });
  context.setProp(context.global, 'console', consoleHandle);
}

function installRecon(
  context: QuickJSContext,
  hostCall: HostCall,
  keep: (handle: QuickJSHandle) => QuickJSHandle,
  deferreds: QuickJSDeferredPromise[],
  onStart: () => void,
  onSettled: () => void
): void {
  const recon = keep(context.newObject());
  const call = keep(context.newFunction('call', (nameHandle: QuickJSHandle, argsHandle?: QuickJSHandle) => {
    const name = context.getString(nameHandle);
    const args = argsHandle ? context.dump(argsHandle) : {};
    const deferred = context.newPromise();
    deferreds.push(deferred);
    onStart();
    // The host function must return the promise handle now. The call itself settles later.
    void settleHostCall(context, deferred, hostCall(name, args), onSettled);
    return deferred.handle;
  }));
  context.setProp(recon, 'call', call);
  context.setProp(context.global, 'recon', recon);
}

async function settleHostCall(
  context: QuickJSContext,
  deferred: QuickJSDeferredPromise,
  pending: Promise<unknown>,
  onSettled: () => void
): Promise<void> {
  try {
    const value = await pending;
    const parsed = parseJson(context, value);
    deferred.resolve(parsed);
    parsed.dispose();
  } catch (error) {
    try {
      const handle = context.newError(errorText(error));
      deferred.reject(handle);
      handle.dispose();
    } catch {
      // The runtime was disposed because the run was cancelled.
    }
  } finally {
    onSettled();
  }
}

/** Turns a host value into a guest value without evaluating the text as code. */
function parseJson(context: QuickJSContext, value: unknown): QuickJSHandle {
  const json = context.getProp(context.global, 'JSON');
  const parse = context.getProp(json, 'parse');
  const text = context.newString(JSON.stringify(value));
  const parsed = context.unwrapResult(context.callFunction(parse, json, [text]));
  text.dispose();
  parse.dispose();
  json.dispose();
  return parsed;
}

async function waitForGuest(
  context: QuickJSContext,
  runtime: QuickJSRuntime,
  promiseHandle: QuickJSHandle,
  beginSlice: () => void,
  endSlice: () => void,
  inflight: () => number,
  waitForWake: () => Promise<void>
): Promise<string> {
  for (;;) {
    beginSlice();
    let pending;
    try {
      pending = runtime.executePendingJobs();
    } finally {
      endSlice();
    }
    if (pending.error) {
      const dumped = context.dump(pending.error);
      pending.error.dispose();
      throw new Error(errorText(dumped));
    }
    const state = context.getPromiseState(promiseHandle);
    if (state.type === 'fulfilled') {
      const text = context.getString(state.value);
      // notAPromise reuses the caller's handle; freeing it here would free the promise itself.
      if (!state.notAPromise) {
        state.value.dispose();
      }
      return text;
    }
    if (state.type === 'rejected') {
      const dumped = context.dump(state.error);
      state.error.dispose();
      throw new Error(errorText(dumped));
    }
    if (runtime.hasPendingJob()) {
      continue;
    }
    if (inflight() === 0) {
      throw new Error('guest stalled');
    }
    await waitForWake();
  }
}

function errorText(value: unknown): string {
  if (typeof value === 'string') {
    return value;
  }
  if (value && typeof value === 'object' && 'message' in value) {
    const record = value as {
      name?: unknown;
      message: unknown;
    };
    const message = String(record.message);
    if (typeof record.name === 'string' && record.name.length > 0) {
      return record.name + ': ' + message;
    }
    return message;
  }
  try {
    return JSON.stringify(value);
  } catch {
    return String(value);
  }
}
