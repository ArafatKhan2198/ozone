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

import {
  GuestLimits,
  HostResult,
  PageToWorker,
  SANDBOX_UNAVAILABLE,
  ToolCallMessage,
  ToolResultMessage,
  WorkerToPage
} from './protocol';

const TOOL_NAME = /^api_v1_[A-Za-z0-9_]+$/;
const DEFAULT_MAX_CALLS = 2000;
const DEFAULT_MAX_CONCURRENT = 4;
const DEFAULT_WALL_MS = 15 * 60 * 1000;
const DEFAULT_MAX_HOST_RESULT = 16 * 1024 * 1024;

/** How the page fulfils one recon.call. The worker never sees this. */
export interface HostTransport {
  call(name: string, args: unknown, signal: AbortSignal): Promise<HostResult>;
}

export interface RunOptions {
  maxCalls?: number;
  maxConcurrent?: number;
  wallClockMs?: number;
  maxHostResultChars?: number;
  limits?: GuestLimits;
}

export interface RunOutcome {
  result: unknown;
  logs: string[];
  logsTruncated: boolean;
  stats: {
    calls: number;
    maxInFlight: number;
    elapsedMs: number;
    guestCpuMs: number;
  };
}

function createDefaultWorker(): Worker {
  return new Worker(new URL('./codeMode.worker.ts', import.meta.url), {
    type: 'module'
  });
}

function isPlainArgs(value: unknown): boolean {
  if (value === undefined || value === null) {
    return true;
  }
  if (typeof value !== 'object' || Array.isArray(value)) {
    return false;
  }
  const proto = Object.getPrototypeOf(value) as object | null;
  if (proto !== Object.prototype && proto !== null) {
    return false;
  }
  return Object.values(value as Record<string, unknown>).every((item) => {
    return item === null
      || typeof item === 'string'
      || typeof item === 'number'
      || typeof item === 'boolean';
  });
}

/**
 * One run. The worker is created when run() is called and terminated when the
 * run finishes, the wall clock fires, or cancel() is called.
 */
export class CodeRunner {
  private worker: Worker | null = null;
  private runId = 0;
  private settled = false;
  private calls = 0;
  private inFlight = 0;
  private maxInFlight = 0;
  private readonly seenCallIds = new Set<number>();
  private readonly queue: Array<() => void> = [];
  private readonly controllers: AbortController[] = [];
  private timer: ReturnType<typeof setTimeout> | undefined;
  private resolveRun: ((outcome: RunOutcome) => void) | null = null;
  private rejectRun: ((error: Error) => void) | null = null;
  private maxCalls = DEFAULT_MAX_CALLS;
  private maxConcurrent = DEFAULT_MAX_CONCURRENT;
  private maxHostResultChars = DEFAULT_MAX_HOST_RESULT;

  constructor(private readonly createWorker: () => Worker = createDefaultWorker) {}

  run(code: string, transport: HostTransport, options: RunOptions = {}): Promise<RunOutcome> {
    this.stop('cancelled');
    this.settled = false;
    this.calls = 0;
    this.inFlight = 0;
    this.maxInFlight = 0;
    this.seenCallIds.clear();
    this.queue.length = 0;
    this.maxCalls = options.maxCalls ?? DEFAULT_MAX_CALLS;
    this.maxConcurrent = options.maxConcurrent ?? DEFAULT_MAX_CONCURRENT;
    this.maxHostResultChars = options.maxHostResultChars ?? DEFAULT_MAX_HOST_RESULT;
    this.runId += 1;
    const id = this.runId;
    const started = Date.now();
    let worker: Worker;
    try {
      worker = this.createWorker();
    } catch (error) {
      // For example a Content-Security-Policy without worker-src.
      const reason = error instanceof Error ? error.message : String(error);
      return Promise.reject(new Error(`${SANDBOX_UNAVAILABLE}: ${reason}`));
    }
    this.worker = worker;
    worker.onmessage = (event: MessageEvent<WorkerToPage>) => {
      this.onWorkerMessage(event.data, id, transport, started);
    };
    worker.onerror = (event: ErrorEvent) => {
      // The worker catches program errors itself, so an error event means it could not run at all.
      this.stop(`${SANDBOX_UNAVAILABLE}: ${event.message ? event.message : 'the worker failed to start'}`);
    };
    worker.onmessageerror = () => {
      this.stop('worker message error');
    };
    this.timer = setTimeout(() => {
      if (this.runId === id) {
        this.stop('timed out');
      }
    }, options.wallClockMs ?? DEFAULT_WALL_MS);
    const pending = new Promise<RunOutcome>((resolve, reject) => {
      this.resolveRun = resolve;
      this.rejectRun = reject;
    });
    const start: PageToWorker = {
      type: 'run',
      id,
      code,
      limits: options.limits
    };
    worker.postMessage(start);
    return pending;
  }

  cancel(): void {
    this.stop('cancelled');
  }

  private onWorkerMessage(
    message: WorkerToPage,
    id: number,
    transport: HostTransport,
    started: number
  ): void {
    if (!message || message.id !== id || this.settled) {
      return;
    }
    if (message.type === 'tool-call') {
      void this.dispatch(message, transport, id);
      return;
    }
    if (message.type === 'done') {
      this.finish({
        result: message.result,
        logs: message.logs,
        logsTruncated: message.logsTruncated,
        stats: {
          calls: this.calls,
          maxInFlight: this.maxInFlight,
          elapsedMs: Date.now() - started,
          guestCpuMs: message.stats.guestCpuMs
        }
      });
      return;
    }
    this.stop(message.message);
  }

  private async dispatch(message: ToolCallMessage, transport: HostTransport, id: number): Promise<void> {
    if (this.seenCallIds.has(message.callId)) {
      this.reply(message, id, undefined, 'duplicate call');
      return;
    }
    this.seenCallIds.add(message.callId);
    if (!TOOL_NAME.test(message.name)) {
      this.reply(message, id, undefined, 'tool name not allowed');
      return;
    }
    if (!isPlainArgs(message.args)) {
      this.reply(message, id, undefined, 'arguments must be flat');
      return;
    }
    if (this.calls >= this.maxCalls) {
      this.reply(message, id, undefined, 'call budget exceeded');
      return;
    }
    this.calls += 1;
    await this.acquire();
    if (this.settled || this.runId !== id) {
      this.release();
      return;
    }
    const controller = new AbortController();
    this.controllers.push(controller);
    const args = message.args === undefined || message.args === null ? {} : message.args;
    try {
      const result = await transport.call(message.name, args, controller.signal);
      const text = JSON.stringify(result);
      if (text.length > this.maxHostResultChars) {
        this.reply(message, id, undefined, 'host result too large');
        return;
      }
      this.reply(message, id, result);
    } catch (error) {
      const reason = error instanceof Error ? error.message : String(error);
      this.reply(message, id, undefined, reason);
    } finally {
      this.release();
    }
  }

  private reply(message: ToolCallMessage, id: number, result: unknown, error?: string): void {
    if (this.settled || this.runId !== id || !this.worker) {
      return;
    }
    const reply: ToolResultMessage = {
      type: 'tool-result',
      id,
      callId: message.callId,
      result,
      error
    };
    this.worker.postMessage(reply);
  }

  private acquire(): Promise<void> {
    if (this.inFlight < this.maxConcurrent) {
      this.inFlight += 1;
      if (this.inFlight > this.maxInFlight) {
        this.maxInFlight = this.inFlight;
      }
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      this.queue.push(() => {
        this.inFlight += 1;
        if (this.inFlight > this.maxInFlight) {
          this.maxInFlight = this.inFlight;
        }
        resolve();
      });
    });
  }

  private release(): void {
    this.inFlight -= 1;
    const next = this.queue.shift();
    if (next) {
      next();
    }
  }

  private finish(outcome: RunOutcome): void {
    if (this.settled) {
      return;
    }
    this.settled = true;
    const resolve = this.resolveRun;
    this.cleanup();
    if (resolve) {
      resolve(outcome);
    }
  }

  private stop(reason: string): void {
    if (!this.worker || this.settled) {
      return;
    }
    this.settled = true;
    const reject = this.rejectRun;
    this.cleanup();
    if (reject) {
      reject(new Error(reason));
    }
  }

  private cleanup(): void {
    if (this.timer !== undefined) {
      clearTimeout(this.timer);
      this.timer = undefined;
    }
    this.controllers.forEach((controller) => {
      controller.abort();
    });
    this.controllers.length = 0;
    const worker = this.worker;
    this.worker = null;
    this.resolveRun = null;
    this.rejectRun = null;
    if (worker) {
      worker.terminate();
    }
  }
}
