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

import { GuestError, runGuest } from './quickjsHost';
import {
  DoneMessage,
  ErrorMessage,
  GuestLimits,
  PageToWorker,
  RunMessage,
  RunStats,
  ToolCallMessage,
  ToolResultMessage,
  WorkerToPage
} from './protocol';

type Waiter = {
  resolve: (value: unknown) => void;
  reject: (error: Error) => void;
};

/** onmessage for the worker. stop() rejects host calls still in flight so an in-process fake can unwind. */
export type GuestWorkerHandler = ((event: MessageEvent<PageToWorker>) => void) & {
  stop: () => void;
};

/**
 * One guest program at a time. Tool calls are posted out; this function does not
 * know a URL and does not import axios. A tool-result for an unknown callId is ignored.
 */
export function createGuestWorker(post: (message: WorkerToPage) => void): GuestWorkerHandler {
  const pending = new Map<number, Waiter>();
  let nextCallId = 1;
  let activeRun = 0;
  let running = false;
  let stopped = false;

  const handler = (event: MessageEvent<PageToWorker>) => {
    const message = event.data;
    if (message.type === 'tool-result') {
      settleCall(message, activeRun, pending);
      return;
    }
    if (running) {
      return;
    }
    running = true;
    activeRun = message.id;
    void (async () => {
      try {
        await runProgram(message, post, pending, () => {
          const callId = nextCallId;
          nextCallId += 1;
          return callId;
        }, () => activeRun, () => stopped);
      } finally {
        running = false;
      }
    })();
  };

  return Object.assign(handler, {
    stop: () => {
      stopped = true;
      activeRun = 0;
      pending.forEach((waiter) => {
        waiter.reject(new Error('terminated'));
      });
      pending.clear();
    }
  });
}

function settleCall(
  message: ToolResultMessage,
  activeRun: number,
  pending: Map<number, Waiter>
): void {
  if (message.id !== activeRun) {
    return;
  }
  const waiter = pending.get(message.callId);
  if (!waiter) {
    return;
  }
  pending.delete(message.callId);
  if (message.error) {
    waiter.reject(new Error(message.error));
    return;
  }
  waiter.resolve(message.result);
}

async function runProgram(
  message: RunMessage,
  post: (outgoing: WorkerToPage) => void,
  pending: Map<number, Waiter>,
  nextCallId: () => number,
  activeRun: () => number,
  stopped: () => boolean
): Promise<void> {
  const runId = message.id;
  const limits: GuestLimits | undefined = message.limits;
  try {
    const outcome = await runGuest(message.code, (name, args) => new Promise((resolve, reject) => {
      if (stopped() || activeRun() !== runId) {
        reject(new Error('terminated'));
        return;
      }
      const callId = nextCallId();
      pending.set(callId, {
        resolve,
        reject
      });
      const call: ToolCallMessage = {
        type: 'tool-call',
        id: runId,
        callId,
        name,
        args
      };
      post(call);
    }), limits);
    if (runId !== activeRun()) {
      return;
    }
    const stats: RunStats = {
      guestCpuMs: outcome.guestCpuMs
    };
    const done: DoneMessage = {
      type: 'done',
      id: runId,
      result: outcome.result,
      logs: outcome.logs,
      logsTruncated: outcome.logsTruncated,
      stats
    };
    post(done);
  } catch (error) {
    if (runId !== activeRun()) {
      return;
    }
    const guest = error instanceof GuestError ? error : undefined;
    const stats: RunStats = {
      guestCpuMs: guest ? guest.guestCpuMs : 0
    };
    const failure: ErrorMessage = {
      type: 'error',
      id: runId,
      message: error instanceof Error ? error.message : String(error),
      logs: guest ? guest.logs : [],
      logsTruncated: guest ? guest.logsTruncated : false,
      stats
    };
    post(failure);
  }
}
