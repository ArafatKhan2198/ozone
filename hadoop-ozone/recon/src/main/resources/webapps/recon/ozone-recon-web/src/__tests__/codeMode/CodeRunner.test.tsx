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

import { CodeRunner, HostTransport, RunOptions, RunOutcome } from '@/v2/pages/assistant/codeMode/CodeRunner';
import { createGuestWorker, GuestWorkerHandler } from '@/v2/pages/assistant/codeMode/guestWorker';
import { HostResult, isSandboxUnavailable, PageToWorker, WorkerToPage } from '@/v2/pages/assistant/codeMode/protocol';

interface FakeWorker extends Worker {
  terminated: boolean;
}

function createFakeWorker(
  tap?: (message: WorkerToPage, deliver: (message: WorkerToPage) => void) => void
): FakeWorker {
  let handler: GuestWorkerHandler = Object.assign(() => undefined, {
    stop: () => undefined
  });
  const fake = {
    terminated: false,
    onmessage: null as ((event: MessageEvent) => void) | null,
    onerror: null as ((event: ErrorEvent) => void) | null,
    onmessageerror: null as ((event: MessageEvent) => void) | null,
    postMessage(data: PageToWorker) {
      queueMicrotask(() => {
        if (fake.terminated) {
          return;
        }
        handler({
          data
        } as MessageEvent<PageToWorker>);
      });
    },
    terminate() {
      fake.terminated = true;
      handler.stop();
    },
    addEventListener() {
      return undefined;
    },
    removeEventListener() {
      return undefined;
    },
    dispatchEvent() {
      return false;
    }
  };
  handler = createGuestWorker((message) => {
    queueMicrotask(() => {
      if (fake.terminated || !fake.onmessage) {
        return;
      }
      const deliver = (outgoing: WorkerToPage) => {
        if (!fake.terminated && fake.onmessage) {
          fake.onmessage({
            data: outgoing
          } as MessageEvent);
        }
      };
      if (tap) {
        tap(message, deliver);
      }
      deliver(message);
    });
  });
  return fake as unknown as FakeWorker;
}

const ok = (data: unknown): HostResult => ({
  data,
  next: null,
  truncated: false
});

describe('CodeRunner', () => {
  it('reports a worker that cannot be created as an unavailable sandbox', async () => {
    const runner = new CodeRunner(() => {
      throw new Error('Refused to create a worker');
    });
    const transport: HostTransport = {
      async call() {
        return ok(1);
      }
    };

    const failure = await runner.run('return 1;', transport).catch((error: unknown) => error);

    expect(isSandboxUnavailable(failure)).toBe(true);
    expect((failure as Error).message).toContain('Refused to create a worker');
  });

  it('reports a worker error event as an unavailable sandbox', async () => {
    const fake = createFakeWorker();
    const runner = new CodeRunner(() => fake);
    const transport: HostTransport = {
      async call() {
        return ok(1);
      }
    };

    const pending = runner.run('return 1;', transport).catch((error: unknown) => error);
    fake.onerror?.({ message: 'Failed to load worker script' } as ErrorEvent);

    expect(isSandboxUnavailable(await pending)).toBe(true);
    expect(fake.terminated).toBe(true);
  });

  it('returns transport data and counts calls', async () => {
    const runner = new CodeRunner(() => createFakeWorker());
    const transport: HostTransport = {
      async call(name) {
        return ok(name === 'api_v1_clusterState' ? {
          containers: 7
        } : []);
      }
    };
    const outcome: RunOutcome = await runner.run(
      'const cluster = await recon.call("api_v1_clusterState", {});\n'
        + 'return cluster.data.containers;',
      transport
    );
    expect(outcome.result).toBe(7);
    expect(outcome.stats.calls).toBe(1);
  });

  it('rejects the 51st call', async () => {
    let calls = 0;
    const runner = new CodeRunner(() => createFakeWorker());
    const transport: HostTransport = {
      async call() {
        calls += 1;
        return ok(1);
      }
    };
    const outcome = await runner.run(
      'let n = 0;\n'
        + 'try {\n'
        + '  while (n < 60) { await recon.call("api_v1_clusterState", {}); n += 1; }\n'
        + '} catch (error) { return { n: n, message: String(error) }; }\n'
        + 'return { n: n, message: "" };',
      transport,
      { maxCalls: 50 }
    );
    expect(outcome.result).toEqual({
      n: 50,
      message: expect.stringMatching(/budget/)
    });
    expect(calls).toBe(50);
  });

  it('keeps at most 4 calls in flight', async () => {
    let inFlight = 0;
    let max = 0;
    const runner = new CodeRunner(() => createFakeWorker());
    const transport: HostTransport = {
      async call() {
        inFlight += 1;
        if (inFlight > max) {
          max = inFlight;
        }
        await new Promise((resolve) => {
          setTimeout(resolve, 30);
        });
        inFlight -= 1;
        return ok(1);
      }
    };
    const outcome = await runner.run(
      'const ids = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10];\n'
        + 'const all = await Promise.all(ids.map((id) => recon.call("api_v1_clusterState", { id: id })));\n'
        + 'return all.length;',
      transport
    );
    expect(outcome.result).toBe(10);
    expect(max).toBeLessThanOrEqual(4);
    expect(outcome.stats.maxInFlight).toBeLessThanOrEqual(4);
  });

  it('does not send nested args or a bad tool name', async () => {
    let calls = 0;
    const runner = new CodeRunner(() => createFakeWorker());
    const transport: HostTransport = {
      async call() {
        calls += 1;
        return ok(1);
      }
    };
    const nested = await runner.run(
      'try { await recon.call("api_v1_clusterState", { a: { b: 1 } }); return "reached"; }'
        + ' catch (error) { return String(error); }',
      transport
    );
    const named = await runner.run(
      'try { await recon.call("nope", {}); return "reached"; }'
        + ' catch (error) { return String(error); }',
      transport
    );
    expect(nested.result).toEqual(expect.stringMatching(/flat/));
    expect(named.result).toEqual(expect.stringMatching(/not allowed/));
    expect(calls).toBe(0);
  });

  it('cancel during a host call rejects the run and aborts the signal', async () => {
    let aborted = false;
    let started: () => void = () => undefined;
    const startedPromise = new Promise<void>((resolve) => {
      started = resolve;
    });
    const runner = new CodeRunner(() => createFakeWorker());
    const transport: HostTransport = {
      async call(_name, _args, signal) {
        await new Promise((_resolve, reject) => {
          signal.addEventListener('abort', () => {
            aborted = true;
            reject(new Error('aborted'));
          });
          started();
        });
        return ok(1);
      }
    };
    const pending = runner.run(
      'await recon.call("api_v1_clusterState", {}); return 1;',
      transport
    );
    await startedPromise;
    runner.cancel();
    await expect(pending).rejects.toThrow(/cancelled/);
    expect(aborted).toBe(true);
  });

  it('rejects on the wall clock and terminates the worker', async () => {
    let terminated = false;
    const runner = new CodeRunner(() => {
      const worker = createFakeWorker();
      const original = worker.terminate.bind(worker);
      worker.terminate = () => {
        terminated = true;
        original();
      };
      return worker;
    });
    const transport: HostTransport = {
      async call(_name, _args, signal) {
        await new Promise((_resolve, reject) => {
          signal.addEventListener('abort', () => {
            reject(new Error('aborted'));
          });
        });
        return ok(1);
      }
    };
    const limits: RunOptions = {
      wallClockMs: 200
    };
    await expect(runner.run(
      'await recon.call("api_v1_clusterState", {}); return 1;',
      transport,
      limits
    )).rejects.toThrow(/timed out/);
    expect(terminated).toBe(true);
  });

  it('ignores a message whose id is not the current run', async () => {
    const runner = new CodeRunner(() => createFakeWorker((message, deliver) => {
      if (message.type === 'done') {
        deliver({
          type: 'done',
          id: message.id + 1,
          result: 'wrong',
          logs: [],
          logsTruncated: false,
          stats: {
            guestCpuMs: 0
          }
        });
      }
    }));
    const outcome = await runner.run(
      'return 1;',
      {
        async call() {
          return ok(null);
        }
      }
    );
    expect(outcome.result).toBe(1);
  });

  it('rejects a host result over the size limit', async () => {
    const runner = new CodeRunner(() => createFakeWorker());
    const outcome = await runner.run(
      'try { await recon.call("api_v1_clusterState", {}); return "ok"; }'
        + ' catch (error) { return String(error); }',
      {
        async call() {
          return ok('x'.repeat(100));
        }
      },
      {
        maxHostResultChars: 32
      }
    );
    expect(outcome.result).toEqual(expect.stringMatching(/too large/));
  });
});
