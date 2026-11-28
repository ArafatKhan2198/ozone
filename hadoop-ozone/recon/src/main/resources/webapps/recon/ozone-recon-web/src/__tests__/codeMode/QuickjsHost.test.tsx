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

import { runGuest } from '@/v2/pages/assistant/codeMode/quickjsHost';
import { HostResult } from '@/v2/pages/assistant/codeMode/protocol';

describe('QuickJS guest', () => {
  it('combines two host calls', async () => {
    const outcome = await runGuest(
      'const cluster = await recon.call("api_v1_clusterState", {});\n'
        + 'const tasks = await recon.call("api_v1_task_status", {});\n'
        + 'return { containers: cluster.containers, taskCount: tasks.length };',
      async (name) => {
        if (name === 'api_v1_clusterState') {
          return {
            containers: 7
          };
        }
        return [{
          taskName: 'a'
        }, {
          taskName: 'b'
        }];
      }
    );
    expect(outcome.result).toEqual({
      containers: 7,
      taskCount: 2
    });
  });

  it('runs host calls in parallel', async () => {
    const outcome = await runGuest(
      'const both = await Promise.all([\n'
        + '  recon.call("api_v1_clusterState", {}),\n'
        + '  recon.call("api_v1_task_status", {})\n'
        + ']);\n'
        + 'return { containers: both[0].containers, taskCount: both[1].length };',
      async (name) => name === 'api_v1_clusterState' ? {
        containers: 3
      } : [1, 2, 3]
    );
    expect(outcome.result).toEqual({
      containers: 3,
      taskCount: 3
    });
  });

  it('interrupts a tight loop', async () => {
    await expect(runGuest('while (true) {}', async () => ({}), {
      sliceMs: 200,
      totalCpuMs: 200
    })).rejects.toThrow(/interrupt/i);
  });

  it('stops a large allocation', async () => {
    await expect(runGuest(
      'const a = []; while (a.length < 5000000) { a.push(1); } return a.length;',
      async () => ({}),
      {
        memoryBytes: 1024 * 1024,
        sliceMs: 5000,
        totalCpuMs: 10000
      }
    )).rejects.toThrow();
  });

  it('does not expose fetch or the DOM', async () => {
    const outcome = await runGuest(
      'return {'
        + ' fetch: typeof fetch,'
        + ' document: typeof document,'
        + ' xhr: typeof XMLHttpRequest,'
        + ' importScripts: typeof importScripts,'
        + ' localStorage: typeof localStorage,'
        + ' sessionStorage: typeof sessionStorage,'
        + ' indexedDB: typeof indexedDB,'
        + ' WebSocket: typeof WebSocket,'
        + ' navigator: typeof navigator,'
        + ' postMessage: typeof postMessage'
        + '};',
      async () => ({})
    );
    expect(outcome.result).toEqual({
      fetch: 'undefined',
      document: 'undefined',
      xhr: 'undefined',
      importScripts: 'undefined',
      localStorage: 'undefined',
      sessionStorage: 'undefined',
      indexedDB: 'undefined',
      WebSocket: 'undefined',
      navigator: 'undefined',
      postMessage: 'undefined'
    });
  });

  it('filters, groups, sorts and joins fixture data', async () => {
    const MIB = 1048576;
    const outcome = await runGuest(
      'const [counts, nodes, pipes] = await Promise.all([\n'
        + '  recon.call("api_v1_utilization_fileCount", {}),\n'
        + '  recon.call("api_v1_datanodes", {}),\n'
        + '  recon.call("api_v1_pipelines", {})\n'
        + ']);\n'
        + 'const small = {};\n'
        + 'for (const row of counts.data) {\n'
        + '  if (row.fileSize <= 1048576) { small[row.bucket] = (small[row.bucket] || 0) + row.count; }\n'
        + '}\n'
        + 'const top = Object.entries(small).sort((a, b) => b[1] - a[1]).map(([bucket, files]) => ({ bucket, files }));\n'
        + 'const bad = new Set(nodes.data.datanodes.filter(d => d.state !== "HEALTHY").map(d => d.uuid));\n'
        + 'const hit = pipes.data.pipelines.filter(p => p.datanodes.some(d => bad.has(d.uuidString)))\n'
        + '  .map(p => p.pipelineId);\n'
        + 'return { top, hit };',
      async (name) => {
        if (name === 'api_v1_utilization_fileCount') {
          return {
            data: [
              { bucket: 'b1', fileSize: 1024, count: 5 },
              { bucket: 'b2', fileSize: MIB, count: 9 },
              { bucket: 'b1', fileSize: MIB, count: 2 },
              { bucket: 'b2', fileSize: 4 * MIB, count: 100 }
            ]
          };
        }
        if (name === 'api_v1_datanodes') {
          return {
            data: {
              datanodes: [{ uuid: 'u1', state: 'HEALTHY' }, { uuid: 'u2', state: 'DEAD' }]
            }
          };
        }
        return {
          data: {
            pipelines: [
              { pipelineId: 'p1', datanodes: [{ uuidString: 'u1' }] },
              { pipelineId: 'p2', datanodes: [{ uuidString: 'u1' }, { uuidString: 'u2' }] }
            ]
          }
        };
      }
    );
    expect(outcome.result).toEqual({
      top: [{ bucket: 'b2', files: 9 }, { bucket: 'b1', files: 7 }],
      hit: ['p2']
    });
  });

  it('handles an empty page and a string message as data', async () => {
    const outcome = await runGuest(
      'let pages = 0; let rows = 0;\n'
        + 'for await (const page of recon.paginate("api_v1_volumes", {})) {\n'
        + '  pages += 1; rows += page.data.length;\n'
        + '}\n'
        + 'const open = await recon.call("api_v1_keys_open", {});\n'
        + 'return { pages, rows, openType: typeof open.data, open: open.data };',
      async (name) => name === 'api_v1_volumes' ? {
        data: [],
        next: null,
        truncated: false
      } : {
        data: '{"message": "No keys matched"}',
        next: null,
        truncated: false
      }
    );
    expect(outcome.result).toEqual({
      pages: 1,
      rows: 0,
      openType: 'string',
      open: '{"message": "No keys matched"}'
    });
  });

  it('treats tool results as data', async () => {
    const payload = '"; throw 1; "';
    const outcome = await runGuest(
      'const value = await recon.call("t", {}); return value;',
      async () => payload
    );
    expect(outcome.result).toBe(payload);
  });

  it('keeps a script-closing tool string as plain data', async () => {
    const payload = '</script><script>globalThis.pwned = 1</script>';
    const outcome = await runGuest(
      'const value = await recon.call("t", {}); return { value, pwned: typeof globalThis.pwned };',
      async () => payload
    );
    expect(outcome.result).toEqual({
      value: payload,
      pwned: 'undefined'
    });
  });

  it('stops paging when a page fails halfway and requests no later page', async () => {
    let calls = 0;
    const outcome = await runGuest(
      'const rows = [];\n'
        + 'try {\n'
        + '  for await (const item of recon.paginate("api_v1_volumes", {})) { rows.push(item.data[0]); }\n'
        + '} catch (error) { return { rows, error: String(error) }; }\n'
        + 'return { rows };',
      async () => {
        calls += 1;
        if (calls === 3) {
          throw new Error('Recon failed');
        }
        const result: HostResult = {
          data: [calls],
          next: {
            param: 'prevKey',
            value: 'k' + calls
          },
          truncated: false
        };
        return result;
      }
    );
    expect(outcome.result).toEqual({
      rows: [1, 2],
      error: expect.stringMatching(/Recon failed/)
    });
    expect(calls).toBe(3);
  });

  it('caps a large result', async () => {
    const outcome = await runGuest(
      'return "x".repeat(70000);',
      async () => ({}),
      {
        maxResultChars: 1024
      }
    );
    expect(outcome.result).toEqual({
      truncated: true,
      error: 'result too large'
    });
  });

  it('records the guest view of an integer above 2^53', async () => {
    const outcome = await runGuest(
      'const value = await recon.call("n", {}); return value;',
      async () => Number('9007199254740993')
    );
    // JSON cannot represent 2^53+1, so the guest sees the nearest even integer.
    expect(outcome.result).toBe(Number('9007199254740992'));
  });

  it('follows next and stops on a null cursor', async () => {
    const seen: unknown[] = [];
    let page = 0;
    const outcome = await runGuest(
      'const rows = [];\n'
        + 'for await (const item of recon.paginate("api_v1_volumes", { limit: 2 })) {\n'
        + '  rows.push(item.data[0]);\n'
        + '}\n'
        + 'return rows;',
      async (_name, args) => {
        seen.push(args);
        page += 1;
        const result: HostResult = {
          data: [page],
          next: page < 3 ? {
            param: 'prevKey',
            value: 'k' + page
          } : null,
          truncated: false
        };
        return result;
      }
    );
    expect(outcome.result).toEqual([1, 2, 3]);
    expect(seen[1]).toEqual({
      limit: 2,
      prevKey: 'k1'
    });
    expect(seen[2]).toEqual({
      limit: 2,
      prevKey: 'k2'
    });
  });

  it('throws when a cursor repeats and stops at maxPages', async () => {
    const repeated = await runGuest(
      'try {\n'
        + '  for await (const item of recon.paginate("api_v1_volumes", {})) { item; }\n'
        + '  return "no";\n'
        + '} catch (error) { return String(error); }',
      async () => ({
        data: [1],
        next: {
          param: 'prevKey',
          value: 'same'
        },
        truncated: false
      })
    );
    expect(repeated.result).toEqual(expect.stringMatching(/repeated cursor/));

    let calls = 0;
    const capped = await runGuest(
      'let n = 0;\n'
        + 'for await (const item of recon.paginate("api_v1_volumes", {}, { maxPages: 2 })) {\n'
        + '  item; n += 1;\n'
        + '}\n'
        + 'return n;',
      async () => {
        calls += 1;
        return {
          data: [calls],
          next: {
            param: 'prevKey',
            value: 'k' + calls
          },
          truncated: false
        };
      }
    );
    expect(capped.result).toBe(2);
    expect(calls).toBe(2);
  });

  it('does not count a slow host call against the slice', async () => {
    const outcome = await runGuest(
      'const value = await recon.call("slow", {}); return value;',
      async () => {
        await new Promise((resolve) => {
          setTimeout(resolve, 300);
        });
        return 1;
      },
      {
        sliceMs: 100,
        totalCpuMs: 1000
      }
    );
    expect(outcome.result).toBe(1);
  });

  it('interrupts guest CPU that is split across awaits', async () => {
    await expect(runGuest(
      'let n = 0;\n'
        + 'while (n < 30) {\n'
        + '  const start = Date.now();\n'
        + '  while (Date.now() - start < 40) {}\n'
        + '  n += 1;\n'
        + '  await recon.call("tick", {});\n'
        + '}\n'
        + 'return n;',
      async () => ({}),
      {
        sliceMs: 500,
        totalCpuMs: 120
      }
    )).rejects.toThrow(/interrupt/i);
  });

  it('returns a Map as an object and a Set as an array', async () => {
    const outcome = await runGuest(
      'const map = new Map();\n'
        + 'map.set("a", 1);\n'
        + 'const set = new Set();\n'
        + 'set.add("b");\n'
        + 'return { map: map, set: set };',
      async () => ({})
    );
    expect(outcome.result).toEqual({
      map: {
        a: 1
      },
      set: ['b']
    });
  });

  it('rejects a BigInt result', async () => {
    await expect(runGuest('return 1n;', async () => ({})))
      .rejects.toThrow(/BigInt/);
  });

  it('caps logs and flags them', async () => {
    const outcome = await runGuest(
      'for (let i = 0; i < 300; i++) { console.log("abcdefghij"); } return true;',
      async () => ({}),
      {
        maxLogLines: 200,
        maxLogChars: 16 * 1024
      }
    );
    expect(outcome.logs.length).toBe(200);
    expect(outcome.logsTruncated).toBe(true);
  });

  it('lets the guest catch a failed host call', async () => {
    const outcome = await runGuest(
      'try {\n'
        + '  await recon.call("api_v1_clusterState", {});\n'
        + '  return "no";\n'
        + '} catch (error) { return "fallback"; }',
      async () => {
        throw new Error('nope');
      }
    );
    expect(outcome.result).toBe('fallback');
  });

  it('rejects the run when the guest does not catch', async () => {
    await expect(runGuest(
      'await recon.call("api_v1_clusterState", {});',
      async () => {
        throw new Error('boom');
      }
    )).rejects.toThrow(/boom/);
  });
  describe('isolation', () => {
    it('has no module, file, process or timer globals', async () => {
      const outcome = await runGuest(
        'const names = Object.getOwnPropertyNames(globalThis);\n'
          + 'const banned = ["std", "os", "scriptArgs", "require", "process", "Buffer", "module",\n'
          + '  "exports", "global", "self", "window", "setTimeout", "setInterval",\n'
          + '  "Worker", "WebAssembly", "Deno", "Bun"];\n'
          + 'return { present: banned.filter(n => names.indexOf(n) >= 0),\n'
          + '  hasRecon: names.indexOf("recon") >= 0, hasConsole: names.indexOf("console") >= 0 };',
        async () => ({})
      );
      expect(outcome.result).toEqual({
        present: [],
        hasRecon: true,
        hasConsole: true
      });
    });

    it('cannot import a module', async () => {
      const result = await runGuest(
        'try { await import("x"); return "loaded"; } catch (e) { return "blocked"; }',
        async () => ({})
      ).then((outcome) => outcome.result, () => 'blocked');
      expect(result).toBe('blocked');
    });

    it('cannot reach the host realm through Function or eval', async () => {
      const outcome = await runGuest(
        'const g = Function("return this")();\n'
          + 'return { fetch: typeof g.fetch, process: typeof g.process, document: typeof g.document,\n'
          + '  viaEval: eval("typeof fetch + typeof document + typeof importScripts") };',
        async () => ({})
      );
      expect(outcome.result).toEqual({
        fetch: 'undefined',
        process: 'undefined',
        document: 'undefined',
        viaEval: 'undefinedundefinedundefined'
      });
    });

    it('does not let data from a tool change prototypes', async () => {
      const received: unknown[] = [];
      const outcome = await runGuest(
        'const r = await recon.call("api_v1_a", JSON.parse(\'{"__proto__":{"polluted":1}}\'));\n'
          + 'return { polluted: ({}).polluted, own: Object.keys(r) };',
        async (_name, args) => {
          received.push(args);
          return JSON.parse('{"__proto__":{"polluted":1}}') as unknown;
        }
      );
      expect(outcome.result).toEqual({
        own: ['__proto__']
      });
      expect((({}) as { polluted?: number }).polluted).toBeUndefined();
      expect((received[0] as { polluted?: number }).polluted).toBeUndefined();
    });

    it('fails a string bomb without hurting the next run', async () => {
      await expect(runGuest(
        'let s = "x"; while (true) { s = s + s; } return s.length;',
        async () => ({}),
        {
          memoryBytes: 8 * 1024 * 1024,
          sliceMs: 5000,
          totalCpuMs: 10000
        }
      )).rejects.toThrow();

      const next = await runGuest('return 1;', async () => ({}));
      expect(next.result).toBe(1);
    });

    it('fails unbounded recursion', async () => {
      await expect(runGuest(
        'function f(n) { return f(n + 1) + 1; } return f(0);',
        async () => ({})
      )).rejects.toThrow();
    });

    it('does not turn a tool string into code', async () => {
      const outcome = await runGuest(
        'const r = await recon.call("api_v1_a", {});\n'
          + 'return { type: typeof r.text, text: r.text, ran: typeof globalThis.hacked };',
        async () => ({
          text: '"); globalThis.hacked = 1; ("'
        })
      );
      expect(outcome.result).toEqual({
        type: 'string',
        text: '"); globalThis.hacked = 1; ("',
        ran: 'undefined'
      });
    });
  });
});
