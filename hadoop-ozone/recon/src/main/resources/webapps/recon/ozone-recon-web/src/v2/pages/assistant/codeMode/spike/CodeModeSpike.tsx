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

import React, { useRef, useState } from 'react';
import { Button } from 'antd';
import { AxiosGetHelper } from '@/utils/axiosRequestHelper';
import { CodeRunner, HostTransport } from '@/v2/pages/assistant/codeMode/CodeRunner';
import { HostResult } from '@/v2/pages/assistant/codeMode/protocol';

const SAMPLE = [
  'const cluster = await recon.call("api_v1_clusterState", {});',
  'const tasks = await recon.call("api_v1_task_status", {});',
  'return { containers: cluster.data.containers, taskCount: tasks.data.length };'
].join('\n');

const TOOL_URLS: { [name: string]: string } = {
  api_v1_clusterState: '/api/v1/clusterState',
  api_v1_task_status: '/api/v1/task/status'
};

/**
 * Dev-only harness. Built into the app only when VITE_CODE_MODE_SPIKE=true.
 * CodeRunner owns the worker. This page is the only place that talks to Recon.
 */
const CodeModeSpike: React.FC = () => {
  const [code, setCode] = useState(SAMPLE);
  const [output, setOutput] = useState('');
  const [running, setRunning] = useState(false);
  const runnerRef = useRef(new CodeRunner());
  const generation = useRef(0);
  const transport = useRef<HostTransport>({
    async call(name: string, _args: unknown, signal: AbortSignal): Promise<HostResult> {
      const url = TOOL_URLS[name];
      if (!url) {
        throw new Error('tool not allowed: ' + name);
      }
      const { request, controller } = AxiosGetHelper(url, undefined, '', {});
      const onAbort = () => {
        controller.abort();
      };
      signal.addEventListener('abort', onAbort);
      try {
        const response = await request;
        return {
          data: response.data,
          next: null,
          truncated: false
        };
      } finally {
        signal.removeEventListener('abort', onAbort);
      }
    }
  });

  const run = () => {
    const ticket = generation.current + 1;
    generation.current = ticket;
    setRunning(true);
    setOutput('Running…');
    void (async () => {
      try {
        const outcome = await runnerRef.current.run(code, transport.current);
        if (generation.current !== ticket) {
          return;
        }
        setRunning(false);
        setOutput(JSON.stringify({
          result: outcome.result,
          logs: outcome.logs
        }, null, 2));
      } catch (error) {
        if (generation.current !== ticket) {
          return;
        }
        setRunning(false);
        setOutput(error instanceof Error ? error.message : String(error));
      }
    })();
  };

  const stop = () => {
    generation.current += 1;
    runnerRef.current.cancel();
    setRunning(false);
    setOutput('Stopped');
  };

  return (
    <div style={{ padding: 24 }} data-testid="code-mode-spike">
      <h2>Code Mode spike</h2>
      <textarea
        data-testid="code-input"
        rows={8}
        value={code}
        onChange={(event) => setCode(event.target.value)}
        style={{ width: '100%' }}
      />
      <div style={{ marginTop: 12 }}>
        <Button data-testid="code-run" type="primary" onClick={run} disabled={running}>
          Run
        </Button>
        <Button
          data-testid="code-stop"
          style={{ marginLeft: 8 }}
          onClick={stop}
          disabled={!running}
        >
          Stop
        </Button>
      </div>
      <pre data-testid="code-result" style={{ marginTop: 16 }}>{output}</pre>
    </div>
  );
};

export default CodeModeSpike;
