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

import type { Definition, Note, ValidatorProblem } from '@/v2/types/dashboards.types';
import { AGENT_URL_KEY } from '@/v2/constants/dashboards.constants';

export type GenerateEvent =
  | { event: 'step'; text: string }
  | {
      event: 'done';
      definition?: Definition;
      notes?: Note[];
      problems?: ValidatorProblem[];
      accepted?: boolean;
      tokens?: { analyst: number; designer: number };
      seconds?: number;
      error?: string;
    }
  | { event: 'error'; accepted: false; error: string };

export function getAgentUrl(): string {
  const saved = localStorage.getItem(AGENT_URL_KEY);
  if (saved) return saved.replace(/\/$/, '');
  const { protocol, hostname } = window.location;
  return `${protocol}//${hostname}:8090`;
}

export function setAgentUrl(url: string): void {
  localStorage.setItem(AGENT_URL_KEY, url.replace(/\/$/, ''));
}

export async function agentHealth(): Promise<boolean> {
  try {
    const res = await fetch(`${getAgentUrl()}/health`, { method: 'GET' });
    if (!res.ok) return false;
    const body = await res.json();
    return body?.status === 'ok';
  } catch {
    return false;
  }
}

export async function validateRemote(def: Definition): Promise<ValidatorProblem[]> {
  const res = await fetch(`${getAgentUrl()}/validate`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ definition: def }),
  });
  if (!res.ok) {
    throw new Error(`validate failed: ${res.status}`);
  }
  const body = await res.json();
  return body.problems ?? [];
}

/** Whether the stream ended with a terminal agent event. */
export type GenerateOutcome = 'done' | 'error' | 'incomplete';

export async function generate(
  request: string,
  onEvent: (ev: GenerateEvent) => void,
  signal: AbortSignal,
): Promise<GenerateOutcome> {
  const res = await fetch(`${getAgentUrl()}/generate`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ request }),
    signal,
  });
  if (!res.ok || !res.body) {
    throw new Error(`Agent not reachable at ${getAgentUrl()}`);
  }
  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  let buffer = '';
  let outcome: GenerateOutcome = 'incomplete';
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    buffer += decoder.decode(value, { stream: true });
    const lines = buffer.split('\n');
    buffer = lines.pop() ?? '';
    for (const line of lines) {
      if (!line.trim()) continue;
      const ev = JSON.parse(line) as GenerateEvent;
      onEvent(ev);
      if (ev.event === 'error') {
        outcome = 'error';
      } else if (ev.event === 'done') {
        outcome = 'done';
      }
    }
  }
  if (buffer.trim()) {
    const ev = JSON.parse(buffer) as GenerateEvent;
    onEvent(ev);
    if (ev.event === 'error') outcome = 'error';
    else if (ev.event === 'done') outcome = 'done';
  }
  return outcome;
}