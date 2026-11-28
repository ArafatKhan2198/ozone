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

/** Messages between the page and the Code Mode worker. The worker never sees URLs or cookies. */

/**
 * Prefix of the error text when the sandbox itself cannot start (worker blocked, WebAssembly
 * blocked, module failed to load). It is not a fault in the generated program.
 */
export const SANDBOX_UNAVAILABLE = 'sandbox unavailable';

export function isSandboxUnavailable(error: unknown): boolean {
  return error instanceof Error && error.message.startsWith(SANDBOX_UNAVAILABLE);
}

export interface GuestLimits {
  memoryBytes?: number;
  stackBytes?: number;
  sliceMs?: number;
  totalCpuMs?: number;
  maxResultChars?: number;
  maxLogLines?: number;
  maxLogChars?: number;
}

export interface RunStats {
  guestCpuMs: number;
}

/** What one recon.call resolves to inside the guest. `next` is filled in by the server. */
export interface HostResult {
  data: unknown;
  next?: {
    param: string;
    value: string | number;
  } | null;
  truncated?: boolean;
}

export interface RunMessage {
  type: 'run';
  id: number;
  code: string;
  limits?: GuestLimits;
}

export interface ToolCallMessage {
  type: 'tool-call';
  id: number;
  callId: number;
  name: string;
  args: unknown;
}

export interface ToolResultMessage {
  type: 'tool-result';
  id: number;
  callId: number;
  result?: unknown;
  error?: string;
}

export interface DoneMessage {
  type: 'done';
  id: number;
  result: unknown;
  logs: string[];
  logsTruncated: boolean;
  stats: RunStats;
}

export interface ErrorMessage {
  type: 'error';
  id: number;
  message: string;
  logs: string[];
  logsTruncated: boolean;
  stats: RunStats;
}

export type PageToWorker = RunMessage | ToolResultMessage;
export type WorkerToPage = ToolCallMessage | DoneMessage | ErrorMessage;
