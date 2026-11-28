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
import {
  CHATBOT_ENDPOINTS,
  CODE_MODE_BUDGET_MESSAGE,
  CODE_MODE_SANDBOX_MESSAGE
} from '@/v2/constants/chatbot.constants';
import {
  ChatbotChatRequest,
  ChatbotChatResponse,
  ChatbotCodeGenerateRequest,
  ChatbotCodeGenerateResponse,
  ChatbotErrorResponse,
  CodeModeStep
} from '@/v2/types/chatbot.types';
import { CodeRunner, HostTransport } from './CodeRunner';
import { HostResult, isSandboxUnavailable } from './protocol';

/** Code Mode cannot answer this question, but Standard Mode may: the caller retries on /chat. */
export class CodeModeFallback extends Error {}

/** Not enabled, busy, a tool call failed on the server, or the result was too large. */
const FALLBACK_STATUSES = [404, 413, 502, 503];

function isFallbackStatus(error: unknown, extra: number[] = []): boolean {
  const status = (error as AxiosError | undefined)?.response?.status;
  return status !== undefined && (FALLBACK_STATUSES.includes(status) || extra.includes(status));
}

async function post<T>(url: string, body: unknown, signal: AbortSignal, extraFallbackStatuses: number[] = []):
  Promise<T> {
  try {
    const response = await axios.post(url, body, { signal });
    return response.data as T;
  } catch (error) {
    if (isFallbackStatus(error, extraFallbackStatuses)) {
      throw new CodeModeFallback(messageOf(error));
    }
    throw error;
  }
}

function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/** What one program run did: calls per tool, and whether a limit cut the scan short. */
interface Usage {
  toolCalls: Record<string, number>;
  truncated: boolean;
  budgetHit: boolean;
  /** A tool call got a status that a repaired program would hit again (see FALLBACK_STATUSES). */
  serverFailure: boolean;
}

function newUsage(): Usage {
  return { toolCalls: {}, truncated: false, budgetHit: false, serverFailure: false };
}

export type CodeModeProgress = (step: CodeModeStep, toolCalls: number) => void;

function totalCalls(usage: Usage): number {
  return Object.values(usage.toolCalls).reduce((sum, count) => sum + count, 0);
}

/** Each tool call goes to Recon with the execution id; a server error becomes the guest's error text. */
function transportFor(executionId: string, usage: Usage, onCall: () => void): HostTransport {
  return {
    async call(name: string, args: unknown, signal: AbortSignal): Promise<HostResult> {
      usage.toolCalls[name] = (usage.toolCalls[name] ?? 0) + 1;
      onCall();
      try {
        const result = await post<HostResult>(CHATBOT_ENDPOINTS.CODE_TOOL, { executionId, tool: name, args }, signal);
        if (result.truncated) {
          usage.truncated = true;
        }
        return result;
      } catch (error) {
        if (axios.isCancel(error)) {
          throw error;
        }
        const axiosError = error as AxiosError<ChatbotErrorResponse>;
        if (axiosError.response?.status === 429) {
          usage.truncated = true;
          usage.budgetHit = true;
        }
        if (isFallbackStatus(error)) {
          usage.serverFailure = true;
        }
        throw new Error(axiosError.response?.data?.error || axiosError.message);
      }
    }
  };
}

async function runProgram(runner: CodeRunner, executionId: string, code: string, usage: Usage,
  onCall: () => void): Promise<unknown> {
  const outcome = await runner.run(code, transportFor(executionId, usage, onCall));
  if (outcome.result === undefined) {
    throw new Error('The program returned no value');
  }
  return outcome.result;
}

/**
 * One Code Mode question: Recon writes a program, the browser runs it in the sandbox, and Recon
 * summarizes the small value it returns. A program that fails gets one repair attempt.
 */
export async function runCodeModeTurn(
  body: ChatbotChatRequest,
  runner: CodeRunner,
  signal: AbortSignal,
  onProgress: CodeModeProgress = () => undefined
): Promise<ChatbotChatResponse> {
  onProgress('generating', 0);
  // 429 here is the per-user run cap; a tool call's 429 is the call budget and is not a fallback.
  const first = await post<ChatbotCodeGenerateResponse>(CHATBOT_ENDPOINTS.CODE_GENERATE, body, signal, [429]);
  if (first.kind === 'answer') {
    return { response: first.response, success: first.success };
  }

  let { executionId, code } = first;
  let usage = newUsage();
  const reportRunning = () => onProgress('running', totalCalls(usage));
  let result: unknown;
  try {
    reportRunning();
    result = await runProgram(runner, executionId, code, usage, reportRunning);
  } catch (error) {
    if (signal.aborted) {
      throw new axios.CanceledError('cancelled');
    }
    if (isSandboxUnavailable(error)) {
      // A repaired program would not run either.
      throw new CodeModeFallback(CODE_MODE_SANDBOX_MESSAGE);
    }
    if (usage.budgetHit) {
      // A repaired program would hit the same budget.
      throw new Error(CODE_MODE_BUDGET_MESSAGE);
    }
    if (usage.serverFailure) {
      // A repaired program would hit the same server failure.
      throw new CodeModeFallback(messageOf(error));
    }
    const repair: ChatbotCodeGenerateRequest = {
      ...body,
      previousExecutionId: executionId,
      previousError: messageOf(error)
    };
    onProgress('generating', 0);
    const second = await post<ChatbotCodeGenerateResponse>(CHATBOT_ENDPOINTS.CODE_GENERATE, repair, signal, [429]);
    if (second.kind === 'answer') {
      return { response: second.response, success: second.success };
    }
    ({ executionId, code } = second);
    usage = newUsage();
    try {
      reportRunning();
      result = await runProgram(runner, executionId, code, usage, reportRunning);
    } catch (secondError) {
      if (signal.aborted) {
        throw new axios.CanceledError('cancelled');
      }
      if (isSandboxUnavailable(secondError)) {
        throw new CodeModeFallback(CODE_MODE_SANDBOX_MESSAGE);
      }
      if (usage.budgetHit) {
        throw new Error(CODE_MODE_BUDGET_MESSAGE);
      }
      throw new CodeModeFallback(`The generated program failed: ${messageOf(secondError)}`);
    }
  }

  onProgress('summarizing', totalCalls(usage));
  const summary = await post<ChatbotChatResponse>(
    CHATBOT_ENDPOINTS.CODE_SUMMARIZE,
    { executionId, result },
    signal
  );
  return { ...summary, code, toolCalls: usage.toolCalls, truncated: summary.partial === true || usage.truncated };
}
