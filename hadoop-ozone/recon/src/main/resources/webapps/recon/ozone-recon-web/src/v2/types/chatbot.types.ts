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

export interface ChatbotHealthResponse {
  enabled: boolean;
  llmClientAvailable: boolean;
  codeModeEnabled?: boolean;
}

export interface ChatbotModelsResponse {
  models: string[];
}

export interface ChatbotHistoryTurn {
  role: 'user' | 'assistant';
  content: string;
}

export interface ChatbotChatRequest {
  query: string;
  model?: string;
  provider?: string;
  userId?: string;
  // Recent prior turns resent for context (V1 client-side memory). The server
  // trims/validates these; they are a disambiguation hint only.
  history?: ChatbotHistoryTurn[];
}

export type CodeModeStep = 'generating' | 'running' | 'summarizing' | 'fallback';

export interface ChatbotChatResponse {
  response: string;
  success: boolean;
  // Code Mode only: the program that produced the answer.
  code?: string;
  // Code Mode only: the server hit a budget while the program ran.
  partial?: boolean;
  // Code Mode only: tool name to number of calls the program made, and whether the scan was partial.
  toolCalls?: Record<string, number>;
  truncated?: boolean;
}

export interface ChatbotCodeGenerateRequest extends ChatbotChatRequest {
  previousExecutionId?: string;
  previousError?: string;
}

export type ChatbotCodeGenerateResponse =
  | { kind: 'code'; executionId: string; code: string }
  | { kind: 'answer'; response: string; success: boolean };

export interface ChatbotErrorResponse {
  error: string;
}

export interface ChatMessage {
  id: string;
  role: 'user' | 'assistant';
  text: string;
  timestamp: number;
  model?: string;
  provider?: string;
  // Code Mode: set on the question that used it, and on the answer with the program that ran.
  codeMode?: boolean;
  code?: string;
  toolCalls?: Record<string, number>;
  truncated?: boolean;
  // Code Mode could not run, so Standard Mode answered.
  fallback?: boolean;
  // Assistant answers: how long the request took, in milliseconds.
  durationMs?: number;
}

export interface CodeModeProgressDetail {
  // Live per-tool call counts for the current run.
  toolCalls: Record<string, number>;
  // The program, once generated.
  code?: string;
  // 2 means the first program failed and this is the repair run.
  attempt: 1 | 2;
}

export interface CodeProgressState {
  step: CodeModeStep;
  calls: number;
  detail?: CodeModeProgressDetail;
}
