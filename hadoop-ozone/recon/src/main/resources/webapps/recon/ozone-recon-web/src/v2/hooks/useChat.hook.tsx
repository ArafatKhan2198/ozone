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

import { useState, useRef, useEffect, useCallback } from 'react';
import { AxiosPostHelper } from '@/utils/axiosRequestHelper';
import {
  ChatMessage,
  ChatbotChatRequest,
  ChatbotChatResponse,
  ChatbotErrorResponse,
  ChatbotHistoryTurn,
  CodeProgressState
} from '@/v2/types/chatbot.types';
import {
  CHATBOT_ENDPOINTS,
  CODE_MODE_BUDGET_MESSAGE,
  CODE_MODE_TOO_LARGE_MESSAGE,
  DEFAULT_MODEL_SENTINEL,
  getLlmProviderFailureMessage,
  isMaskedLlmProcessingError,
  RECON_LOGS_HINT
} from '@/v2/constants/chatbot.constants';
import { CodeRunner } from '@/v2/pages/assistant/codeMode/CodeRunner';
import { CodeModeFallback, runCodeModeTurn } from '@/v2/pages/assistant/codeMode/runCodeModeTurn';
import axios, { AxiosError } from 'axios';

export const useChat = () => {
  const [messages, setMessages] = useState<ChatMessage[]>(() => {
    const saved = sessionStorage.getItem('recon_ai_messages');
    if (saved) {
      try {
        return JSON.parse(saved);
      } catch (e) {
        console.error('Failed to parse saved chat messages', e);
      }
    }
    return [];
  });
  const [isInFlight, setIsInFlight] = useState(false);
  const isInFlightRef = useRef(false);
  const [elapsedSeconds, setElapsedSeconds] = useState(0);
  const [codeProgress, setCodeProgress] = useState<CodeProgressState | undefined>();
  const [errorBubble, setErrorBubble] = useState<string | null>(null);
  const [currentQuery, setCurrentQuery] = useState('');

  const controllerRef = useRef<AbortController | undefined>();
  const runnerRef = useRef<CodeRunner | undefined>();
  const timerRef = useRef<NodeJS.Timeout | undefined>();

  // Mirror of `messages` so sendMessage (whose deps intentionally exclude
  // `messages`) can read the current conversation without becoming stale.
  const messagesRef = useRef<ChatMessage[]>(messages);

  useEffect(() => {
    messagesRef.current = messages;
    try {
      sessionStorage.setItem('recon_ai_messages', JSON.stringify(messages));
    } catch (e) {
      // Best-effort persistence — ignore quota-exceeded/serialization errors.
      console.warn('Failed to persist chat messages to sessionStorage', e);
    }
  }, [messages]);

  const startTimer = useCallback(() => {
    setElapsedSeconds(0);
    timerRef.current = setInterval(() => {
      setElapsedSeconds(prev => prev + 1);
    }, 1000);
  }, []);

  const stopTimer = useCallback(() => {
    if (timerRef.current) {
      clearInterval(timerRef.current);
      timerRef.current = undefined;
    }
  }, []);

  useEffect(() => {
    return () => {
      stopTimer();
      if (controllerRef.current) {
        controllerRef.current.abort();
      }
      runnerRef.current?.cancel();
    };
  }, [stopTimer]);

  const cancelRequest = useCallback(() => {
    if (controllerRef.current) {
      controllerRef.current.abort('User cancelled the request');
      controllerRef.current = undefined;
    }
    runnerRef.current?.cancel();
    runnerRef.current = undefined;
    setCodeProgress(undefined);
    setIsInFlight(false);
    isInFlightRef.current = false;
    stopTimer();
  }, [stopTimer]);

  const sendMessage = useCallback(async (query: string, model?: string, provider?: string, codeMode = false) => {
    if (!query.trim() || isInFlightRef.current) return;

    setErrorBubble(null);
    setIsInFlight(true);
    isInFlightRef.current = true;
    setCurrentQuery(query);
    startTimer();

    const userMessage: ChatMessage = {
      id: crypto.randomUUID(),
      role: 'user',
      text: query,
      timestamp: Date.now(),
      model,
      provider,
      codeMode: codeMode || undefined
    };

    setMessages(prev => {
      // If the last message is a user message with the same text, don't append a new one
      if (prev.length > 0) {
        const lastMsg = prev[prev.length - 1];
        if (lastMsg.role === 'user' && lastMsg.text === query) {
          return prev;
        }
      }
      return [...prev, userMessage];
    });

    const requestBody: ChatbotChatRequest = {
      query: query.trim()
    };

    // Attach the prior turns (from before this question) as conversation history
    // so the server can resolve references like "that bucket" / "show me more".
    // Read from the ref to avoid a stale closure; the current question is sent
    // separately as `query`, not duplicated here. The server trims/validates it.
    // Cap client-side to the last 10 turns: the server keeps ~8, so sending more
    // just grows the upload for data it immediately discards.
    const history: ChatbotHistoryTurn[] = messagesRef.current.slice(-10).map(msg => ({
      role: msg.role,
      content: msg.text
    }));
    if (history.length > 0) {
      requestBody.history = history;
    }

    if (provider && provider !== DEFAULT_MODEL_SENTINEL) {
      requestBody.provider = provider;
    }

    if (model && model !== DEFAULT_MODEL_SENTINEL) {
      requestBody.model = model;
    }

    const startedAt = Date.now();
    let request: Promise<{ data: ChatbotChatResponse }>;
    let fellBack = false;
    if (codeMode) {
      // Code Mode: the browser runs the program the server wrote, then asks for a summary.
      controllerRef.current?.abort('New request initiated');
      const controller = new AbortController();
      controllerRef.current = controller;
      const runner = new CodeRunner();
      runnerRef.current = runner;
      request = runCodeModeTurn(
        requestBody,
        runner,
        controller.signal,
        (step, calls, detail) => setCodeProgress({ step, calls, detail })
      ).then(data => ({ data })).catch(async (error) => {
        // Code Mode cannot answer this question (not a cancel, not a budget limit): Standard Mode retries it.
        if (!(error instanceof CodeModeFallback) || controller.signal.aborted) {
          throw error;
        }
        setCodeProgress({ step: 'fallback', calls: 0 });
        const helper = AxiosPostHelper(CHATBOT_ENDPOINTS.CHAT, requestBody, undefined);
        controllerRef.current = helper.controller;
        const response = await helper.request;
        fellBack = true;
        return response;
      });
    } else {
      const helper = AxiosPostHelper(
        CHATBOT_ENDPOINTS.CHAT,
        requestBody,
        controllerRef.current,
        'New request initiated'
      );
      controllerRef.current = helper.controller;
      request = helper.request;
    }

    try {
      const response = await request;
      const data = response.data as ChatbotChatResponse;
      
      const assistantMessage: ChatMessage = {
        id: crypto.randomUUID(),
        role: 'assistant',
        text: data.response,
        timestamp: Date.now(),
        durationMs: Date.now() - startedAt,
        model: model !== DEFAULT_MODEL_SENTINEL ? model : undefined,
        provider: provider !== DEFAULT_MODEL_SENTINEL ? provider : undefined,
        code: data.code,
        toolCalls: data.toolCalls,
        truncated: data.truncated,
        fallback: fellBack || undefined
      };
      
      setMessages(prev => [...prev, assistantMessage]);
      setCurrentQuery('');
    } catch (error) {
      if (axios.isCancel(error)) {
        // Request was cancelled, do nothing
      } else {
        const axiosError = error as AxiosError<ChatbotErrorResponse>;
        const status = axiosError.response?.status;
        const errorText = axiosError.response?.data?.error || axiosError.message;
        
        let displayError = errorText;
        if (status === 503) {
          // Could be disabled or busy
          displayError = errorText || 'Service is currently busy. Please retry in a moment.';
        } else if (status === 504) {
          displayError = errorText || 'Request timed out. The query took too long to process. Please try a different or faster model.';
        } else if (status === 500) {
          if (isMaskedLlmProcessingError(errorText)) {
            displayError = getLlmProviderFailureMessage(provider, model);
          } else {
            displayError = `${errorText}\n\n${RECON_LOGS_HINT}`;
          }
        } else if (status === 400) {
          displayError = errorText || 'Invalid request. Please check your query.';
        } else if (status === 429) {
          displayError = CODE_MODE_BUDGET_MESSAGE;
        } else if (status === 413) {
          displayError = CODE_MODE_TOO_LARGE_MESSAGE;
        }

        setErrorBubble(displayError);
      }
    } finally {
      setCodeProgress(undefined);
      setIsInFlight(false);
      isInFlightRef.current = false;
      stopTimer();
    }
  }, [startTimer, stopTimer]);

  const clearMessages = useCallback(() => {
    setMessages([]);
    setErrorBubble(null);
    sessionStorage.removeItem('recon_ai_messages');
  }, []);

  return {
    messages,
    isInFlight,
    elapsedSeconds,
    codeProgress,
    errorBubble,
    currentQuery,
    sendMessage,
    cancelRequest,
    clearMessages,
    setCurrentQuery
  };
};
