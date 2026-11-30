/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import React from 'react';
import { BrowserRouter } from 'react-router-dom';
import '@testing-library/react/dont-cleanup-after-each';
import { cleanup, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { 
  assistantServer, 
  mockHealthDisabled, 
  mockHealthNotConfigured,
  mockChatBusy,
  mockChatTimeout,
  mockChatError,
  mockChatDisabled,
  mockChatInterrupted,
  mockHealthEnabled,
  mockHealthCodeMode,
  mockCodeGenerate,
  mockCodeTool,
  mockCodeSummarize,
  mockCodeSummarizePartial,
  mockCodeToolTruncated,
  mockCodeToolBudget,
  mockModels,
  mockModelsError,
  mockChatSuccess,
  mockChatDelayed,
  mockChatWithImage
} from '@tests/mocks/assistantMocks/assistantServer';
import Assistant from '@/v2/pages/assistant/assistant';
import { vi } from 'vitest';
import { http, HttpResponse } from 'msw';
import {
  CHATBOT_ENDPOINTS,
  CODE_MODE_BUDGET_MESSAGE,
  CODE_MODE_PARTIAL_WARNING,
  RECON_LOGS_HINT
} from '@/v2/constants/chatbot.constants';
import type { HostTransport } from '@/v2/pages/assistant/codeMode/CodeRunner';

// jsdom has no Worker, so the sandbox runner is replaced; its own tests cover the real one.
const runMock = vi.hoisted(() => vi.fn());
const cancelMock = vi.hoisted(() => vi.fn());
vi.mock('@/v2/pages/assistant/codeMode/CodeRunner', () => ({
  CodeRunner: class {
    run = runMock;
    cancel = cancelMock;
  }
}));

const WrappedAssistantComponent = () => {
  return (
    <BrowserRouter>
      <Assistant />
    </BrowserRouter>
  )
}

vi.mock('@/v2/hooks/useAPIData.hook', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/v2/hooks/useAPIData.hook')>();
  return {
    ...actual,
    useApiData: <T,>(url: string, defaultValue: T, options = {}) =>
      actual.useApiData(url, defaultValue, {
        ...options,
        retryAttempts: 0,
        retryDelay: 0,
      }),
  };
});

describe('Assistant Tests', () => {
  afterEach(() => {
    assistantServer.resetHandlers();
    sessionStorage.clear();
    cleanup();
  });

  beforeAll(() => {
    assistantServer.listen();
  });

  afterAll(() => {
    assistantServer.close();
  });

  it('renders disabled state when health check returns enabled=false', async () => {
    assistantServer.use(mockHealthDisabled);
    render(<WrappedAssistantComponent />);
    
    await waitFor(() => {
      expect(screen.getByText('Recon AI is Disabled')).toBeVisible();
    });
  });

  it('renders not configured state when health check returns llmClientAvailable=false', async () => {
    assistantServer.use(mockHealthNotConfigured);
    render(<WrappedAssistantComponent />);
    
    await waitFor(() => {
      expect(screen.getByText('Recon AI is Not Configured')).toBeVisible();
    });
  });

  it('renders empty state when enabled and configured', async () => {
    assistantServer.use(mockHealthEnabled, mockModels);
    render(<WrappedAssistantComponent />);
    
    await waitFor(() => {
      expect(screen.getByText('Welcome to Recon AI')).toBeVisible();
    });
    
    // Seed prompts should be visible
    expect(screen.getByText('How many unhealthy containers are there?')).toBeVisible();
  });

  it('sends a message and renders markdown response', async () => {
    assistantServer.use(mockHealthEnabled, mockModels, mockChatSuccess);
    render(<WrappedAssistantComponent />);
    
    await waitFor(() => {
      expect(screen.getByText('Welcome to Recon AI')).toBeVisible();
    });

    // Type a message
    const input = screen.getByPlaceholderText('Ask Recon AI about your cluster...');
    await userEvent.type(input, 'Hello');
    
    // Click send
    const sendButton = screen.getByRole('button', { name: /send/i });
    await userEvent.click(sendButton);

    // Wait for the response
    await waitFor(() => {
      // Markdown bold should render as a strong tag
      expect(screen.getByText('Markdown')).toHaveStyle('font-weight: bolder');
      // Table should render
      expect(screen.getByRole('table')).toBeVisible();
    });
  });

  it('does not render images in markdown responses', async () => {
    assistantServer.use(mockHealthEnabled, mockModels, mockChatWithImage);
    render(<WrappedAssistantComponent />);

    await waitFor(() => {
      expect(screen.getByText('Welcome to Recon AI')).toBeVisible();
    });

    const input = screen.getByPlaceholderText('Ask Recon AI about your cluster...');
    await userEvent.type(input, 'Hello');
    await userEvent.click(screen.getByRole('button', { name: /send/i }));

    await waitFor(() => {
      expect(screen.getByText(/Cluster summary/)).toBeVisible();
    });
    expect(document.querySelector('img[src^="http://example.com"]')).toBeNull();
  });

  it('shows error bubble on 503 busy', async () => {
    assistantServer.use(mockHealthEnabled, mockModels, mockChatBusy);
    render(<WrappedAssistantComponent />);
    
    await waitFor(() => {
      expect(screen.getByText('Welcome to Recon AI')).toBeVisible();
    });

    const input = screen.getByPlaceholderText('Ask Recon AI about your cluster...');
    await userEvent.type(input, 'Hello');
    
    const sendButton = screen.getByRole('button', { name: /send/i });
    await userEvent.click(sendButton);

    await waitFor(() => {
      expect(screen.getByText('The chatbot is currently handling too many requests. Please try again in a moment.')).toBeVisible();
    });
  });

  it('shows error bubble on 504 timeout', async () => {
    assistantServer.use(mockHealthEnabled, mockModels, mockChatTimeout);
    render(<WrappedAssistantComponent />);
    
    await waitFor(() => {
      expect(screen.getByText('Welcome to Recon AI')).toBeVisible();
    });

    const input = screen.getByPlaceholderText('Ask Recon AI about your cluster...');
    await userEvent.type(input, 'Hello');
    
    const sendButton = screen.getByRole('button', { name: /send/i });
    await userEvent.click(sendButton);

    await waitFor(() => {
      expect(screen.getByText('The chatbot request timed out. The LLM or Recon API took too long to respond. Please try again or use a different model.')).toBeVisible();
    });
  });

  it('shows error bubble on 500 error', async () => {
    assistantServer.use(mockHealthEnabled, mockModels, mockChatError);
    render(<WrappedAssistantComponent />);
    
    await waitFor(() => {
      expect(screen.getByText('Welcome to Recon AI')).toBeVisible();
    });

    const input = screen.getByPlaceholderText('Ask Recon AI about your cluster...');
    await userEvent.type(input, 'Hello');
    
    const sendButton = screen.getByRole('button', { name: /send/i });
    await userEvent.click(sendButton);

    await waitFor(() => {
      expect(screen.getByText(/An error occurred while processing your request/)).toBeVisible();
      expect(screen.getByText(RECON_LOGS_HINT, { exact: false })).toBeVisible();
    });
  });

  it('shows provider-specific error bubble on 500 error for OpenAI', async () => {
    assistantServer.use(mockHealthEnabled, mockModels, mockChatError);
    render(<WrappedAssistantComponent />);

    await waitFor(() => {
      expect(screen.getByText('Welcome to Recon AI')).toBeVisible();
    });

    await userEvent.click(screen.getByText('Default Provider'));
    await userEvent.click(screen.getByText('OpenAI'));

    const input = screen.getByPlaceholderText('Ask Recon AI about your cluster...');
    await userEvent.type(input, 'Hello');
    await userEvent.click(screen.getByRole('button', { name: /send/i }));

    await waitFor(() => {
      expect(screen.getByText(/OpenAI could not complete this request/)).toBeVisible();
      expect(screen.getByText(RECON_LOGS_HINT, { exact: false })).toBeVisible();
    });
  });

  it('shows provider-specific error bubble on 500 error for Gemini', async () => {
    assistantServer.use(mockHealthEnabled, mockModels, mockChatError);
    render(<WrappedAssistantComponent />);

    await waitFor(() => {
      expect(screen.getByText('Welcome to Recon AI')).toBeVisible();
    });

    await userEvent.click(screen.getByText('Default Provider'));
    await userEvent.click(screen.getByText('Google Gemini'));

    const input = screen.getByPlaceholderText('Ask Recon AI about your cluster...');
    await userEvent.type(input, 'Hello');
    await userEvent.click(screen.getByRole('button', { name: /send/i }));

    await waitFor(() => {
      expect(screen.getByText(/Google Gemini could not complete this request/)).toBeVisible();
      expect(screen.getByText(RECON_LOGS_HINT, { exact: false })).toBeVisible();
    });
  });

  it('shows provider-specific error bubble on 500 error for Anthropic', async () => {
    assistantServer.use(mockHealthEnabled, mockModels, mockChatError);
    render(<WrappedAssistantComponent />);

    await waitFor(() => {
      expect(screen.getByText('Welcome to Recon AI')).toBeVisible();
    });

    await userEvent.click(screen.getByText('Default Provider'));
    await userEvent.click(screen.getByText('Anthropic Claude'));

    const input = screen.getByPlaceholderText('Ask Recon AI about your cluster...');
    await userEvent.type(input, 'Hello');
    await userEvent.click(screen.getByRole('button', { name: /send/i }));

    await waitFor(() => {
      expect(screen.getByText(/Anthropic Claude could not complete this request/)).toBeVisible();
      expect(screen.getByText(RECON_LOGS_HINT, { exact: false })).toBeVisible();
    });
  });

  it('shows error bubble on 503 chat disabled', async () => {
    assistantServer.use(mockHealthEnabled, mockModels, mockChatDisabled);
    render(<WrappedAssistantComponent />);
    
    await waitFor(() => {
      expect(screen.getByText('Welcome to Recon AI')).toBeVisible();
    });

    const input = screen.getByPlaceholderText('Ask Recon AI about your cluster...');
    await userEvent.type(input, 'Hello');
    
    const sendButton = screen.getByRole('button', { name: /send/i });
    await userEvent.click(sendButton);

    await waitFor(() => {
      expect(screen.getByText('Chatbot service is not enabled')).toBeVisible();
    });
  });

  it('shows error bubble on 503 interrupted', async () => {
    assistantServer.use(mockHealthEnabled, mockModels, mockChatInterrupted);
    render(<WrappedAssistantComponent />);
    
    await waitFor(() => {
      expect(screen.getByText('Welcome to Recon AI')).toBeVisible();
    });

    const input = screen.getByPlaceholderText('Ask Recon AI about your cluster...');
    await userEvent.type(input, 'Hello');
    
    const sendButton = screen.getByRole('button', { name: /send/i });
    await userEvent.click(sendButton);

    await waitFor(() => {
      expect(screen.getByText('Request was interrupted. Please try again.')).toBeVisible();
    });
  });

  it('handles models fetch failure gracefully', async () => {
    assistantServer.use(mockHealthEnabled, mockModelsError);
    render(<WrappedAssistantComponent />);
    
    await waitFor(() => {
      expect(screen.getByText('Welcome to Recon AI')).toBeVisible();
    });
    
    // Default model should be selected or available even if fetch fails
    expect(screen.getByText('Default Provider')).toBeVisible();
  });

  it('disables send button while in-flight', async () => {
    // Delay the response to test in-flight state
    assistantServer.use(
      mockHealthEnabled,
      mockModels,
      mockChatDelayed
    );
    
    render(<WrappedAssistantComponent />);
    
    await waitFor(() => {
      expect(screen.getByText('Welcome to Recon AI')).toBeVisible();
    });

    const input = screen.getByPlaceholderText('Ask Recon AI about your cluster...');
    await userEvent.type(input, 'Hello');
    
    const sendButton = screen.getByRole('button', { name: /send/i });
    await userEvent.click(sendButton);

    // Stop button should appear, send button should be gone or disabled
    await waitFor(() => {
      expect(screen.getByRole('button', { name: /stop/i })).toBeVisible();
    });
    
    // Wait for completion
    await waitFor(() => {
      expect(screen.getByText('Delayed')).toBeVisible();
    });
  });
  describe('Code Mode', () => {
    const sendQuestion = async (text: string) => {
      const input = screen.getByPlaceholderText('Ask Recon AI about your cluster...');
      await userEvent.type(input, text);
      await userEvent.click(screen.getByRole('button', { name: /send/i }));
    };

    const outcome = (result: unknown) => ({
      result,
      logs: [],
      logsTruncated: false,
      stats: {
        calls: 1,
        maxInFlight: 1,
        elapsedMs: 5,
        guestCpuMs: 1
      }
    });

    const codeReply = (executionId: string, code: string) => ({
      kind: 'code',
      executionId,
      code
    });

    const answerReply = {
      kind: 'answer',
      response: 'Ozone is an object store.',
      success: true
    };

    beforeEach(() => {
      runMock.mockReset();
      cancelMock.mockReset();
    });

    it('has no Code Mode switch, and sends questions to /chat when the server has it disabled', async () => {
      assistantServer.use(mockHealthEnabled, mockModels);
      render(<WrappedAssistantComponent />);
      await waitFor(() => expect(screen.getByText('Welcome to Recon AI')).toBeVisible());

      expect(screen.queryByRole('switch', { name: /code mode/i })).toBeNull();
      await sendQuestion('How many datanodes?');

      await waitFor(() => expect(screen.getByText(/This is a/)).toBeVisible());
      expect(screen.queryByText('Answered in Standard Mode')).toBeNull();
    });

    it('runs the generated program and shows the answer with the program', async () => {
      const seen: unknown[] = [];
      runMock.mockImplementation(async (_code: string, transport: HostTransport) => {
        await transport.call('api_v1_datanodes', {}, new AbortController().signal);
        return outcome({ total: 3 });
      });
      assistantServer.use(
        mockHealthCodeMode,
        mockModels,
        mockCodeGenerate([codeReply('e1', 'return 3;')], seen),
        mockCodeTool,
        mockCodeSummarize
      );
      render(<WrappedAssistantComponent />);
      await waitFor(() => expect(screen.getByText('Welcome to Recon AI')).toBeVisible());

      await sendQuestion('How many datanodes?');

      await waitFor(() => expect(screen.getByText('There are 3 datanodes.')).toBeVisible());
      expect(screen.getByText('Program (1 tool call)')).toBeInTheDocument();
      expect(screen.getByText('api_v1_datanodes × 1')).toBeInTheDocument();
      expect(screen.queryByText(CODE_MODE_PARTIAL_WARNING)).toBeNull();
      // Highlighting splits the program into spans, so read the whole <pre>.
      expect(document.querySelector('.message-program pre')).toHaveTextContent('return 3;');
      const meta = document.querySelector('.message-meta');
      expect(meta).toHaveTextContent('Code Mode');
      expect(meta).toHaveTextContent('1 tool call');
      expect(seen).toHaveLength(1);
    });

    it('shows a plain answer without running a program', async () => {
      runMock.mockRejectedValue(new Error('must not run'));
      assistantServer.use(
        mockHealthCodeMode,
        mockModels,
        mockCodeGenerate([answerReply], [])
      );
      render(<WrappedAssistantComponent />);
      await waitFor(() => expect(screen.getByText('Welcome to Recon AI')).toBeVisible());

      await sendQuestion('What is Ozone?');

      await waitFor(() => expect(screen.getByText('Ozone is an object store.')).toBeVisible());
      expect(runMock).not.toHaveBeenCalled();
      expect(screen.queryByText('Program')).toBeNull();
    });

    it('repairs a failed program once and shows the repaired program', async () => {
      const seen: Array<Record<string, unknown>> = [];
      runMock
        .mockRejectedValueOnce(new Error('boom'))
        .mockResolvedValueOnce(outcome({ total: 3 }));
      assistantServer.use(
        mockHealthCodeMode,
        mockModels,
        mockCodeGenerate([
          codeReply('e1', 'return broken;'),
          codeReply('e2', 'return 3;')
        ], seen),
        mockCodeSummarize
      );
      render(<WrappedAssistantComponent />);
      await waitFor(() => expect(screen.getByText('Welcome to Recon AI')).toBeVisible());

      await sendQuestion('How many datanodes?');

      await waitFor(() => expect(screen.getByText('There are 3 datanodes.')).toBeVisible());
      expect(seen).toHaveLength(2);
      expect(seen[1].previousExecutionId).toBe('e1');
      expect(seen[1].previousError).toBe('boom');
      expect(document.querySelector('.message-program pre')).toHaveTextContent('return 3;');
    });

    it('falls back to Standard Mode when the repaired program fails too', async () => {
      runMock.mockRejectedValue(new Error('boom'));
      assistantServer.use(
        mockHealthCodeMode,
        mockModels,
        mockCodeGenerate([
          codeReply('e1', 'a'),
          codeReply('e2', 'b')
        ], [])
      );
      render(<WrappedAssistantComponent />);
      await waitFor(() => expect(screen.getByText('Welcome to Recon AI')).toBeVisible());

      await sendQuestion('How many datanodes?');

      await waitFor(() => expect(screen.getByText('Answered in Standard Mode')).toBeVisible());
      expect(screen.getByText(/This is a/)).toBeVisible();
      expect(document.querySelector('.message-meta')).toHaveTextContent('Standard fallback');
      expect(runMock).toHaveBeenCalledTimes(2);
    });

    it('shows the running step and the tool call count while the program runs', async () => {
      let release: () => void = () => undefined;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      runMock.mockImplementation(async (_code: string, transport: HostTransport) => {
        await transport.call('api_v1_datanodes', {}, new AbortController().signal);
        await gate;
        return outcome({ total: 3 });
      });
      assistantServer.use(
        mockHealthCodeMode,
        mockModels,
        mockCodeGenerate([codeReply('e1', 'return 3;')], []),
        mockCodeTool,
        mockCodeSummarize
      );
      render(<WrappedAssistantComponent />);
      await waitFor(() => expect(screen.getByText('Welcome to Recon AI')).toBeVisible());

      await sendQuestion('How many datanodes?');

      await waitFor(() => expect(screen.getByText('Executing tools... (1 tool call)')).toBeVisible());
      expect(screen.queryByText(/may time out/)).toBeNull();
      // The live panel shows the real step and a chip per tool with its running count.
      expect(document.querySelector('.exec-step.active')).toHaveTextContent('Execute tools');
      expect(document.querySelector('.exec-step.done')).toHaveTextContent('Search tools');
      // The live panel never talks about code.
      expect(document.querySelector('.loading-bubble')).not.toHaveTextContent(/program|code/i);
      expect(document.querySelector('.tool-chip')).toHaveTextContent('api_v1_datanodes1');

      release();
      await waitFor(() => expect(screen.getByText('There are 3 datanodes.')).toBeVisible());
    });

    it('warns about a partial scan when the server reports a budget hit', async () => {
      runMock.mockImplementation(async (_code: string, transport: HostTransport) => {
        await transport.call('api_v1_datanodes', {}, new AbortController().signal);
        return outcome({ total: 3 });
      });
      assistantServer.use(
        mockHealthCodeMode,
        mockModels,
        mockCodeGenerate([codeReply('e1', 'return 3;')], []),
        mockCodeTool,
        mockCodeSummarizePartial
      );
      render(<WrappedAssistantComponent />);
      await waitFor(() => expect(screen.getByText('Welcome to Recon AI')).toBeVisible());

      await sendQuestion('How many datanodes?');

      await waitFor(() => expect(screen.getByText(CODE_MODE_PARTIAL_WARNING)).toBeVisible());
    });

    it('warns about a partial scan when a tool result was truncated, even if the server says it was not', async () => {
      runMock.mockImplementation(async (_code: string, transport: HostTransport) => {
        await transport.call('api_v1_datanodes', {}, new AbortController().signal);
        return outcome({ total: 3 });
      });
      assistantServer.use(
        mockHealthCodeMode,
        mockModels,
        mockCodeGenerate([codeReply('e1', 'return 3;')], []),
        mockCodeToolTruncated,
        mockCodeSummarize
      );
      render(<WrappedAssistantComponent />);
      await waitFor(() => expect(screen.getByText('Welcome to Recon AI')).toBeVisible());

      await sendQuestion('How many datanodes?');

      await waitFor(() => expect(screen.getByText('There are 3 datanodes.')).toBeVisible());
      expect(screen.getByText(CODE_MODE_PARTIAL_WARNING)).toBeVisible();
    });

    it('shows the budget message and does not repair after a 429 from a tool call', async () => {
      const seen: unknown[] = [];
      runMock.mockImplementation(async (_code: string, transport: HostTransport) => {
        await transport.call('api_v1_datanodes', {}, new AbortController().signal);
        return outcome({ total: 3 });
      });
      assistantServer.use(
        mockHealthCodeMode,
        mockModels,
        mockCodeGenerate([codeReply('e1', 'return 3;'), codeReply('e2', 'return 4;')], seen),
        mockCodeToolBudget,
        mockCodeSummarize
      );
      render(<WrappedAssistantComponent />);
      await waitFor(() => expect(screen.getByText('Welcome to Recon AI')).toBeVisible());

      await sendQuestion('How many datanodes?');

      await waitFor(() => expect(screen.getByText(CODE_MODE_BUDGET_MESSAGE)).toBeVisible());
      expect(screen.queryByText('Answered in Standard Mode')).toBeNull();
      expect(seen).toHaveLength(1);
      expect(runMock).toHaveBeenCalledTimes(1);
    });

    it('falls back to Standard Mode without repairing when the sandbox cannot start', async () => {
      const seen: unknown[] = [];
      runMock.mockRejectedValue(new Error('sandbox unavailable: Refused to create a worker'));
      assistantServer.use(
        mockHealthCodeMode,
        mockModels,
        mockCodeGenerate([codeReply('e1', 'return 3;'), codeReply('e2', 'return 4;')], seen)
      );
      render(<WrappedAssistantComponent />);
      await waitFor(() => expect(screen.getByText('Welcome to Recon AI')).toBeVisible());

      await sendQuestion('How many datanodes?');

      await waitFor(() => expect(screen.getByText('Answered in Standard Mode')).toBeVisible());
      expect(screen.queryByText(CODE_MODE_BUDGET_MESSAGE)).toBeNull();
      expect(seen).toHaveLength(1);
      expect(runMock).toHaveBeenCalledTimes(1);
    });

    it('falls back to Standard Mode when /code/generate is not available', async () => {
      assistantServer.use(
        mockHealthCodeMode,
        mockModels,
        http.post(CHATBOT_ENDPOINTS.CODE_GENERATE, () =>
          HttpResponse.json({ error: 'Code Mode is not enabled' }, { status: 404 }))
      );
      render(<WrappedAssistantComponent />);
      await waitFor(() => expect(screen.getByText('Welcome to Recon AI')).toBeVisible());

      await sendQuestion('How many datanodes?');

      await waitFor(() => expect(screen.getByText('Answered in Standard Mode')).toBeVisible());
      expect(runMock).not.toHaveBeenCalled();
    });

    it('cancels the runner on Stop and requests no summary', async () => {
      let summarizeCalls = 0;
      runMock.mockImplementation(() => new Promise(() => undefined));
      assistantServer.use(
        mockHealthCodeMode,
        mockModels,
        mockCodeGenerate([codeReply('e1', 'return 3;')], []),
        http.post(CHATBOT_ENDPOINTS.CODE_SUMMARIZE, () => {
          summarizeCalls += 1;
          return HttpResponse.json({ response: 'unused', success: true });
        })
      );
      render(<WrappedAssistantComponent />);
      await waitFor(() => expect(screen.getByText('Welcome to Recon AI')).toBeVisible());

      await sendQuestion('How many datanodes?');

      await waitFor(() => expect(screen.getByText('Executing tools...')).toBeVisible());
      await userEvent.click(screen.getByRole('button', { name: /stop/i }));

      expect(cancelMock).toHaveBeenCalled();
      await waitFor(() => expect(screen.queryByText('Executing tools...')).toBeNull());
      expect(summarizeCalls).toBe(0);
    });
  });
});
