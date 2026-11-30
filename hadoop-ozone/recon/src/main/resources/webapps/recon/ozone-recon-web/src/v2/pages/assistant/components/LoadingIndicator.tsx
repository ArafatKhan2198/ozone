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

import React, { useMemo } from 'react';
import classNames from 'classnames';
import { CheckOutlined } from '@ant-design/icons';
import ReconAIMark from './ReconAIMark';
import { CODE_MODE_STEP_TEXT, LOADING_STAGES } from '@/v2/constants/chatbot.constants';
import { CodeProgressState } from '@/v2/types/chatbot.types';

interface LoadingIndicatorProps {
  elapsedSeconds: number;
  codeProgress?: CodeProgressState;
}

const CODE_STEPS = [
  { key: 'generating', label: 'Search tools' },
  { key: 'running', label: 'Execute tools' },
  { key: 'summarizing', label: 'Summarize output' }
];

const LoadingIndicator: React.FC<LoadingIndicatorProps> = ({ elapsedSeconds, codeProgress }) => {
  // Code Mode runs several requests, each with its own timeout, so the single-request warning does not apply.
  const isLong = !codeProgress && elapsedSeconds > 60;
  const activeIndex = CODE_STEPS.findIndex(step => step.key === codeProgress?.step);
  // The timeline shows real events, so it is only drawn for a Code Mode run that has not fallen back.
  const showTimeline = activeIndex >= 0;
  const detail = codeProgress?.detail;
  const tools = Object.entries(detail?.toolCalls ?? {}).sort(([a], [b]) => a.localeCompare(b));

  const currentStageText = useMemo(() => {
    if (codeProgress) {
      const text = CODE_MODE_STEP_TEXT[codeProgress.step];
      return codeProgress.step === 'running' && codeProgress.calls > 0
        ? `${text} (${codeProgress.calls} tool ${codeProgress.calls === 1 ? 'call' : 'calls'})`
        : text;
    }
    for (const stage of LOADING_STAGES) {
      if (elapsedSeconds <= stage.maxSeconds) {
        return stage.text;
      }
    }
    return LOADING_STAGES[LOADING_STAGES.length - 1].text;
  }, [elapsedSeconds, codeProgress]);

  return (
    <div className="message-turn assistant-turn loading-bubble">
      <div className="turn-byline">
        <ReconAIMark size={16} active={true} />
        <span>Recon AI</span>
      </div>
      <div className="execution-panel">
        {showTimeline && (
          <ol className="exec-steps">
            {CODE_STEPS.map((step, index) => {
              const state = index < activeIndex ? 'done' : index === activeIndex ? 'active' : 'pending';
              return (
                <li key={step.key} className={classNames('exec-step', state)}>
                  <span className="exec-step-marker" aria-hidden="true">
                    {state === 'done' && <CheckOutlined />}
                  </span>
                  <span className="exec-step-label">{step.label}</span>
                </li>
              );
            })}
          </ol>
        )}

        {showTimeline && detail?.attempt === 2 && (
          <div className="exec-note">Retrying with a different approach</div>
        )}

        {tools.length > 0 && (
          <div className="tool-chips">
            {tools.map(([name, count]) => (
              <span className="tool-chip" key={name}>
                <span className="tool-chip-name">{name}</span>
                <span className="tool-chip-count">{count}</span>
              </span>
            ))}
          </div>
        )}

        <div className="loading-status-row" role="status" aria-live="polite">
          <span className="loading-text shimmer-text">{currentStageText}</span>
          <span className="elapsed-pill">{`${elapsedSeconds}s`}</span>
        </div>

        {isLong && (
          <div className="loading-warning">
            This is taking longer than usual. The request may time out after 3 minutes.
          </div>
        )}
      </div>
    </div>
  );
};

export default LoadingIndicator;
