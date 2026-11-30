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

import React, { useState } from 'react';
import classNames from 'classnames';
import { CodeOutlined, DownOutlined } from '@ant-design/icons';
import { CODE_MODE_PARTIAL_WARNING } from '@/v2/constants/chatbot.constants';
import CodeBlock from './CodeBlock';

interface CodeDetailsProps {
  code: string;
  toolCalls?: Record<string, number>;
  truncated?: boolean;
}

/** The program Code Mode ran and the tools it called. Everything is rendered as text. */
const CodeDetails: React.FC<CodeDetailsProps> = ({ code, toolCalls, truncated }) => {
  const [open, setOpen] = useState(false);
  const tools = Object.entries(toolCalls ?? {}).sort(([a], [b]) => a.localeCompare(b));
  const total = tools.reduce((sum, [, count]) => sum + count, 0);
  const title = total > 0 ? `Program (${total} tool ${total === 1 ? 'call' : 'calls'})` : 'Program';

  return (
    <>
      {truncated && <div className="code-mode-partial-warning" role="status">{CODE_MODE_PARTIAL_WARNING}</div>}
      <div className={classNames('message-program', { open })}>
        <button
          type="button"
          className="run-card-header"
          aria-expanded={open}
          onClick={() => setOpen(prev => !prev)}
        >
          <CodeOutlined className="run-card-icon" />
          <span className="run-card-title">{title}</span>
          {truncated && <span className="run-card-badge">Partial</span>}
          <DownOutlined className="run-card-chevron" />
        </button>
        <div className="run-card-body">
          <div className="run-card-body-inner">
            {tools.length > 0 && (
              <div className="run-card-section">
                <div className="run-card-label">Tool calls</div>
                <ul className="message-program-tools">
                  {tools.map(([name, count]) => (
                    <li key={name}>
                      {`${name} × ${count}`}
                      <span className="tool-bar" aria-hidden="true">
                        <span className="tool-bar-fill" style={{ width: `${(count / total) * 100}%` }} />
                      </span>
                    </li>
                  ))}
                </ul>
              </div>
            )}
            <div className="run-card-section">
              <div className="run-card-label">Program</div>
              <CodeBlock code={code} language="javascript" maxHeight={360} />
            </div>
          </div>
        </div>
      </div>
    </>
  );
};

export default CodeDetails;
