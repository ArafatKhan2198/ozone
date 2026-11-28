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

import React from 'react';
import { CODE_MODE_PARTIAL_WARNING } from '@/v2/constants/chatbot.constants';

interface CodeDetailsProps {
  code: string;
  toolCalls?: Record<string, number>;
  truncated?: boolean;
}

/** The program Code Mode ran and the tools it called. Everything is rendered as text. */
const CodeDetails: React.FC<CodeDetailsProps> = ({ code, toolCalls, truncated }) => {
  const tools = Object.entries(toolCalls ?? {}).sort(([a], [b]) => a.localeCompare(b));
  const total = tools.reduce((sum, [, count]) => sum + count, 0);

  return (
    <>
      {truncated && <div className="code-mode-partial-warning" role="status">{CODE_MODE_PARTIAL_WARNING}</div>}
      <details className="message-program">
        <summary>{total > 0 ? `Program (${total} tool ${total === 1 ? 'call' : 'calls'})` : 'Program'}</summary>
        {tools.length > 0 && (
          <ul className="message-program-tools">
            {tools.map(([name, count]) => (
              <li key={name}>{`${name} × ${count}`}</li>
            ))}
          </ul>
        )}
        <pre>{code}</pre>
      </details>
    </>
  );
};

export default CodeDetails;
