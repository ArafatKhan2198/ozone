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

import React, { useEffect, useMemo, useRef, useState } from 'react';
import { CheckOutlined, CopyOutlined } from '@ant-design/icons';
import { copyToClipboard } from '@/utils/clipboard';
import { highlightLines } from '@/v2/utils/highlight';

interface CodeBlockProps {
  code: string;
  language?: string;
  maxHeight?: number;
}

/** Highlighted code with line numbers and a copy button. Tokens are rendered as React text, never as HTML. */
const CodeBlock: React.FC<CodeBlockProps> = ({ code, language, maxHeight }) => {
  const [copied, setCopied] = useState(false);
  const timer = useRef<ReturnType<typeof setTimeout>>();
  const lines = useMemo(() => highlightLines(code, language), [code, language]);

  useEffect(() => () => clearTimeout(timer.current), []);

  const handleCopy = async () => {
    if (await copyToClipboard(code)) {
      setCopied(true);
      clearTimeout(timer.current);
      timer.current = setTimeout(() => setCopied(false), 2000);
    }
  };

  return (
    <div className="code-block">
      <div className="code-block-header">
        <span className="code-block-lang">{language || 'text'}</span>
        <button type="button" className="code-block-copy" onClick={handleCopy} aria-label="Copy code">
          {copied ? <CheckOutlined /> : <CopyOutlined />}
          <span>{copied ? 'Copied' : 'Copy'}</span>
        </button>
      </div>
      <pre className="code-block-pre" style={maxHeight ? { maxHeight } : undefined}>
        <code>
          {lines.map((line, lineIndex) => (
            <span className="code-line" key={lineIndex}>
              {line.map((token, tokenIndex) => (
                <span className={`tok-${token.type}`} key={tokenIndex}>{token.text}</span>
              ))}
              {'\n'}
            </span>
          ))}
        </code>
      </pre>
    </div>
  );
};

export default CodeBlock;
