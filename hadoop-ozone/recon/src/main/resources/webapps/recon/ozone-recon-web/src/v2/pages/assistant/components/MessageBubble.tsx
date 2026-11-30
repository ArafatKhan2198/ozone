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
import { Button, Tooltip } from 'antd';
import { CopyOutlined, CheckOutlined, ReloadOutlined } from '@ant-design/icons';
import { ChatMessage } from '@/v2/types/chatbot.types';
import classNames from 'classnames';
import { copyToClipboard } from '@/utils/clipboard';
import ReconAIMark from './ReconAIMark';
import CodeDetails from './CodeDetails';
import MarkdownContent from './MarkdownContent';

interface MessageBubbleProps {
  message: ChatMessage;
  isLatest?: boolean;
  onRegenerate?: () => void;
}

function formatDuration(ms: number): string {
  const seconds = ms / 1000;
  if (seconds < 60) {
    return `${seconds.toFixed(1)}s`;
  }
  return `${Math.floor(seconds / 60)}m ${Math.round(seconds % 60)}s`;
}

/** Only fields the message has are shown, so answers saved before these fields existed still render. */
function answerMetadata(message: ChatMessage): string[] {
  const toolTotal = Object.values(message.toolCalls ?? {}).reduce((sum, count) => sum + count, 0);
  const mode = message.fallback ? 'Standard fallback' : message.code ? 'Code Mode' : 'Standard';
  return [
    mode,
    message.model,
    message.durationMs !== undefined ? formatDuration(message.durationMs) : undefined,
    toolTotal > 0 ? `${toolTotal} tool ${toolTotal === 1 ? 'call' : 'calls'}` : undefined
  ].filter((field): field is string => Boolean(field));
}

const MessageBubble: React.FC<MessageBubbleProps> = ({ message, isLatest = false, onRegenerate }) => {
  const [copied, setCopied] = React.useState(false);
  const [copyFailed, setCopyFailed] = React.useState(false);

  const handleCopy = async () => {
    const didCopy = await copyToClipboard(message.text);
    if (didCopy) {
      setCopyFailed(false);
      setCopied(true);
      setTimeout(() => setCopied(false), 2000);
    } else {
      setCopied(false);
      setCopyFailed(true);
      setTimeout(() => setCopyFailed(false), 2000);
    }
  };

  if (message.role === 'user') {
    return (
      <div className="message-turn user-turn">
        <div className="message-text">{message.text}</div>
      </div>
    );
  }

  return (
    <div className={classNames('message-turn assistant-turn', { latest: isLatest })}>
      <div className="turn-byline">
        <ReconAIMark size={16} />
        <span>Recon AI</span>
      </div>
      <div className="message-markdown">
        <MarkdownContent>{message.text}</MarkdownContent>
        {message.fallback && <p className="message-fallback-note">Answered in Standard Mode</p>}
        {message.code && (
          <CodeDetails code={message.code} toolCalls={message.toolCalls} truncated={message.truncated} />
        )}
      </div>
      <div className="message-footer">
        <div className="message-meta">
          {answerMetadata(message).map(field => <span key={field}>{field}</span>)}
        </div>
        <div className="message-actions">
          <Tooltip title={copied ? 'Copied!' : copyFailed ? 'Copy failed' : 'Copy'}>
            <Button
              type="text"
              size="small"
              icon={copied ? <CheckOutlined /> : <CopyOutlined />}
              onClick={handleCopy}
            />
          </Tooltip>
          {onRegenerate && (
            <Tooltip title="Regenerate">
              <Button type="text" size="small" icon={<ReloadOutlined />} onClick={onRegenerate} />
            </Tooltip>
          )}
        </div>
      </div>
    </div>
  );
};

export default MessageBubble;
