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

import React, { useCallback, useEffect, useRef, useState } from 'react';
import MessageBubble from './MessageBubble';
import { ChatMessage, CodeProgressState } from '@/v2/types/chatbot.types';
import LoadingIndicator from './LoadingIndicator';
import { Button } from 'antd';
import { ArrowDownOutlined, ExclamationCircleFilled } from '@ant-design/icons';

// How close to the bottom, in pixels, still counts as "following" the conversation.
const NEAR_BOTTOM_PX = 80;

interface MessageListProps {
  messages: ChatMessage[];
  isInFlight: boolean;
  elapsedSeconds: number;
  codeProgress?: CodeProgressState;
  errorBubble: string | null;
  onRetry: () => void;
  onRegenerate: (index: number) => void;
}

const MessageList: React.FC<MessageListProps> = ({
  messages,
  isInFlight,
  elapsedSeconds,
  codeProgress,
  errorBubble,
  onRetry,
  onRegenerate
}) => {
  const scrollRef = useRef<HTMLDivElement>(null);
  const followRef = useRef(true);
  const [showJump, setShowJump] = useState(false);

  const scrollToBottom = useCallback(() => {
    const el = scrollRef.current;
    if (el) {
      el.scrollTop = el.scrollHeight;
    }
  }, []);

  const handleScroll = () => {
    const el = scrollRef.current;
    if (!el) {
      return;
    }
    const nearBottom = el.scrollHeight - el.scrollTop - el.clientHeight < NEAR_BOTTOM_PX;
    followRef.current = nearBottom;
    setShowJump(!nearBottom);
  };

  // A question the user just sent always scrolls into view; later growth follows only if they are near the bottom.
  const messageCount = useRef(0);
  useEffect(() => {
    const sentQuestion = messages.length > messageCount.current && messages[messages.length - 1]?.role === 'user';
    messageCount.current = messages.length;
    if (sentQuestion || followRef.current) {
      followRef.current = true;
      setShowJump(false);
      scrollToBottom();
    }
  }, [messages, isInFlight, errorBubble, codeProgress, scrollToBottom]);

  const handleJump = () => {
    followRef.current = true;
    setShowJump(false);
    scrollToBottom();
  };

  return (
    <div className="assistant-chat-area">
      <div className="message-scroll" ref={scrollRef} onScroll={handleScroll}>
        <div className="message-list">
          {messages.map((msg, index) => (
            <MessageBubble
              key={msg.id}
              message={msg}
              isLatest={index === messages.length - 1}
              onRegenerate={msg.role === 'assistant' ? () => onRegenerate(index) : undefined}
            />
          ))}

          {isInFlight && (
            <LoadingIndicator elapsedSeconds={elapsedSeconds} codeProgress={codeProgress} />
          )}

          {errorBubble && (
            <div className="message-turn assistant-turn error-bubble" role="alert">
              <div className="error-card">
                <ExclamationCircleFilled className="error-icon" />
                <div className="error-body">
                  <span className="error-text">{errorBubble}</span>
                  <div>
                    <Button size="small" onClick={onRetry} type="primary" ghost>
                      Retry
                    </Button>
                  </div>
                </div>
              </div>
            </div>
          )}
        </div>
      </div>
      {showJump && (
        <Button
          className="jump-to-latest"
          shape="round"
          size="small"
          icon={<ArrowDownOutlined />}
          onClick={handleJump}
        >
          Jump to latest
        </Button>
      )}
    </div>
  );
};

export default MessageList;
