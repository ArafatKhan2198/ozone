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
import ReactMarkdown, { Components } from 'react-markdown';
import remarkGfm from 'remark-gfm';
import CodeBlock from './CodeBlock';

const components: Components = {
  table: ({ node: _node, ...props }) => (
    <div className="md-table-scroll">
      <table {...props} />
    </div>
  ),
  a: ({ node: _node, children, ...props }) => (
    <a {...props} target="_blank" rel="noopener noreferrer">{children}</a>
  ),
  pre: ({ children }) => <>{children}</>,
  code: ({ node: _node, inline, className, children, ...props }) => {
    if (inline) {
      return <code className="md-inline-code" {...props}>{children}</code>;
    }
    const language = /language-([\w-]+)/.exec(className ?? '')?.[1];
    return <CodeBlock code={String(children)} language={language} />;
  }
};

/** Renders an assistant answer. Raw HTML is not rendered and images are dropped. */
const MarkdownContent: React.FC<{ children: string }> = ({ children }) => (
  <div className="markdown-content">
    <ReactMarkdown remarkPlugins={[remarkGfm]} disallowedElements={['img']} components={components}>
      {children}
    </ReactMarkdown>
  </div>
);

export default MarkdownContent;
