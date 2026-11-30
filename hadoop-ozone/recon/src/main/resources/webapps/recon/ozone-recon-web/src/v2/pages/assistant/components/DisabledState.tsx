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
import { ExclamationCircleOutlined } from '@ant-design/icons';

interface DisabledStateProps {
  reason: 'disabled' | 'not-configured';
}

const MESSAGES = {
  disabled: {
    title: 'Recon AI is Disabled',
    subTitle: 'The chatbot feature is currently disabled in the server configuration. '
      + 'Please contact your administrator to enable it.'
  },
  'not-configured': {
    title: 'Recon AI is Not Configured',
    subTitle: 'The chatbot feature is enabled, but no LLM client is available. '
      + 'Please check your API keys and provider configuration.'
  }
};

const DisabledState: React.FC<DisabledStateProps> = ({ reason }) => {
  const { title, subTitle } = MESSAGES[reason];
  return (
    <div className="disabled-state-container">
      <div className="disabled-card">
        <div className="disabled-icon"><ExclamationCircleOutlined /></div>
        <h2 className="disabled-title">{title}</h2>
        <p className="disabled-subtitle">{subTitle}</p>
      </div>
    </div>
  );
};

export default DisabledState;
