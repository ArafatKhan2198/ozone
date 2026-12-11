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
import { Button, Steps, Typography } from 'antd';

type Props = {
  request: string;
  step: string;
  elapsed: number;
  onCancel: () => void;
};

const GenerateProgress: React.FC<Props> = ({ request, step, elapsed, onCancel }) => {
  const items = ['Analyst', 'Designer', 'Validate', 'Repair', 'Done'];
  const current = Math.min(items.findIndex((s) => step.toLowerCase().includes(s.toLowerCase())), items.length - 1);
  const mm = Math.floor(elapsed / 60);
  const ss = elapsed % 60;
  return (
    <div aria-live="polite">
      <Typography.Paragraph>{request}</Typography.Paragraph>
      <Steps current={current >= 0 ? current : 0}>
        {items.map((t) => (
          <Steps.Step key={t} title={t} />
        ))}
      </Steps>
      <Typography.Text>{`elapsed ${mm}:${ss.toString().padStart(2, '0')}`}</Typography.Text>
      <Button style={{ marginLeft: 16 }} onClick={onCancel}>
        Cancel
      </Button>
      <Typography.Paragraph type="secondary">
        Cancel stops the browser request only; the agent may keep running for up to 5 minutes.
      </Typography.Paragraph>
    </div>
  );
};

export default GenerateProgress;