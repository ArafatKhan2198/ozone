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
import { Drawer, List, Typography } from 'antd';
import type { DashboardMeta } from '@/v2/types/dashboards.types';

type Props = { open: boolean; onClose: () => void; meta: DashboardMeta | null };

const NotesDrawer: React.FC<Props> = ({ open, onClose, meta }) => {
  if (!meta) return null;
  return (
    <Drawer title="Dashboard notes" visible={open} onClose={onClose} width={480}>
      {meta.request && (
        <Typography.Paragraph>
          <Typography.Text strong>Request: </Typography.Text>
          {meta.request}
        </Typography.Paragraph>
      )}
      <List
        header="Notes"
        dataSource={meta.notes}
        renderItem={(n) => <List.Item>{`[${n.kind}] ${n.text}`}</List.Item>}
      />
      <List
        header="Validator problems"
        dataSource={meta.problems}
        renderItem={(p) => <List.Item>{`${p.panel || '—'}: ${p.message} (${p.rule})`}</List.Item>}
      />
      {meta.tokens && (
        <Typography.Paragraph>
          Tokens: analyst {meta.tokens.analyst}, designer {meta.tokens.designer}
          {meta.seconds !== undefined && ` · ${meta.seconds}s`}
        </Typography.Paragraph>
      )}
    </Drawer>
  );
};

export default NotesDrawer;