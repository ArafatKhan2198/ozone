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

import React, { useRef, useState } from 'react';
import { Button, Card, Col, Input, Modal, Row, Space, Typography, message } from 'antd';
import type { SavedDashboard } from '@/v2/types/dashboards.types';
import { exportFile, importFile, listSaved, removeSaved } from '@/v2/pages/dashboards/utils/storage';
import { setAgentUrl, getAgentUrl } from '@/v2/pages/dashboards/utils/agent';
import { countPanels } from '@/v2/pages/dashboards/utils/definition';

type Props = {
  onOpen: (saved: SavedDashboard) => void;
  onImport: (saved: SavedDashboard) => void;
};

const DashboardLibrary: React.FC<Props> = ({ onOpen, onImport }) => {
  const [saved, setSaved] = useState(listSaved());
  const [settingsOpen, setSettingsOpen] = useState(false);
  const [agentUrl, setUrl] = useState(getAgentUrl());
  const fileRef = useRef<HTMLInputElement>(null);

  const refresh = () => setSaved(listSaved());

  const handleImport = async (file: File) => {
    const result = await importFile(file);
    if ('errors' in result) {
      Modal.error({ title: 'Import failed', content: result.errors.join('\n') });
      return;
    }
    onImport({
      id: 'import',
      savedAt: new Date().toISOString(),
      definition: result.definition,
      meta: {
        request: '',
        notes: result.definition.notes ?? [],
        problems: [],
        accepted: true,
      },
    });
    refresh();
  };

  return (
    <div>
      <Space style={{ marginBottom: 16 }}>
        <Button onClick={() => fileRef.current?.click()}>Import</Button>
        <input
          ref={fileRef}
          type="file"
          accept=".json,application/json"
          hidden
          onChange={(e) => {
            const f = e.target.files?.[0];
            if (f) handleImport(f);
            e.target.value = '';
          }}
        />
        <Button onClick={() => setSettingsOpen(true)}>Settings</Button>
      </Space>
      <Typography.Title level={4}>Saved dashboards</Typography.Title>
      {!saved.length && <Typography.Text>No saved dashboards yet.</Typography.Text>}
      <Row gutter={[16, 16]}>
        {saved.map((s) => (
          <Col key={s.id} xs={24} md={12} lg={8}>
            <Card title={s.definition.title} size="small">
              <Typography.Paragraph ellipsis>{s.definition.description}</Typography.Paragraph>
              <Typography.Text type="secondary">
                {`${countPanels(s.definition)} panels · saved ${new Date(s.savedAt).toLocaleString()}`}
              </Typography.Text>
              <Space style={{ marginTop: 8 }}>
                <Button size="small" onClick={() => onOpen(s)}>
                  Open
                </Button>
                <Button size="small" onClick={() => exportFile(s.definition, s.definition.title)}>
                  Export
                </Button>
                <Button
                  size="small"
                  danger
                  onClick={() => {
                    removeSaved(s.id);
                    refresh();
                  }}
                >
                  Delete
                </Button>
              </Space>
            </Card>
          </Col>
        ))}
      </Row>
      <Modal
        title="Agent settings"
        visible={settingsOpen}
        onOk={() => {
          setAgentUrl(agentUrl);
          setSettingsOpen(false);
          message.success('Agent URL saved');
        }}
        onCancel={() => setSettingsOpen(false)}
      >
        <Input value={agentUrl} onChange={(e) => setUrl(e.target.value)} />
      </Modal>
    </div>
  );
};

export default DashboardLibrary;