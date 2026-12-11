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

import React, { useCallback, useEffect, useReducer, useRef, useState } from 'react';
import { Badge, Button, Space, Typography, message } from 'antd';
import { registerTheme } from 'echarts';
import { useHistory, useLocation } from 'react-router-dom';
import {
  DashboardContext,
  dashboardReducer,
  initialDashboardState,
} from '@/v2/pages/dashboards/dashboardContext';
import { PALETTE, ECHARTS_THEME, LIMITS } from '@/v2/constants/dashboards.constants';
import { useAutoReload } from '@/v2/hooks/useAutoReload.hook';
import RequestBox from '@/v2/pages/dashboards/components/requestBox';
import GenerateProgress from '@/v2/pages/dashboards/components/generateProgress';
import DashboardLibrary from '@/v2/pages/dashboards/components/dashboardLibrary';
import DashboardToolbar from '@/v2/pages/dashboards/components/dashboardToolbar';
import DashboardView from '@/v2/pages/dashboards/components/dashboardView';
import NotesDrawer from '@/v2/pages/dashboards/components/notesDrawer';
import { agentHealth, generate } from '@/v2/pages/dashboards/utils/agent';
import { exportFile, getSaved, saveDashboard } from '@/v2/pages/dashboards/utils/storage';
import type { DashboardMeta, SavedDashboard } from '@/v2/types/dashboards.types';
import './dashboards.less';

registerTheme(ECHARTS_THEME, { color: [...PALETTE] });

const Dashboards: React.FC = () => {
  const [state, dispatch] = useReducer(dashboardReducer, initialDashboardState);
  const [agentUp, setAgentUp] = useState(false);
  const [notesOpen, setNotesOpen] = useState(false);
  const [lastUpdated, setLastUpdated] = useState<string>();
  const abortRef = useRef<AbortController | null>(null);
  const timerRef = useRef<number>();
  const titleRef = useRef<HTMLDivElement>(null);
  const history = useHistory();
  const location = useLocation();

  useEffect(() => {
    agentHealth().then(setAgentUp);
    const params = new URLSearchParams(location.search.replace(/^\?/, ''));
    const id = params.get('id');
    if (id) {
      const s = getSaved(id);
      if (s) dispatch({ type: 'OPEN_DEFINITION', definition: s.definition, meta: s.meta });
    }
  }, [location.search]);

  const onTick = useCallback(() => {
    if (state.view !== 'dashboard') return;
    dispatch({ type: 'TICK' });
    setLastUpdated(new Date().toLocaleTimeString());
  }, [state.view]);

  useEffect(() => {
    if (state.view === 'dashboard') titleRef.current?.focus();
  }, [state.view]);

  const { startPolling, stopPolling } = useAutoReload(onTick, state.refreshMs || 30000);

  useEffect(() => {
    if (state.view === 'dashboard' && state.refreshMs > 0) {
      startPolling(state.refreshMs);
    } else {
      stopPolling();
    }
  }, [state.view, state.refreshMs, startPolling, stopPolling]);

  useEffect(() => {
    const onVis = () => {
      if (document.hidden) stopPolling();
      else if (state.view === 'dashboard' && state.refreshMs > 0) {
        startPolling(state.refreshMs);
        onTick();
      }
    };
    document.addEventListener('visibilitychange', onVis);
    return () => document.removeEventListener('visibilitychange', onVis);
  }, [state.view, state.refreshMs, stopPolling, startPolling, onTick]);

  const runGenerate = async (request: string) => {
    dispatch({ type: 'START_GENERATE', request });
    abortRef.current?.abort();
    const ac = new AbortController();
    abortRef.current = ac;
    const start = Date.now();
    let gotResult = false;
    let timedOut = false;
    const timeout = window.setTimeout(() => {
      timedOut = true;
      ac.abort();
    }, LIMITS.GENERATE_TIMEOUT_MS);
    timerRef.current = window.setInterval(() => {
      dispatch({ type: 'GENERATE_ELAPSED', sec: Math.floor((Date.now() - start) / 1000) });
    }, 1000);
    try {
      await generate(
        request,
        (ev) => {
          if (ev.event === 'step') {
            dispatch({ type: 'GENERATE_STEP', text: ev.text });
          } else if (ev.event === 'error') {
            gotResult = true;
            message.error(ev.error || 'Generation failed');
            dispatch({ type: 'SET_VIEW', view: 'library' });
          } else if (ev.definition) {
            gotResult = true;
            const meta: DashboardMeta = {
              request,
              notes: ev.notes ?? [],
              problems: ev.problems ?? [],
              accepted: !!ev.accepted,
              tokens: ev.tokens,
              seconds: ev.seconds,
            };
            dispatch({ type: 'OPEN_DEFINITION', definition: ev.definition, meta });
          } else {
            gotResult = true;
            message.error(ev.error || 'The agent returned no dashboard');
            dispatch({ type: 'SET_VIEW', view: 'library' });
          }
        },
        ac.signal,
      );
      if (!gotResult) {
        message.error('The agent stopped answering before it finished. Try again.');
        dispatch({ type: 'SET_VIEW', view: 'library' });
      }
    } catch (e) {
      if (timedOut) {
        message.error('The agent did not answer in 6 minutes.');
        dispatch({ type: 'SET_VIEW', view: 'library' });
      } else if ((e as Error).name !== 'AbortError') {
        message.error((e as Error).message);
        dispatch({ type: 'SET_VIEW', view: 'library' });
      }
    } finally {
      window.clearTimeout(timeout);
      if (timerRef.current) clearInterval(timerRef.current);
    }
  };

  const openSaved = (s: SavedDashboard) => {
    history.push(`/Dashboards?id=${s.id}`);
    dispatch({ type: 'OPEN_DEFINITION', definition: s.definition, meta: s.meta });
  };

  const ctx = { state, dispatch };

  return (
    <DashboardContext.Provider value={ctx}>
      <div className="dashboards-page dashboards-fade-in">
        <Space style={{ width: '100%', justifyContent: 'space-between', marginBottom: 16 }}>
          <Typography.Title level={2} style={{ margin: 0 }}>
            Dashboards
          </Typography.Title>
          {state.view === 'dashboard' && state.meta && (
            <Space>
              <Button onClick={() => dispatch({ type: 'RESET_LIBRARY' })}>← Library</Button>
              <Badge status={state.meta.accepted ? 'success' : 'error'} text={state.meta.accepted ? 'Accepted' : 'Not accepted'} />
              <Button
                onClick={() => {
                  if (state.definition && state.meta) {
                    const err = saveDashboard(state.definition, state.meta);
                    if (err) message.error(err);
                    else message.success('Saved');
                  }
                }}
              >
                Save
              </Button>
              <Button onClick={() => state.definition && exportFile(state.definition)}>Export</Button>
              <Button onClick={() => setNotesOpen(true)}>{`Notes ${(state.meta.notes?.length ?? 0) + (state.meta.problems?.length ?? 0)}`}</Button>
            </Space>
          )}
        </Space>

        {state.view === 'library' && (
          <>
            <RequestBox
              disabled={!agentUp}
              disabledReason="Agent is not reachable"
              onGenerate={runGenerate}
            />
            <div style={{ marginTop: 24 }}>
              <DashboardLibrary onOpen={openSaved} onImport={(s) => dispatch({ type: 'OPEN_DEFINITION', definition: s.definition, meta: s.meta })} />
            </div>
          </>
        )}

        {state.view === 'generating' && (
          <GenerateProgress
            request={state.generateRequest}
            step={state.generateStep}
            elapsed={state.generateElapsed}
            onCancel={() => {
              abortRef.current?.abort();
              dispatch({ type: 'SET_VIEW', view: 'library' });
            }}
          />
        )}

        {state.view === 'dashboard' && state.definition && (
          <>
            <div ref={titleRef} tabIndex={-1} style={{ outline: 'none' }}>
              <Typography.Title level={3}>{state.definition.title}</Typography.Title>
            </div>
            {state.definition.description && <Typography.Paragraph>{state.definition.description}</Typography.Paragraph>}
            <DashboardToolbar onRefresh={onTick} lastUpdated={lastUpdated} />
            <DashboardView />
          </>
        )}

        <NotesDrawer open={notesOpen} onClose={() => setNotesOpen(false)} meta={state.meta} />
      </div>
    </DashboardContext.Provider>
  );
};

export default Dashboards;