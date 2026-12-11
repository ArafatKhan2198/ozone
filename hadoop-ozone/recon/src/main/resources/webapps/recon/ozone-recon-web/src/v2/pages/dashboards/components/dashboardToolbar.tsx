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

import React, { useEffect, useState } from 'react';
import { Button, Select, Space, Tag } from 'antd';
import { ReloadOutlined } from '@ant-design/icons';
import { useDashboard } from '@/v2/pages/dashboards/dashboardContext';
import { REFRESH_OPTIONS, TIME_PRESETS } from '@/v2/constants/dashboards.constants';
import { promUp, seriesValues } from '@/v2/pages/dashboards/utils/queryClient';

const DashboardToolbar: React.FC<{ onRefresh: () => void; lastUpdated?: string }> = ({ onRefresh, lastUpdated }) => {
  const { state, dispatch } = useDashboard();
  const def = state.definition;
  const [prom, setProm] = useState({ up: 0, total: 0 });

  useEffect(() => {
    promUp()
      .then((r) => {
        setProm(r);
        dispatch({ type: 'SET_PROMETHEUS_DOWN', down: false });
      })
      .catch(() => dispatch({ type: 'SET_PROMETHEUS_DOWN', down: true }));
  }, [state.tick, dispatch]);

  useEffect(() => {
    if (!def) return;
    const ac = new AbortController();
    def.variables.forEach((v) => {
      if (v.query) {
        seriesValues(v.query.metric, v.query.label, state.time, ac.signal)
          .then((vals) => dispatch({ type: 'SET_OPTIONS', name: v.name, values: vals }))
          .catch(() => undefined);
      } else if (v.values) {
        dispatch({ type: 'SET_OPTIONS', name: v.name, values: v.values });
      }
    });
    return () => ac.abort();
  }, [def, state.time.from, state.time.to]);

  if (!def) return null;

  return (
    <div className="dashboards-toolbar">
      <Space wrap>
        <Select
          value={state.time.from}
          onChange={(from) => dispatch({ type: 'SET_TIME', time: { from, to: 'now' } })}
          options={TIME_PRESETS.map((p) => ({ value: p.from, label: p.label }))}
          style={{ minWidth: 140 }}
        />
        <Select
          value={state.refreshMs}
          onChange={(ms) => dispatch({ type: 'SET_REFRESH', refreshMs: ms })}
          options={REFRESH_OPTIONS.map((r) => ({ value: r.ms, label: r.label }))}
          style={{ width: 90 }}
        />
        <Button icon={<ReloadOutlined />} onClick={onRefresh} />
        {lastUpdated && <span>updated {lastUpdated}</span>}
        {def.variables.map((v) => {
          const displayLabel =
            v.query && v.label === v.query.label
              ? v.name.charAt(0).toUpperCase() + v.name.slice(1)
              : v.label;
          return (
          <Select
            key={v.name}
            mode={v.multi ? 'multiple' : undefined}
            allowClear
            placeholder={displayLabel}
            style={{ minWidth: 160 }}
            value={state.variables[v.name]?.length ? state.variables[v.name] : undefined}
            onChange={(vals) =>
              dispatch({
                type: 'SET_VARIABLE',
                name: v.name,
                values: Array.isArray(vals) ? vals : vals ? [vals] : [],
              })
            }
            options={(state.options[v.name] ?? []).map((o) => ({ value: o, label: o }))}
          />
          );
        })}
        {state.clickFilter && (
          <Tag
            closable
            onClose={() => {
              dispatch({
                type: 'SET_VARIABLE',
                name: state.clickFilter!.variable,
                values: state.clickFilter!.previous,
              });
              dispatch({ type: 'SET_CLICK_FILTER', filter: null });
            }}
          >
            {`filter: ${state.clickFilter.value}`}
          </Tag>
        )}
        <Tag color={prom.total > 0 && prom.up === prom.total ? 'success' : 'warning'}>
          {`Prometheus ${prom.up}/${prom.total} targets up`}
        </Tag>
      </Space>
    </div>
  );
};

export default DashboardToolbar;