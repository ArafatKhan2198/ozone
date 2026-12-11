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
import { Alert, Card, Dropdown, Empty, Menu, Modal, Skeleton, Spin, Table, Tag, Typography } from 'antd';
import type { Panel } from '@/v2/types/dashboards.types';
import { useDashboard } from '@/v2/pages/dashboards/dashboardContext';
import { panelQueries } from '@/v2/pages/dashboards/utils/definition';
import { makeSubstituteContext, variablesInExpr } from '@/v2/pages/dashboards/utils/promql';
import {
  queryInstant,
  queryRange,
  type PromMatrix,
  type PromVector,
  type QueryError,
} from '@/v2/pages/dashboards/utils/queryClient';
import EChart from '@/v2/components/eChart/eChart';
import {
  barOption,
  gaugeOption,
  heatmapOption,
  legendName,
  timeseriesOption,
  type SeriesMeta,
} from '@/v2/pages/dashboards/components/chartOptions';
import { formatValue } from '@/v2/pages/dashboards/utils/units';
import { THRESHOLD_COLORS, LIMITS, ECHARTS_THEME } from '@/v2/constants/dashboards.constants';
import TablePanel from '@/v2/pages/dashboards/components/tablePanel';
import StatPanel from '@/v2/pages/dashboards/components/statPanel';

type Props = {
  panel: Panel;
  titleSuffix?: string;
  variableOverrides?: Record<string, string[]>;
  visible: boolean;
};

const PanelFrame: React.FC<Props> = ({ panel, titleSuffix, variableOverrides, visible }) => {
  const { state, dispatch } = useDashboard();
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [stale, setStale] = useState(false);
  const [matrices, setMatrices] = useState<PromMatrix[]>([]);
  const [vectors, setVectors] = useState<PromVector[]>([]);
  const matrix = matrices[0] ?? null;
  const vector = vectors[0] ?? null;
  const [seriesMeta, setSeriesMeta] = useState<SeriesMeta>([]);
  const [capped, setCapped] = useState(0);
  const [firstDraw, setFirstDraw] = useState(true);
  const [viewDataOpen, setViewDataOpen] = useState(false);
  const abortRef = useRef<AbortController | null>(null);

  const applyClickFilter = (val: string) => {
    if (!panel.onClick) return;
    const variable = panel.onClick.setVariable;
    // a second filter must still restore the selection from before the first one
    const prev =
      state.clickFilter?.variable === variable ? state.clickFilter.previous : state.variables[variable] ?? [];
    dispatch({
      type: 'SET_CLICK_FILTER',
      filter: { variable: panel.onClick.setVariable, value: val, previous: prev },
    });
    dispatch({ type: 'SET_VARIABLE', name: panel.onClick.setVariable, values: [val] });
  };

  const variables = useMemo(() => {
    const merged = { ...state.variables, ...variableOverrides };
    if (state.clickFilter) {
      merged[state.clickFilter.variable] = [state.clickFilter.value];
    }
    return merged;
  }, [state.variables, state.clickFilter, variableOverrides]);

  const depsKey = useMemo(() => {
    const q = panelQueries(panel).map((x) => x.expr).join('|');
    const used = new Set<string>();
    panelQueries(panel).forEach((pq) => variablesInExpr(pq.expr).forEach((v) => used.add(v)));
    const varPart = [...used].map((n) => `${n}:${(variables[n] ?? []).join(',')}`).join(';');
    return `${q}|${varPart}|${state.time.from}|${state.tick}`;
  }, [panel, variables, state.time, state.tick]);

  useEffect(() => {
    if (!visible || panel.type === 'text') {
      return undefined;
    }
    abortRef.current?.abort();
    const ac = new AbortController();
    abortRef.current = ac;
    const hadData = matrices.length > 0 || vectors.length > 0;
    if (hadData) setRefreshing(true);
    else setLoading(true);
    setError(null);

    const ctx = makeSubstituteContext(state.time, variables);
    const run = async () => {
      try {
        const queries = panelQueries(panel);
        if (panel.type === 'timeseries') {
          setMatrices(await Promise.all(queries.map((q) => queryRange(q.expr, ctx, state.time, ac.signal))));
        } else if (panel.type === 'heatmap' || panel.type === 'stat') {
          setMatrices([await queryRange(queries[0].expr, ctx, state.time, ac.signal)]);
        } else if (panel.type === 'gauge') {
          setVectors([await queryInstant(queries[0].expr, ctx, state.time, ac.signal)]);
        } else {
          // bar and table: one instant query per entry
          setVectors(await Promise.all(queries.map((q) => queryInstant(q.expr, ctx, state.time, ac.signal))));
        }
        setStale(false);
      } catch (e) {
        if ((e as Error).name === 'CanceledError' || ac.signal.aborted) return;
        const msg = (e as QueryError).message || 'Query failed';
        if (hadData) {
          setStale(true);
        } else {
          setError(msg);
        }
      } finally {
        setLoading(false);
        setRefreshing(false);
      }
    };
    run();
    return () => ac.abort();
  }, [visible, depsKey, panel.id, panel.type]);

  const title = `${panel.title}${titleSuffix ? ` · ${titleSuffix}` : ''}`;
  const heightPx = (panel.height ?? 8) * 30;

  const chartBuilt = useMemo(() => {
    if (!visible) return null;
    if (panel.type === 'timeseries' && matrices.length) {
      return timeseriesOption(panel, matrices, firstDraw);
    }
    return null;
  }, [panel, matrices, visible, firstDraw]);

  useEffect(() => {
    if (chartBuilt) {
      setSeriesMeta(chartBuilt.seriesMeta);
      setCapped(chartBuilt.capped);
    }
  }, [chartBuilt]);

  const chartOption = useMemo(() => {
    if (chartBuilt) return chartBuilt.option;
    if (!visible) return null;
    if (panel.type === 'gauge' && vector) return gaugeOption(panel, vector, firstDraw);
    if (panel.type === 'bar' && vectors.length) return barOption(panel, vectors, firstDraw);
    if (panel.type === 'heatmap' && matrix) return heatmapOption(panel, matrix, firstDraw);
    return null;
  }, [chartBuilt, panel, vector, vectors, matrix, visible, firstDraw]);

  useEffect(() => {
    if (chartOption) setFirstDraw(false);
  }, [chartOption]);

  const onChartClick = (params: { seriesIndex?: number }) => {
    if (!panel.onClick || params.seriesIndex === undefined) return;
    const meta = seriesMeta[params.seriesIndex];
    if (!meta) return;
    const val = meta.labels[panel.onClick.fromLabel];
    if (!val) return;
    applyClickFilter(val);
  };

  const filterLabelValues = useMemo(() => {
    if (!panel.onClick) return [];
    const key = panel.onClick.fromLabel;
    const vals = new Set<string>();
    seriesMeta.forEach((m) => {
      if (m.labels[key]) vals.add(m.labels[key]);
    });
    if (!vals.size) {
      matrices.forEach((m) =>
        m.data?.result?.forEach((r) => {
          if (r.metric[key]) vals.add(r.metric[key]);
        }),
      );
      vectors.forEach((v) =>
        v.data?.result?.forEach((r) => {
          if (r.metric[key]) vals.add(r.metric[key]);
        }),
      );
    }
    return [...vals].sort();
  }, [panel.onClick, seriesMeta, matrices, vectors]);

  const viewDataRows = useMemo(() => {
    if (panel.type === 'text' || panel.type === 'table') return [];
    const unit = panel.unit;
    const rangeSeries = matrices.flatMap((m, queryIndex) =>
      (m.data?.result ?? []).map((s) => ({ s, queryIndex })),
    );
    if (rangeSeries.length && (panel.type === 'timeseries' || panel.type === 'heatmap')) {
      const capped = rangeSeries.slice(0, LIMITS.MAX_SERIES);
      return capped.map(({ s, queryIndex }, i) => {
        const vals = s.values ?? [];
        const last = vals.length ? parseFloat(vals[vals.length - 1][1]) : NaN;
        const name = legendName(panel.queries?.[queryIndex]?.legend, s.metric);
        return { key: String(i), series: name, value: formatValue(unit, last) };
      });
    }
    if (panel.type === 'stat' && matrix) {
      return (matrix.data?.result ?? []).map((s, i) => {
        const vals = s.values ?? [];
        const last = vals.length ? parseFloat(vals[vals.length - 1][1]) : NaN;
        return {
          key: String(i),
          series: legendName(panel.query?.legend, s.metric),
          value: formatValue(unit, last),
        };
      });
    }
    if (vectors.length) {
      const rows: { key: string; series: string; value: string }[] = [];
      vectors.forEach((v, qi) => {
        const leg = panel.queries?.[qi]?.legend;
        (v.data?.result ?? []).forEach((s, si) => {
          const last = parseFloat(s.value[1]);
          rows.push({
            key: `${qi}-${si}`,
            series: legendName(leg, s.metric),
            value: formatValue(unit, last),
          });
        });
      });
      return rows;
    }
    return [];
  }, [panel, matrices, vectors, matrix]);

  const menu = (
    <Menu>
      <Menu.Item key="copy" onClick={() => navigator.clipboard?.writeText(panelQueries(panel)[0]?.expr || '')}>
        Copy query
      </Menu.Item>
      {viewDataRows.length > 0 && (
        <Menu.Item key="view" onClick={() => setViewDataOpen(true)}>
          View data
        </Menu.Item>
      )}
      {panel.onClick && filterLabelValues.length > 0 && (
        <Menu.SubMenu key="filter" title="Filter by…">
          {filterLabelValues.map((val) => (
            <Menu.Item key={val} onClick={() => applyClickFilter(val)}>
              {val}
            </Menu.Item>
          ))}
        </Menu.SubMenu>
      )}
    </Menu>
  );

  let body: React.ReactNode;
  if (panel.type === 'text') {
    body = <Typography.Paragraph>{panel.text}</Typography.Paragraph>;
  } else if (loading) {
    body = (
      <div style={{ minHeight: heightPx }}>
        <Skeleton active paragraph={{ rows: 4 }} />
      </div>
    );
  } else if (error) {
    body = (
      <Alert
        type="error"
        message={error}
        action={<a onClick={() => dispatch({ type: 'TICK' })}>Retry</a>}
      />
    );
  } else if (panel.type === 'table') {
    body = vectors.length ? <TablePanel panel={panel} columnsData={vectors} /> : <Empty description="No data in this time range" />;
  } else if (panel.type === 'stat' && matrix) {
    body = <StatPanel panel={panel} matrix={matrix} />;
  } else if (chartOption) {
    const empty = panel.type === 'timeseries' && !matrices.some((m) => m.data?.result?.length);
    body = empty ? (
      <Empty description="No data in this time range" image={Empty.PRESENTED_IMAGE_SIMPLE} />
    ) : (
      <EChart
        option={chartOption}
        style={{ width: '100%', height: heightPx }}
        settings={{ notMerge: true }}
        theme={ECHARTS_THEME as 'light'}
        eventHandler={{ name: 'click', handler: onChartClick }}
      />
    );
  } else {
    body = <Empty description="No data" image={Empty.PRESENTED_IMAGE_SIMPLE} />;
  }

  return (
    <Card
      size="small"
      role="figure"
      aria-label={title}
      title={
        <span>
          {title}
          {refreshing && <Spin size="small" style={{ marginLeft: 8 }} />}
          {stale && <Tag color="warning">Refresh failed</Tag>}
          {capped > LIMITS.MAX_SERIES && (
            <Tag>{`${LIMITS.MAX_SERIES} of ${capped} series. Narrow the filter.`}</Tag>
          )}
        </span>
      }
      extra={
        <Dropdown overlay={menu} trigger={['click']}>
          <button type="button" aria-label={`Panel menu: ${title}`}>
            ⋮
          </button>
        </Dropdown>
      }
    >
      {panel.description && <Typography.Text type="secondary">{panel.description}</Typography.Text>}
      {body}
      <Modal
        title={title}
        visible={viewDataOpen}
        onCancel={() => setViewDataOpen(false)}
        footer={null}
        width={560}
      >
        <Table
          size="small"
          pagination={false}
          dataSource={viewDataRows}
          columns={[
            { title: 'Series', dataIndex: 'series', key: 'series' },
            { title: 'Last value', dataIndex: 'value', key: 'value' },
          ]}
        />
      </Modal>
    </Card>
  );
};

export default React.memo(PanelFrame);