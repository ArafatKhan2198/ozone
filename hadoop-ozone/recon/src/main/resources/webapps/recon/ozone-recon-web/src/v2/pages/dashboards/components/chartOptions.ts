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

import type { EChartsOption } from 'echarts';
import type { Panel } from '@/v2/types/dashboards.types';
import { LIMITS, PALETTE, THRESHOLD_COLORS } from '@/v2/constants/dashboards.constants';
import { formatValue } from '@/v2/pages/dashboards/utils/units';
import type { PromMatrix, PromVector } from '@/v2/pages/dashboards/utils/queryClient';

export type SeriesMeta = { labels: Record<string, string>; name: string }[];

export function legendName(legend: string | undefined, metric: Record<string, string>): string {
  if (legend) return legend.replace(/\{\{(\w+)\}\}/g, (_, k) => metric[k] ?? '');
  const labels = Object.entries(metric)
    .filter(([k]) => k !== '__name__')
    .map(([k, v]) => `${k}=${v}`)
    .join(', ');
  return labels || metric.__name__ || 'value';
}

function capSeries<T>(items: T[], score: (t: T) => number): { items: T[]; total: number } {
  const total = items.length;
  if (total <= LIMITS.MAX_SERIES) return { items, total };
  const sorted = [...items].sort((a, b) => score(b) - score(a)).slice(0, LIMITS.MAX_SERIES);
  return { items: sorted, total };
}

function reducedMotion(): boolean {
  return typeof window !== 'undefined' && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
}

export function timeseriesOption(
  panel: Panel,
  matrices: PromMatrix[],
  firstDraw: boolean,
): { option: EChartsOption; seriesMeta: SeriesMeta; capped: number } {
  const raw = matrices.flatMap((m, queryIndex) =>
    (m.data?.result ?? []).map((s) => ({ ...s, queryIndex })),
  );
  const { items, total } = capSeries(raw, (s) => {
    const vals = s.values.map((v) => parseFloat(v[1])).filter((v) => !Number.isNaN(v));
    return Math.max(...vals, 0);
  });
  const seriesMeta: SeriesMeta = [];
  const series = items.map((s, i) => {
    const name = legendName(panel.queries?.[s.queryIndex]?.legend, s.metric);
    seriesMeta.push({ labels: s.metric, name });
    return {
      name,
      type: 'line' as const,
      showSymbol: false,
      sampling: 'lttb' as const,
      areaStyle: panel.stack ? {} : undefined,
      stack: panel.stack ? 'total' : undefined,
      lineStyle: i >= PALETTE.length ? { type: 'dashed' as const } : undefined,
      itemStyle: { color: PALETTE[i % PALETTE.length] },
      data: s.values.map((v) => [v[0] * 1000, parseFloat(v[1])]),
    };
  });
  return {
    option: {
      animation: firstDraw && !reducedMotion(),
      animationDurationUpdate: reducedMotion() ? 0 : 300,
      aria: { enabled: true },
      tooltip: {
        trigger: 'axis',
        valueFormatter: (v) => formatValue(panel.unit, v),
      },
      legend: { type: 'scroll', bottom: 0 },
      grid: { left: 48, right: 16, top: 24, bottom: 48 },
      xAxis: { type: 'time' },
      yAxis: {
        type: 'value',
        axisLabel: { formatter: (v: number) => formatValue(panel.unit, v) },
      },
      series,
    },
    seriesMeta,
    capped: total,
  };
}

// ECharts colour stops are [fraction of the range where the band ends, colour]. A threshold applies at or above its value.
export function gaugeColorStops(panel: Panel, min: number, max: number): [number, string][] {
  const ths = [...(panel.thresholds ?? [])].sort((a, b) => a.value - b.value);
  if (!ths.length) return [[1, PALETTE[0]]];
  const span = max - min || 1;
  const frac = (v: number) => Math.min(1, Math.max(0, (v - min) / span));
  const stops: [number, string][] = [];
  if (ths[0].value > min) stops.push([frac(ths[0].value), THRESHOLD_COLORS.grey.fill]);
  ths.forEach((t, i) => {
    stops.push([i + 1 < ths.length ? frac(ths[i + 1].value) : 1, THRESHOLD_COLORS[t.color].fill]);
  });
  return stops;
}

export function gaugeOption(panel: Panel, data: PromVector, firstDraw: boolean): EChartsOption {
  const v = parseFloat(data.data?.result?.[0]?.value?.[1] ?? 'NaN');
  const min = panel.min ?? 0;
  const max = panel.max ?? 1;
  const colorStops = gaugeColorStops(panel, min, max);
  return {
    animation: firstDraw && !reducedMotion(),
    aria: { enabled: true },
    series: [
      {
        type: 'gauge',
        min,
        max,
        axisLine: { lineStyle: { width: 12, color: colorStops } },
        detail: { formatter: () => formatValue(panel.unit, v) },
        data: [{ value: Number.isNaN(v) ? min : v }],
      },
    ],
  };
}

export function barOption(panel: Panel, vectors: PromVector[], firstDraw: boolean): EChartsOption {
  const raw = vectors.flatMap((v, queryIndex) =>
    (v.data?.result ?? []).map((s) => ({
      label: legendName(panel.queries?.[queryIndex]?.legend, s.metric),
      value: parseFloat(s.value[1]),
    })),
  );
  const { items } = capSeries(raw, (r) => r.value);
  items.sort((a, b) => b.value - a.value);
  // a category axis draws the first item at the bottom, so reverse to keep the largest on top
  const shown = panel.horizontal ? [...items].reverse() : items;
  const labels = shown.map((r) => r.label);
  const values = shown.map((r) => r.value);
  return {
    animation: firstDraw && !reducedMotion(),
    aria: { enabled: true },
    tooltip: { valueFormatter: (v) => formatValue(panel.unit, v) },
    grid: { left: 80, right: 16, top: 16, bottom: 32 },
    xAxis: panel.horizontal ? { type: 'value' } : { type: 'category', data: labels },
    yAxis: panel.horizontal ? { type: 'category', data: labels } : { type: 'value' },
    series: [{ type: 'bar', data: values, itemStyle: { color: PALETTE[0] } }],
  };
}

export function heatmapOption(panel: Panel, data: PromMatrix, firstDraw: boolean): EChartsOption {
  const result = data.data?.result ?? [];
  const yLabels = result.map((s, i) => legendName(panel.query?.legend, s.metric) || `s${i}`);
  const points: [number, number, number][] = [];
  result.forEach((s, yi) => {
    s.values.forEach(([t, val]) => {
      points.push([t * 1000, yi, parseFloat(val)]);
    });
  });
  let maxValue = 0;
  points.forEach((pt) => {
    if (Number.isFinite(pt[2]) && pt[2] > maxValue) maxValue = pt[2];
  });
  return {
    animation: firstDraw && !reducedMotion(),
    aria: { enabled: true },
    tooltip: { position: 'top' },
    grid: { left: 80, bottom: 48 },
    xAxis: { type: 'time' },
    yAxis: { type: 'category', data: yLabels },
    visualMap: { min: 0, max: maxValue || 1, calculable: true, orient: 'horizontal', left: 'center', bottom: 0 },
    series: [{ type: 'heatmap', data: points }],
  };
}

export function sparklineOption(values: [number, string][], unit?: string): EChartsOption {
  return {
    animation: false,
    grid: { left: 0, right: 0, top: 4, bottom: 0 },
    xAxis: { type: 'time', show: false },
    yAxis: { type: 'value', show: false },
    series: [
      {
        type: 'line',
        showSymbol: false,
        data: values.map((v) => [v[0] * 1000, parseFloat(v[1])]),
        lineStyle: { color: PALETTE[0], width: 1 },
        areaStyle: { opacity: 0.15 },
      },
    ],
    tooltip: { show: false },
  };
}

export function pickThresholdColor(
  panel: Panel,
  value: number,
): { color: string; rule?: number } | null {
  const th = [...(panel.thresholds ?? [])].sort((a, b) => b.value - a.value);
  for (const t of th) {
    if (value >= t.value) {
      return { color: THRESHOLD_COLORS[t.color].text, rule: t.value };
    }
  }
  return null;
}