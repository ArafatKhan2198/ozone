/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to You under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import { describe, expect, it } from 'vitest';
import type { Panel } from '@/v2/types/dashboards.types';
import {
  barOption,
  gaugeColorStops,
  legendName,
  timeseriesOption,
} from '@/v2/pages/dashboards/components/chartOptions';
import type { PromMatrix, PromVector } from '@/v2/pages/dashboards/utils/queryClient';

const matrix = (instances: string[]): PromMatrix => ({
  status: 'success',
  data: {
    resultType: 'matrix',
    result: instances.map((instance, i) => ({
      metric: { instance },
      values: [
        [1, String(i + 1)],
        [2, String(i + 2)],
      ],
    })),
  },
});

const vector = (pairs: [string, number][]): PromVector => ({
  status: 'success',
  data: {
    resultType: 'vector',
    result: pairs.map(([instance, v]) => ({ metric: { instance }, value: [1, String(v)] })),
  },
});

const panel = (extra: Partial<Panel>): Panel =>
  ({ id: 'p1', type: 'timeseries', title: 't', width: 12, height: 8, ...extra }) as Panel;

describe('timeseriesOption', () => {
  it('draws every query, each with its own legend template', () => {
    const p = panel({
      queries: [{ expr: 'a', legend: 'short-circuit {{instance}}' }, { expr: 'b', legend: 'grpc {{instance}}' }],
    });
    const { option, seriesMeta } = timeseriesOption(p, [matrix(['dn1']), matrix(['dn1', 'dn2'])], false);
    const names = (option.series as { name: string }[]).map((s) => s.name);
    expect(names).toEqual(['short-circuit dn1', 'grpc dn1', 'grpc dn2']);
    expect(seriesMeta.map((m) => m.labels.instance)).toEqual(['dn1', 'dn1', 'dn2']);
  });

  it('caps the number of drawn series and reports the total', () => {
    const many = matrix(Array.from({ length: 60 }, (_, i) => `dn${i}`));
    const { option, capped } = timeseriesOption(panel({ queries: [{ expr: 'a' }] }), [many], false);
    expect((option.series as unknown[]).length).toBe(50);
    expect(capped).toBe(60);
  });
});

describe('legendName', () => {
  it('never shows raw JSON when there is no template', () => {
    expect(legendName(undefined, { instance: 'dn1', job: 'ozone' })).toBe('instance=dn1, job=ozone');
    expect(legendName(undefined, { __name__: 'up' })).toBe('up');
  });
});

describe('gaugeColorStops', () => {
  it('converts thresholds to fractions of the range, at-or-above semantics', () => {
    const p = panel({
      type: 'gauge',
      thresholds: [
        { value: 90, color: 'red' },
        { value: 50, color: 'yellow' },
      ],
    });
    const stops = gaugeColorStops(p, 0, 100);
    expect(stops.map((s) => s[0])).toEqual([0.5, 0.9, 1]);
    expect(stops[1][1]).toBe('#fadb14');
    expect(stops[2][1]).toBe('#f5222d');
  });

  it('has no neutral band when the first threshold is at the minimum', () => {
    const stops = gaugeColorStops(panel({ thresholds: [{ value: 0, color: 'green' }] }), 0, 1);
    expect(stops).toEqual([[1, '#52c41a']]);
  });
});

describe('barOption', () => {
  it('sorts largest first and keeps it on top for horizontal bars', () => {
    const v = vector([['a', 1], ['b', 3], ['c', 2]]);
    const vertical = barOption(panel({ type: 'bar' }), [v], false);
    expect((vertical.xAxis as { data: string[] }).data).toEqual(['instance=b', 'instance=c', 'instance=a']);
    const horizontal = barOption(panel({ type: 'bar', horizontal: true }), [v], false);
    expect((horizontal.yAxis as { data: string[] }).data).toEqual(['instance=a', 'instance=c', 'instance=b']);
  });
});
