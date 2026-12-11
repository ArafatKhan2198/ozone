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
import {
  makeSubstituteContext,
  rangeSeconds,
  rateInterval,
  stepFor,
  substitute,
  variableRegex,
} from '@/v2/pages/dashboards/utils/promql';
import { formatValue } from '@/v2/pages/dashboards/utils/units';
import { checkDefinition } from '@/v2/pages/dashboards/utils/definition';

describe('promql', () => {
  it('range and step', () => {
    expect(rangeSeconds({ from: 'now-1h', to: 'now' })).toBe(3600);
    expect(stepFor(3600)).toBe(15);
    expect(rateInterval(15)).toBe('60s');
  });

  it('escapes instance for PromQL regex string', () => {
    const v = variableRegex(['ozone-ha-datanode-1:9882']);
    expect(v).toMatch(/ozone\\+-ha\\+-datanode\\+-1/);
    const ctx = makeSubstituteContext({ from: 'now-1h', to: 'now' }, { dn: ['ozone-ha-datanode-1:9882'] });
    const out = substitute('up{instance=~"$dn"}', { ...ctx, variables: { dn: ['ozone-ha-datanode-1:9882'] } });
    expect(out).toMatch(/ozone\\+-ha\\+-datanode\\+-1/);
  });

  it('formats units', () => {
    expect(formatValue('percentunit', 0.5)).toBe('50%');
    expect(formatValue('ops', 1200)).toContain('K');
  });
});

describe('checkDefinition', () => {
  it('rejects bad version', () => {
    expect(checkDefinition({ version: 2, title: 't', variables: [], sections: [] }).length).toBeGreaterThan(0);
  });
});