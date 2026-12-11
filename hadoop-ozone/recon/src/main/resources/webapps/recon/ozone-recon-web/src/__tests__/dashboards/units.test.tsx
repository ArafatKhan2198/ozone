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
import { formatValue } from '@/v2/pages/dashboards/utils/units';

const TICKS = [0, 0.2, 0.4, 0.6, 0.8, 1];

describe('formatValue axis ticks', () => {
  it.each(['ops', 'Bps', 'bytes', 'ns', 'us', 'ms', 's', 'percentunit'] as const)(
    'formats distinct labels for fractional ticks (%s)',
    (unit) => {
      const labels = TICKS.map((v) => formatValue(unit, v));
      expect(new Set(labels).size).toBe(TICKS.length);
    },
  );

  it('formats short durations in ms', () => {
    expect(formatValue('ms', 1.5)).toBe('1.5 ms');
    expect(formatValue('ms', 0)).toBe('0 ms');
  });
});