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

import React from 'react';
import { describe, expect, it, vi } from 'vitest';
import { render, screen } from '@testing-library/react';
import type { Panel } from '@/v2/types/dashboards.types';
import type { PromMatrix } from '@/v2/pages/dashboards/utils/queryClient';
import StatPanel from '@/v2/pages/dashboards/components/statPanel';

vi.mock('@/v2/components/eChart/eChart', () => ({
  default: () => <div data-testid="echart-mock" />,
}));

describe('StatPanel', () => {
  it('shows the threshold rule formatted with the panel unit', () => {
    const panel: Panel = {
      id: 'p1',
      type: 'stat',
      title: 'Share',
      unit: 'percentunit',
      query: { expr: 'up' },
      thresholds: [{ value: 0.1, color: 'green' }],
    };
    const matrix: PromMatrix = {
      status: 'success',
      data: {
        resultType: 'matrix',
        result: [{ metric: {}, values: [[1000, '0.402']] }],
      },
    };
    render(<StatPanel panel={panel} matrix={matrix} />);
    expect(screen.getByText('≥ 10%')).toBeInTheDocument();
    expect(screen.getByText('40.2%')).toBeInTheDocument();
  });
});