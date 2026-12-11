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
import { Typography } from 'antd';
import type { Panel } from '@/v2/types/dashboards.types';
import type { PromMatrix } from '@/v2/pages/dashboards/utils/queryClient';
import { formatValue } from '@/v2/pages/dashboards/utils/units';
import { pickThresholdColor, sparklineOption } from '@/v2/pages/dashboards/components/chartOptions';
import { THRESHOLD_COLORS } from '@/v2/constants/dashboards.constants';
import EChart from '@/v2/components/eChart/eChart';

type Props = { panel: Panel; matrix: PromMatrix };

const StatPanel: React.FC<Props> = ({ panel, matrix }) => {
  const results = matrix.data?.result ?? [];
  const series = results[0];
  const values = series?.values ?? [];
  const last = values.length ? parseFloat(values[values.length - 1][1]) : NaN;
  const th = pickThresholdColor(panel, last);
  const border = th
    ? THRESHOLD_COLORS[(panel.thresholds ?? []).find((t) => t.value === th.rule)?.color ?? 'grey'].fill
    : undefined;
  return (
    <div style={{ borderLeft: border ? `4px solid ${border}` : undefined, paddingLeft: 8 }}>
      <Typography.Title level={2} style={{ margin: 0, color: th?.color }}>
        {formatValue(panel.unit, last)}
        {results.length > 1 && (
          <Typography.Text type="secondary" style={{ fontSize: '0.45em', marginLeft: 8 }}>
            {`+${results.length - 1} more series`}
          </Typography.Text>
        )}
      </Typography.Title>
      <Typography.Text type="secondary" style={{ display: 'block', minHeight: '1.5em' }}>
        {th?.rule !== undefined ? `≥ ${formatValue(panel.unit, th.rule)}` : '\u00a0'}
      </Typography.Text>
      <EChart option={sparklineOption(values, panel.unit)} style={{ width: '100%', height: 48 }} />
    </div>
  );
};

export default StatPanel;