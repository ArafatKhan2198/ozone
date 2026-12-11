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

import type { ThresholdColor } from '@/v2/types/dashboards.types';

export const PALETTE = ['#0072B2', '#D55E00', '#009E73', '#CC79A7', '#000000'] as const;

export const THRESHOLD_COLORS: Record<
  ThresholdColor,
  { fill: string; text: string; icon: string }
> = {
  green: { fill: '#52c41a', text: '#237804', icon: 'CheckCircleOutlined' },
  yellow: { fill: '#fadb14', text: '#876800', icon: 'ExclamationCircleOutlined' },
  orange: { fill: '#fa8c16', text: '#873800', icon: 'WarningOutlined' },
  red: { fill: '#f5222d', text: '#a8071a', icon: 'CloseCircleOutlined' },
  blue: { fill: '#1890ff', text: '#0050b3', icon: 'InfoCircleOutlined' },
  grey: { fill: '#bfbfbf', text: '#595959', icon: 'MinusCircleOutlined' },
};

export const TIME_PRESETS = [
  { label: 'Last 15 minutes', from: 'now-15m', to: 'now' },
  { label: 'Last 1 hour', from: 'now-1h', to: 'now' },
  { label: 'Last 6 hours', from: 'now-6h', to: 'now' },
  { label: 'Last 24 hours', from: 'now-24h', to: 'now' },
  { label: 'Last 7 days', from: 'now-7d', to: 'now' },
] as const;

export const REFRESH_OPTIONS = [
  { label: 'Off', ms: 0 },
  { label: '10s', ms: 10000 },
  { label: '30s', ms: 30000 },
  { label: '1m', ms: 60000 },
  { label: '5m', ms: 300000 },
] as const;

export const LIMITS = {
  MAX_SERIES: 50,
  MAX_REPEAT: 24,
  MAX_CONCURRENT_QUERIES: 4,
  POINTS_TARGET: 300,
  GENERATE_TIMEOUT_MS: 360000,
} as const;

export const AGENT_URL_KEY = 'reconDashboards.agentUrl.v1';
export const SAVED_KEY = 'reconDashboards.saved.v1';

export const EXAMPLE_REQUESTS = [
  'DataNode read path: short-circuit vs gRPC, throughput and latency',
  'S3 Gateway requests',
  'SCM safe mode',
  'DataNode overview',
] as const;

export const ECHARTS_THEME = 'recon-light';