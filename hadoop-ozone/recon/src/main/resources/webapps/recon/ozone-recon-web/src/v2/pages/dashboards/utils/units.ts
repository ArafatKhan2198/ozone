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

import filesize from 'filesize';

export function formatValue(unit: string | undefined, value: unknown): string {
  if (value === null || value === undefined) {
    return '–';
  }
  const n = typeof value === 'number' ? value : parseFloat(String(value));
  if (Number.isNaN(n)) {
    return '–';
  }

  switch (unit) {
    case 'ops':
      return `${formatShort(n)} ops/s`;
    case 'Bps':
      return `${formatBytes(n)}/s`;
    case 'bytes':
      return formatBytes(n);
    case 'ns':
      return formatDuration(n, 'ns');
    case 'us':
      return formatDuration(n, 'us');
    case 'ms':
      return formatDuration(n, 'ms');
    case 's':
      return formatDuration(n, 's');
    case 'percent':
      return `${trimDecimals(n)}%`;
    case 'percentunit':
      return `${trimDecimals(n * 100)}%`;
    case 'dateTimeAsIso':
      return new Date(n * 1000).toISOString();
    case 'short':
    default:
      return formatShort(n);
  }
}

/** Up to 2 decimals with trailing zeros removed. */
export function trimDecimals(n: number): string {
  const s = n.toFixed(2);
  if (!s.includes('.')) return s;
  return s.replace(/\.?0+$/, '') || '0';
}

function formatBytes(n: number): string {
  const abs = Math.abs(n);
  if (abs < 1024) {
    return `${trimDecimals(n)} B`;
  }
  return String(filesize(n, { bits: false, base: 2 }));
}

function formatShort(n: number): string {
  const abs = Math.abs(n);
  if (abs >= 1e9) return `${trimDecimals(n / 1e9)}B`;
  if (abs >= 1e6) return `${trimDecimals(n / 1e6)}M`;
  if (abs >= 1e3) return `${trimDecimals(n / 1e3)}K`;
  if (abs >= 10) return trimDecimals(n);
  return trimDecimals(n);
}

type TimeInputUnit = 'ns' | 'us' | 'ms' | 's';

const TO_NANOS: Record<TimeInputUnit, number> = { ns: 1, us: 1e3, ms: 1e6, s: 1e9 };

const TIME_UNIT_SYMBOL: Record<TimeInputUnit, string> = {
  ns: 'ns',
  us: 'µs',
  ms: 'ms',
  s: 's',
};

const NANOS_TO_DISPLAY: { unit: TimeInputUnit; factor: number }[] = [
  { unit: 's', factor: 1e9 },
  { unit: 'ms', factor: 1e6 },
  { unit: 'us', factor: 1e3 },
  { unit: 'ns', factor: 1 },
];

export function formatDuration(value: number, inputUnit: TimeInputUnit): string {
  if (value === 0) {
    return `0 ${TIME_UNIT_SYMBOL[inputUnit]}`;
  }
  const ns = value * TO_NANOS[inputUnit];
  const absNs = Math.abs(ns);
  for (const { unit, factor } of NANOS_TO_DISPLAY) {
    if (absNs >= factor || factor === 1) {
      return `${trimDecimals(ns / factor)} ${TIME_UNIT_SYMBOL[unit]}`;
    }
  }
  return `0 ns`;
}