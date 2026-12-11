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

export type PanelType = 'timeseries' | 'stat' | 'gauge' | 'bar' | 'table' | 'heatmap' | 'text';
export type ThresholdColor = 'green' | 'yellow' | 'orange' | 'red' | 'blue' | 'grey';

export type Query = { expr: string; legend?: string };

export type Panel = {
  id: string;
  type: PanelType;
  title: string;
  description?: string;
  unit?: string;
  width?: number;
  height?: number;
  stack?: boolean;
  horizontal?: boolean;
  min?: number;
  max?: number;
  queries?: Query[];
  query?: Query;
  columns?: { query: Query; label: string; unit?: string }[];
  by?: string;
  text?: string;
  repeatBy?: string | null;
  onClick?: { setVariable: string; fromLabel: string } | null;
  thresholds?: { value: number; color: ThresholdColor }[];
  note?: string | null;
};

export type Variable = {
  name: string;
  label: string;
  multi?: boolean;
  includeAll?: boolean;
  query?: { metric: string; label: string };
  values?: string[];
};

export type Note = {
  kind: 'missing' | 'alternative' | 'limitation' | 'idle';
  text: string;
};

export type Definition = {
  version: 1;
  title: string;
  description?: string;
  time: { from: string; to: string };
  refresh: string;
  variables: Variable[];
  sections: { title: string; panels: Panel[] }[];
  notes?: Note[];
};

export type ValidatorProblem = { rule: string; panel: string; message: string };

export type DashboardMeta = {
  request: string;
  notes: Note[];
  problems: ValidatorProblem[];
  accepted: boolean;
  tokens?: { analyst: number; designer: number };
  seconds?: number;
  savedId?: string;
};

export type SavedDashboard = {
  id: string;
  savedAt: string;
  definition: Definition;
  meta: DashboardMeta;
};