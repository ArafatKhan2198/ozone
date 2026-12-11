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

import type { Definition, Panel, PanelType } from '@/v2/types/dashboards.types';
import { variablesInExpr } from '@/v2/pages/dashboards/utils/promql';

const PANEL_TYPES: PanelType[] = ['timeseries', 'stat', 'gauge', 'bar', 'table', 'heatmap', 'text'];
const PLAIN_TEXT_RE = /(<|>|javascript:|\[[^\]]+\]\([^)]+\))/;
const KNOWN_UNITS = new Set([
  'ops', 'Bps', 'bytes', 'ns', 'us', 'ms', 's', 'percent', 'percentunit', 'short', 'dateTimeAsIso',
]);

export function checkDefinition(obj: unknown): string[] {
  const problems: string[] = [];
  if (!obj || typeof obj !== 'object') {
    return ['not an object'];
  }
  const d = obj as Definition;
  if (d.version !== 1) {
    problems.push(`unsupported version ${String((obj as Definition).version)}`);
  }
  if (!d.title || typeof d.title !== 'string') {
    problems.push('missing title');
  }
  const varNames = new Set((d.variables ?? []).map((v) => v.name));
  let panelCount = 0;

  const checkPlain = (text: string | undefined, field: string) => {
    if (text && PLAIN_TEXT_RE.test(text)) {
      problems.push(`${field} is not plain text`);
    }
  };

  checkPlain(d.title, 'title');
  checkPlain(d.description, 'description');

  for (const v of d.variables ?? []) {
    if (!v.query && !v.values?.length) {
      problems.push(`variable ${v.name} needs query or values`);
    }
  }

  if ((d.variables ?? []).length > 10) {
    problems.push('too many variables');
  }

  for (const sec of d.sections ?? []) {
    checkPlain(sec.title, 'section title');
    for (const p of sec.panels ?? []) {
      panelCount += 1;
      problems.push(...checkPanel(p, varNames));
    }
  }

  if (panelCount > 30) {
    problems.push('too many panels');
  }

  for (const n of d.notes ?? []) {
    checkPlain(n.text, 'note');
  }

  return problems;
}

function checkPanel(p: Panel, varNames: Set<string>): string[] {
  const problems: string[] = [];
  if (!PANEL_TYPES.includes(p.type)) {
    problems.push(`unknown panel type ${p.type}`);
  }
  const w = p.width ?? 12;
  const h = p.height ?? 8;
  if (w < 1 || w > 12) problems.push(`panel ${p.id} width out of range`);
  if (h < 4 || h > 16) problems.push(`panel ${p.id} height out of range`);
  if (p.unit && !KNOWN_UNITS.has(p.unit)) {
    problems.push(`panel ${p.id} unknown unit`);
  }

  const checkPlain = (text: string | undefined, field: string) => {
    if (text && PLAIN_TEXT_RE.test(text)) {
      problems.push(`panel ${p.id} ${field} is not plain text`);
    }
  };
  checkPlain(p.title, 'title');
  checkPlain(p.description, 'description');
  checkPlain(p.note ?? undefined, 'note');
  checkPlain(p.text, 'text');

  if (p.repeatBy && !varNames.has(p.repeatBy)) {
    problems.push(`panel ${p.id} repeatBy unknown variable`);
  }
  if (p.onClick?.setVariable && !varNames.has(p.onClick.setVariable)) {
    problems.push(`panel ${p.id} onClick unknown variable`);
  }

  const queries = panelQueries(p);
  if (queries.length > 6) {
    problems.push(`panel ${p.id} too many queries`);
  }
  for (const q of queries) {
    for (const v of variablesInExpr(q.expr)) {
      if (!varNames.has(v)) {
        problems.push(`panel ${p.id} uses undeclared $${v}`);
      }
    }
  }
  return problems;
}

export function panelQueries(p: Panel): { expr: string; legend?: string }[] {
  if (p.type === 'table') {
    return (p.columns ?? []).map((c) => c.query).filter(Boolean);
  }
  const qs = [...(p.queries ?? [])];
  if (p.query) qs.push(p.query);
  return qs;
}

export function countPanels(d: Definition): number {
  return d.sections.reduce((n, s) => n + s.panels.length, 0);
}