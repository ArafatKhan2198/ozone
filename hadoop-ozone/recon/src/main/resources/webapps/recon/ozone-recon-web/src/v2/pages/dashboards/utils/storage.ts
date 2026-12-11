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

import type { DashboardMeta, Definition, SavedDashboard } from '@/v2/types/dashboards.types';
import { SAVED_KEY } from '@/v2/constants/dashboards.constants';
import { checkDefinition } from '@/v2/pages/dashboards/utils/definition';
import { validateRemote, agentHealth } from '@/v2/pages/dashboards/utils/agent';

function readAll(): SavedDashboard[] {
  try {
    const raw = localStorage.getItem(SAVED_KEY);
    if (!raw) return [];
    return JSON.parse(raw) as SavedDashboard[];
  } catch {
    return [];
  }
}

function writeAll(items: SavedDashboard[]): string | null {
  try {
    localStorage.setItem(SAVED_KEY, JSON.stringify(items));
    return null;
  } catch {
    return 'Could not save: storage quota exceeded or unavailable';
  }
}

export function listSaved(): SavedDashboard[] {
  return readAll().sort((a, b) => b.savedAt.localeCompare(a.savedAt));
}

export function saveDashboard(definition: Definition, meta: DashboardMeta): string | null {
  const items = readAll();
  const id = meta.savedId ?? Date.now().toString(36);
  const entry: SavedDashboard = {
    id,
    savedAt: new Date().toISOString(),
    definition,
    meta: { ...meta, savedId: id },
  };
  const idx = items.findIndex((x) => x.id === id);
  if (idx >= 0) items[idx] = entry;
  else items.push(entry);
  return writeAll(items);
}

export function removeSaved(id: string): void {
  writeAll(readAll().filter((x) => x.id !== id));
}

export function getSaved(id: string): SavedDashboard | undefined {
  return readAll().find((x) => x.id === id);
}

export function exportFile(definition: Definition, title?: string): void {
  const blob = new Blob([JSON.stringify(definition, null, 2)], { type: 'application/json' });
  const a = document.createElement('a');
  a.href = URL.createObjectURL(blob);
  a.download = `${(title || definition.title || 'dashboard').replace(/\s+/g, '-')}.json`;
  a.click();
  URL.revokeObjectURL(a.href);
}

export async function importFile(file: File): Promise<{ definition: Definition } | { errors: string[] }> {
  let parsed: unknown;
  try {
    parsed = JSON.parse(await file.text());
  } catch {
    return { errors: ['Invalid JSON file'] };
  }
  const schemaErrors = checkDefinition(parsed);
  if (schemaErrors.length) {
    return { errors: schemaErrors };
  }
  const definition = parsed as Definition;
  if (await agentHealth()) {
    try {
      const problems = await validateRemote(definition);
      if (problems.length) {
        return { errors: problems.map((p) => `${p.rule}: ${p.message}`) };
      }
    } catch {
      /* agent validate optional */
    }
  }
  return { definition };
}