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

import React, { useReducer } from 'react';
import { describe, expect, it, vi, beforeEach, afterEach } from 'vitest';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import type { Definition, DashboardMeta } from '@/v2/types/dashboards.types';
import {
  DashboardContext,
  dashboardReducer,
  initialDashboardState,
} from '@/v2/pages/dashboards/dashboardContext';
import DashboardView from '@/v2/pages/dashboards/components/dashboardView';
import DashboardToolbar from '@/v2/pages/dashboards/components/dashboardToolbar';

import { readFileSync, readdirSync } from 'fs';
import { dirname, join } from 'path';
import { fileURLToPath } from 'url';

const EXAMPLES_DIR = join(
  dirname(fileURLToPath(import.meta.url)),
  '../../../../../../../../../recon-dashboards/agent/examples',
);

const matrixTwoSeries = {
  status: 'success',
  data: {
    resultType: 'matrix',
    result: [
      { metric: { instance: 'dn1' }, values: [[1000, '5'], [1060, '6']] },
      { metric: { instance: 'dn2' }, values: [[1000, '3'], [1060, '4']] },
    ],
  },
};

vi.mock('@/v2/pages/dashboards/utils/queryClient', () => ({
  queryRange: vi.fn(() => Promise.resolve(matrixTwoSeries)),
  queryInstant: vi.fn(() =>
    Promise.resolve({
      status: 'success',
      data: { resultType: 'vector', result: [{ metric: { instance: 'dn1' }, value: [1000, '1'] }] },
    }),
  ),
  seriesValues: vi.fn(() => Promise.resolve(['dn1', 'dn2'])),
  promUp: vi.fn(() => Promise.resolve({ up: 2, total: 2 })),
}));

vi.mock('@/v2/components/eChart/eChart', () => ({
  default: () => <div data-testid="echart-mock" />,
}));

function openDefinition(def: Definition) {
  const meta: DashboardMeta = { request: 'test', notes: [], problems: [], accepted: true };
  const base = dashboardReducer(initialDashboardState, { type: 'OPEN_DEFINITION', definition: def, meta });
  return {
    ...base,
    variables: { ...base.variables, datanode: ['dn1', 'dn2'] },
    options: { datanode: ['dn1', 'dn2'] },
  };
}

const DashboardHarness: React.FC<{ definition: Definition }> = ({ definition }) => {
  const [state, dispatch] = useReducer(dashboardReducer, openDefinition(definition));
  return (
    <DashboardContext.Provider value={{ state, dispatch }}>
      <DashboardToolbar onRefresh={() => undefined} />
      <DashboardView />
    </DashboardContext.Provider>
  );
};

beforeEach(() => {
  class MockIntersectionObserver {
    private cb: IntersectionObserverCallback;
    constructor(cb: IntersectionObserverCallback) {
      this.cb = cb;
    }
    observe(el: Element) {
      this.cb([{ isIntersecting: true, target: el } as IntersectionObserverEntry], this as unknown as IntersectionObserver);
    }
    unobserve() {}
    disconnect() {}
  }
  vi.stubGlobal('IntersectionObserver', MockIntersectionObserver);
});

afterEach(() => {
  vi.unstubAllGlobals();
});

describe('dashboard page examples', () => {
  const files = readdirSync(EXAMPLES_DIR).filter((f: string) => f.endsWith('.json'));

  for (const file of files) {
    it(`renders every panel title from ${file} without errors`, async () => {
      const def = JSON.parse(readFileSync(join(EXAMPLES_DIR, file), 'utf8')) as Definition;
    const panels = def.sections.flatMap((s) => s.panels);
    render(
      <DashboardContext.Provider
        value={{
          state: openDefinition(def),
          dispatch: () => undefined,
        }}
      >
        <DashboardView />
      </DashboardContext.Provider>,
    );
    await waitFor(() => {
      panels.forEach((panel) => {
        if (panel.repeatBy) {
          expect(screen.getByRole('figure', { name: `${panel.title} · dn1` })).toBeInTheDocument();
          expect(screen.getByRole('figure', { name: `${panel.title} · dn2` })).toBeInTheDocument();
        } else {
          expect(screen.getByRole('figure', { name: panel.title })).toBeInTheDocument();
        }
      });
    });
    // data has arrived and drawn: no skeleton left and no panel in the error state
    await waitFor(() => expect(document.querySelector('.ant-skeleton')).toBeNull());
    expect(document.querySelector('.ant-alert-error')).toBeNull();
    });
  }
});

describe('dashboard panel filter keyboard path', () => {
  const filterDef: Definition = {
    version: 1,
    title: 'Filter test',
    time: { from: 'now-1h', to: 'now' },
    refresh: '30s',
    variables: [
      {
        name: 'datanode',
        label: 'DataNode',
        multi: true,
        includeAll: true,
        query: { metric: 'up', label: 'instance' },
      },
    ],
    sections: [
      {
        title: 'Main',
        panels: [
          {
            id: 'p1',
            type: 'timeseries',
            title: 'Clickable throughput',
            unit: 'ops',
            queries: [{ expr: 'up', legend: '{{instance}}' }],
            onClick: { setVariable: 'datanode', fromLabel: 'instance' },
          },
        ],
      },
    ],
  };

  it('panel menu Filter by value shows a filter tag and closing restores selection', async () => {
    const user = userEvent.setup();
    render(<DashboardHarness definition={filterDef} />);
    await waitFor(() => expect(screen.getByTestId('echart-mock')).toBeInTheDocument());

    const selectedNodes = () =>
      Array.from(document.querySelectorAll('.ant-select-selection-item'))
        .map((e) => e.textContent)
        .filter((t) => t === 'dn1' || t === 'dn2');
    expect(selectedNodes()).toEqual(['dn1', 'dn2']);

    const menuBtn = screen.getByRole('button', { name: 'Panel menu: Clickable throughput' });
    menuBtn.focus();
    await user.keyboard('{Enter}');
    await user.hover(await screen.findByText('Filter by…'));
    await user.click(await screen.findByRole('menuitem', { name: 'dn2' }));

    expect(await screen.findByText('filter: dn2')).toBeInTheDocument();
    expect(selectedNodes()).toEqual(['dn2']);

    // a second filter must not replace the saved original selection
    menuBtn.focus();
    await user.keyboard('{Enter}');
    const titles = await screen.findAllByText('Filter by…');
    // fireEvent: the first dropdown is still fading out in jsdom and blocks real pointer events
    fireEvent.mouseEnter(titles[titles.length - 1]);
    const items = await screen.findAllByRole('menuitem', { name: 'dn1' });
    fireEvent.click(items[items.length - 1]);
    expect(await screen.findByText('filter: dn1')).toBeInTheDocument();
    expect(selectedNodes()).toEqual(['dn1']);

    const tag = screen.getByText('filter: dn1').closest('.ant-tag');
    const close = tag?.querySelector('.anticon-close');
    expect(close).toBeTruthy();
    await user.click(close!);

    await waitFor(() => {
      expect(screen.queryByText('filter: dn1')).not.toBeInTheDocument();
    });
    expect(selectedNodes()).toEqual(['dn1', 'dn2']);
  });
});