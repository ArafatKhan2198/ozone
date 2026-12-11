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
import type { DashboardMeta, Definition } from '@/v2/types/dashboards.types';

export type DashboardView = 'library' | 'generating' | 'dashboard';

export type DashboardState = {
  view: DashboardView;
  definition: Definition | null;
  meta: DashboardMeta | null;
  time: { from: string; to: string };
  refreshMs: number;
  variables: Record<string, string[]>;
  options: Record<string, string[]>;
  clickFilter: { variable: string; value: string; previous: string[] } | null;
  tick: number;
  prometheusDown: boolean;
  sectionCollapsed: Record<string, boolean>;
  generateRequest: string;
  generateStep: string;
  generateElapsed: number;
};

export type DashboardAction =
  | { type: 'SET_VIEW'; view: DashboardView }
  | { type: 'OPEN_DEFINITION'; definition: Definition; meta: DashboardMeta }
  | { type: 'SET_TIME'; time: { from: string; to: string } }
  | { type: 'SET_REFRESH'; refreshMs: number }
  | { type: 'SET_VARIABLE'; name: string; values: string[] }
  | { type: 'SET_OPTIONS'; name: string; values: string[] }
  | { type: 'SET_CLICK_FILTER'; filter: DashboardState['clickFilter'] }
  | { type: 'TICK' }
  | { type: 'SET_PROMETHEUS_DOWN'; down: boolean }
  | { type: 'TOGGLE_SECTION'; title: string }
  | { type: 'START_GENERATE'; request: string }
  | { type: 'GENERATE_STEP'; text: string }
  | { type: 'GENERATE_ELAPSED'; sec: number }
  | { type: 'RESET_LIBRARY' };

export const initialDashboardState: DashboardState = {
  view: 'library',
  definition: null,
  meta: null,
  time: { from: 'now-1h', to: 'now' },
  refreshMs: 30000,
  variables: {},
  options: {},
  clickFilter: null,
  tick: 0,
  prometheusDown: false,
  sectionCollapsed: {},
  generateRequest: '',
  generateStep: 'Analyst',
  generateElapsed: 0,
};

export function dashboardReducer(state: DashboardState, action: DashboardAction): DashboardState {
  switch (action.type) {
    case 'SET_VIEW':
      return { ...state, view: action.view };
    case 'OPEN_DEFINITION': {
      const vars: Record<string, string[]> = {};
      for (const v of action.definition.variables) {
        vars[v.name] = [];
      }
      return {
        ...state,
        view: 'dashboard',
        definition: action.definition,
        meta: action.meta,
        time: action.definition.time ?? state.time,
        variables: vars,
        clickFilter: null,
        sectionCollapsed: {},
      };
    }
    case 'SET_TIME':
      return { ...state, time: action.time };
    case 'SET_REFRESH':
      return { ...state, refreshMs: action.refreshMs };
    case 'SET_VARIABLE':
      return { ...state, variables: { ...state.variables, [action.name]: action.values } };
    case 'SET_OPTIONS':
      return { ...state, options: { ...state.options, [action.name]: action.values } };
    case 'SET_CLICK_FILTER':
      return { ...state, clickFilter: action.filter };
    case 'TICK':
      return { ...state, tick: state.tick + 1 };
    case 'SET_PROMETHEUS_DOWN':
      return { ...state, prometheusDown: action.down };
    case 'TOGGLE_SECTION':
      return {
        ...state,
        sectionCollapsed: {
          ...state.sectionCollapsed,
          [action.title]: !state.sectionCollapsed[action.title],
        },
      };
    case 'START_GENERATE':
      return {
        ...state,
        view: 'generating',
        generateRequest: action.request,
        generateStep: 'Analyst',
        generateElapsed: 0,
      };
    case 'GENERATE_STEP':
      return { ...state, generateStep: action.text };
    case 'GENERATE_ELAPSED':
      return { ...state, generateElapsed: action.sec };
    case 'RESET_LIBRARY':
      return { ...state, view: 'library', definition: null, meta: null };
    default:
      return state;
  }
}

export const DashboardContext = React.createContext<{
  state: DashboardState;
  dispatch: React.Dispatch<DashboardAction>;
} | null>(null);

export function useDashboard(): { state: DashboardState; dispatch: React.Dispatch<DashboardAction> } {
  const ctx = React.useContext(DashboardContext);
  if (!ctx) throw new Error('DashboardContext missing');
  return ctx;
}