<!---
  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License. See accompanying LICENSE file.
-->

# Phase 4: Recon Dashboards page

Status: IN PROGRESS, 2026-12-11. T1 to T9 built and checked (section 16.3); T0 and T10 (live) are open. Branch: `recon-dashboards`.
Parent design: [../DESIGN.md](../DESIGN.md) (section 7 is the page design; section 13, row P4). Uses the agent from [PHASE_3_AGENT.md](PHASE_3_AGENT.md).
This file is the build plan for the page designed in DESIGN.md section 7. It draws the **Phase 3 definition**
(Phase 3 section 5; summary in DESIGN.md section 6). If this plan and the Phase 3 plan disagree about the format,
the Phase 3 plan wins.

**Who does what**

- Cursor builds: tasks T1 to T9 (section 10).
- Claude Code verifies after T4, T7 and T9, does T0 and T10 (live test), and fills in section 16.
- Nobody commits until the user agrees. No checkstyle or RAT.

## 1. Goal

A new Recon page, **Dashboards**. The user types a request in plain English, the Phase 3 agent builds a dashboard
definition, and the page draws it and keeps it live: refresh, time range, filters. No AI after the build.

What a Recon user gets:

1. Type a request and get a live dashboard inside Recon. No other dashboard tool needed.
2. Every definition the agent can produce is drawn: all 7 panel types, variables, `repeatBy`, `onClick`, thresholds,
   units and notes.
3. Refresh, time range, variable filters and click-to-filter work without the LLM.
4. Save, open, export and import dashboards as JSON.
5. The page says clearly what the agent could not do: its notes (missing metrics, alternatives, limits, idle cluster)
   and any validator problems.

In scope:

- A new page `#/Dashboards` in the Recon v2 UI, with a menu item.
- The renderer (definition to antd cards and ECharts).
- The generate flow (request, progress, cancel, result).
- Saved dashboards in the browser (`localStorage`) and as JSON files.
- One small agent change (T7): CORS origins from an environment variable.
- One small fix in the shared `EChart` component (T4).
- One small validator fix (T1): backslash doubling (section 7.3).

Out of scope:

- Editing a dashboard by asking (DESIGN.md section 13, "Later").
- Storing dashboards in Recon (server side) and sharing them between users.
- A Recon backend proxy for the agent, and secure mode (Kerberos, SPNEGO, TLS) on the agent path.
- A dark-mode switch. The styles are prepared for it (section 5), but there is no switch.
- Annotations, alerts, transformations and panel editing by hand.
- Links from other Recon pages into a dashboard (for example "open for this DataNode" on the Datanodes page).
- Any change to the Recon chatbot (`/Assistant`). The two pages share no code.
- Cloudera Manager, translations, phone-size layouts beyond "panels stack in one column".
- Any Java change, except the one-line fix to the existing metrics proxy (section 16.4).

## 2. Decisions

| # | Decision | Why |
|---|---|---|
| P4-D1 | A new v2 page `src/v2/pages/dashboards/`, lazy loaded in `routes-v2.tsx` like the other pages | Same pattern as every v2 page. The ECharts code loads only when the page opens. |
| P4-D2 | **No new Recon backend API.** Charts use the existing `MetricsProxyEndpoint` (`query`, `query_range`, `series`). | No new API. The proxy is already tested on `ozone-ha` (Phase 1). It needed one fix: `getRawQuery()` instead of `getQuery()` (section 16.4). |
| P4-D3 | The browser calls the agent directly (`POST :8090/generate`) with CORS | Smallest change. Cost: no Recon authentication on this path (dev cluster only, DESIGN.md section 12). |
| P4-D4 | Agent URL: default `<page protocol>//<page hostname>:8090`; can be changed in a page setting saved in `localStorage` | Recon has no config key for the agent, and P4-D2 says no backend change. |
| P4-D5 | Saved dashboards live in `localStorage`, plus export and import of JSON files | DESIGN.md section 2 says "JSON files". No backend storage needed for the POC. |
| P4-D6 | The renderer is fixed TypeScript. The definition is data only. Every title, description, note and `text` panel is a React text node. Never `dangerouslySetInnerHTML`, never ECharts `rich` HTML, never `formatter` strings built from definition text. | DESIGN.md D7 and section 12 (plain text, no HTML). |
| P4-D7 | Placeholder rules live in one module (`promql.ts`) and match the validator's `_substitute` | If the renderer and the validator disagree, a dashboard that passed the checks can fail in the browser. |
| P4-D8 | **No new npm dependencies.** Use antd 4.10.3, `echarts` 6.1.0, `axios`, `moment`, `filesize`, `pretty-ms`, and the existing `EChart`, `useApiData` and `useAutoReload` | All are installed already (checked in `node_modules` on 2026-12-11). |
| P4-D9 | State lives in one `useReducer` on the page and is shared through a React context. No Redux, no data-fetching library. | Recon uses neither. One dashboard is small state. |
| P4-D10 | Only panels near the screen are queried (`IntersectionObserver`), with at most 4 requests at a time | The 4 examples have 12 to 22 panels and 17 to 41 queries. `repeatBy` multiplies that per DataNode. |

## 3. Facts this plan relies on (checked in this checkout, 2026-12-11)

**Recon web app** (`hadoop-ozone/recon/src/main/resources/webapps/recon/ozone-recon-web/`, called `<web>/` below):

- React 16.14, antd 4.10.3, echarts 6.1.0, `react-router-dom` 5 with **`HashRouter`**, TypeScript 4.9.5, Vite, pnpm 10,
  Vitest 4 with jsdom, `@testing-library/react` 12, msw 2.
- Path alias: `@` = `<web>/src`, `@tests` = `<web>/src/__tests__`.
- Pages are in `src/v2/pages/*`; routes in `src/v2/routes-v2.tsx` (lazy imports, `{ path: '/Overview', component }`).
  The menu is `src/v2/components/navBar/navBar.tsx` (`Menu.Item key='/Heatmap'` and so on). The chatbot item shows only
  when `GET <chatbot health>` says enabled; copy that pattern.
- `src/v2/components/eChart/eChart.tsx`: wrapper with props `option`, `style`, `settings`, `loading`, `theme`, `onClick`,
  `eventHandler`. Bug: the effect that runs on every `option` change calls `chart.on(...)` again, so handlers pile up.
  Its default style is `width: 50vw; height: 25vh`; always pass `style`.
- `src/v2/hooks/useAPIData.hook.ts`: `useApiData<T>(url, default, options)`; `src/v2/hooks/useAutoReload.hook.tsx`:
  `useAutoReload(fn, intervalMs)` returns `{ startPolling, stopPolling, isPolling, handleAutoReloadToggle }`; it reads
  `sessionStorage.autoReloadEnabled`.
- `src/utils/common.tsx` has `showDataFetchError(error)`. `src/v2/components/errors/errorCard.tsx` and
  `src/v2/components/loader/loader.tsx` exist. `app.tsx` wraps routes in `Suspense` + `ErrorBoundary`.
- Primary colour `#1DA57A` (`vite.config.ts`). Existing cards: `src/v2/components/cards/overview*.tsx`.
- Test files must match `src/__tests__/**/*.test.tsx` (**`.tsx` only**, so pure-TS tests are also `.test.tsx`).
  Setup file: `src/__tests__/vitest.setup.ts`. Examples: `__tests__/assistant/Assistant.test.tsx`, msw server in
  `__tests__/mocks/assistantMocks/assistantServer.ts`.
- **Test environment traps:**
  1. `vitest.setup.ts` sets `window.localStorage` to the mock *factory function* without calling it, so
     `localStorage.getItem` is not a function in tests. Tests for `storage.ts` must install their own Storage stub
     (`vi.stubGlobal('localStorage', {...})` or `Object.defineProperty`) in a `beforeEach`. Do not edit the setup file.
  2. jsdom has no `IntersectionObserver`, `ResizeObserver` or canvas. Stub the two observers in the test files that need
     them, and mock the chart wrapper: `vi.mock('@/v2/components/eChart/eChart', ...)` rendering
     `<div data-testid="echart" data-option={JSON.stringify(option)} />`.

**Proxy** (`MetricsProxyEndpoint.java`, `PrometheusServiceProviderImpl.java`):

- `GET /api/v1/metrics/{api}?<query string>` forwards the raw query string to `<prometheus>/api/v1/<api>`. GET only.
  `{api}` is one path segment: `query`, `query_range`, `series` work; `label/<name>/values` does not.
- A non-2xx answer from Prometheus becomes HTTP **502** with Prometheus's JSON body
  (`{"status":"error","errorType":"...","error":"..."}`). No endpoint configured: 502 with the message
  "Metrics endpoint is not configured. Configure ozone.recon.prometheus.http.endpoint and try again later."

**Agent** (`recon_dashboards/server.py`, `pipeline.py`):

- `GET /health` returns `{"status":"ok"}`. `POST /generate {"request": "..."}` streams NDJSON: events
  `{"event":"step","text":...}`, then `{"event":"done","definition","notes","problems","accepted","tokens","seconds","dossier"}`
  or `{"event":"error","accepted":false,"error":"..."}`. CORS is fixed to `http://localhost:9888`. Cancel is not
  supported: a disconnect does not stop the run (it ends by itself, at most 5 minutes).

**Definition examples:** `agent/examples/*.json` (4 files, 12 to 22 panels, panel types `timeseries`, `stat`, `gauge`;
`bar`, `table`, `heatmap` and `text` are not in the examples, so tests build their own). They use one variable each with
`instance=~"$var"`, `$__range` 26 times, `repeatBy` twice, `onClick` 18 times, 9 thresholds, widths 3, 4, 6, 8, 12.
Longest query is 1.5 KB URL-encoded.

**PromQL escaping (checked live):** `up{instance=~"ozone\-ha\-datanode\-1:9882"}` fails with "unknown escape sequence";
`...\\-...` works.

## 4. Layout and information architecture

**Navigation.** A new menu item "Dashboards" (`LineChartOutlined`, exists in `@ant-design/icons` 4; `DashboardOutlined`
is taken by Overview) after "Heatmap" in `navBar.tsx`. It shows only when the agent `GET /health` answers
(`useApiData`, `retryAttempts: 0`), like the chatbot item. The route is always registered, so `#/Dashboards` works even
when the agent is down (saved dashboards still open). A saved dashboard opens at `#/Dashboards?id=<savedId>`.

The page has three views, one at a time:

```text
A. Library (no dashboard open)
┌──────────────────────────────────────────────────────────────────────────┐
│ Dashboards                                            [Import] [Settings]│
│ ┌──────────────────────────────────────────────────────────────────────┐ │
│ │ Describe a dashboard...                                    [Generate]│ │
│ └──────────────────────────────────────────────────────────────────────┘ │
│ Try: [DataNode read path] [S3 Gateway requests] [SCM safe mode] ...      │
│                                                                          │
│ Saved dashboards                                                         │
│ ┌─────────────┐ ┌─────────────┐ ┌─────────────┐                          │
│ │ title       │ │ title       │ │ title       │   (empty: "No saved      │
│ │ description │ │ ...         │ │ ...         │    dashboards yet")      │
│ │ 20 panels · │ │             │ │             │                          │
│ │ saved 10:42 │ │             │ │             │                          │
│ │ Open Export │ │             │ │             │                          │
│ │ Delete      │ │             │ │             │                          │
│ └─────────────┘ └─────────────┘ └─────────────┘                          │
└──────────────────────────────────────────────────────────────────────────┘

B. Generating
  request text · antd Steps: Analyst → Designer → Validate → Repair 1/2 → Done · elapsed 0:42 · [Cancel]

C. Dashboard
┌──────────────────────────────────────────────────────────────────────────┐
│ ← Library   DataNode read path   [Accepted]      [Save] [Export] [Notes 3]│
│ description (plain text)                                                 │
├─ sticky toolbar ─────────────────────────────────────────────────────────┤
│ Time [Last 1 hour ▾]  Refresh [30s ▾] [⟳] updated 10:42:05               │
│ DataNode [All ▾]   filter: dn-2 ✕          Prometheus ● 11/11 targets up │
├──────────────────────────────────────────────────────────────────────────┤
│ ▾ Overview                                                               │
│ [stat][stat][stat][gauge]          (KPI cards)                           │
│ ▾ Throughput                                                             │
│ [ timeseries (width 12)                                              ]   │
│ [ timeseries (6)        ][ timeseries (6)        ]                       │
└──────────────────────────────────────────────────────────────────────────┘
```

- Sections keep the order of the definition. Each section can collapse. Collapsed sections send no queries.
- "Notes" opens an antd `Drawer`: notes grouped by kind (`missing`, `alternative`, `limitation`, `idle`), validator
  problems (panel id + message), tokens and seconds, and the original request.
- If any note has kind `missing`, a short `Alert` above the first section says so and opens the drawer.
- A result with `accepted: false` still opens (badge "Not accepted, N problems") so the user can see what went wrong.
- Relation to existing pages: none of them change, except the menu item and the route. The page does not link to or
  read from Overview, Datanodes or Pipelines. The Prometheus status in the toolbar (`up`) is the only cluster fact it
  shows.

## 5. Visual design

Match the current v2 pages: antd 4.10 default theme, primary colour `#1DA57A`, Roboto, card-based panels like the
Overview cards, `Row gutter={[16, 16]}`.

**Grid.** The definition uses 12 columns. antd uses 24. Each panel is an antd `Col`.

| Screen | `Col` span | Result |
|---|---|---|
| `lg` and up (≥ 992 px) | `width × 2` | Same layout as the definition |
| `md` (768 to 991 px) | 12 if `width ≤ 6`, else 24 | Two columns at most |
| `xs`, `sm` | 24 | One column |

Chart body height is `height × 30` px (30 px per height unit; `height` is 4 to 16). The skeleton has the same height, so
nothing jumps when data arrives.

**Panels by type**

| Type | Drawn as |
|---|---|
| `stat` | KPI card: large value with unit, title, small sparkline of the range. Value colour and a 4 px left border follow the thresholds. |
| `gauge` | ECharts gauge; `min`/`max` from the definition; threshold bands on the arc |
| `timeseries` | ECharts line (area when `stack: true`), time axis, axis tooltip, scrolling legend at the bottom |
| `bar` | ECharts bar of instant values, horizontal when `horizontal: true`, sorted by value |
| `table` | antd `Table`: one row per value of the `by` label, one column per entry in `columns`, sortable, values formatted by unit |
| `heatmap` | ECharts heatmap: x = time, y = series (for example one row per DataNode), colour = value |
| `text` | A paragraph of plain text |

**Status colours.** The definition allows 6 threshold colours. Each has one meaning, a fill (antd shade 6) and a darker
text colour. Text contrast on white (computed): 5.6:1 green, 5.2:1 yellow, 8.1:1 orange, 7.8:1 red, 7.5:1 blue,
7.0:1 grey. Most fills are below 3:1, so a fill never carries meaning alone: stat and gauge panels also show the icon,
the value in the text colour, and the threshold rule (for example "≥ 0.9").

| Name | Meaning | Fill | Text | Icon |
|---|---|---|---|---|
| `green` | OK | `#52c41a` | `#237804` | `CheckCircleOutlined` |
| `yellow` | Warning | `#fadb14` | `#876800` | `ExclamationCircleOutlined` |
| `orange` | Degraded | `#fa8c16` | `#873800` | `WarningOutlined` |
| `red` | Critical | `#f5222d` | `#a8071a` | `CloseCircleOutlined` |
| `blue` | Info | `#1890ff` | `#0050b3` | `InfoCircleOutlined` |
| `grey` | No data or idle | `#bfbfbf` | `#595959` | `MinusCircleOutlined` |

A threshold `{value, color}` applies when the value is **at or above** `value`; the highest matching one wins; below the
lowest, no colour. (The same rule the validator and the notes use: the highest threshold the value reaches.)

**Series colours.** Colour-blind-safe (Okabe-Ito), only the 5 colours with at least 3:1 contrast on white:
`#0072B2`, `#D55E00`, `#009E73`, `#CC79A7`, `#000000`. From the 6th series on, the colours repeat with dashed lines.
Stacked bars also turn on ECharts decal patterns.

**Panel states**

| State | What the user sees |
|---|---|
| Loading (first load) | antd `Skeleton` (active) at the panel height |
| Loading (refresh) | The old chart stays. A small spinner shows in the panel header. No flicker. |
| No data | antd `Empty` (small): "No data in this time range". If the dashboard has an `idle` note: "The cluster may be idle." |
| Error | antd `Alert` (error) with Prometheus's own `error` text and a "Retry" button |
| Stale | The last good chart plus a warning `Tag`: "Refresh failed at 10:43" |
| Too many series | The first 50 series by peak value plus a `Tag`: "50 of 412 series. Narrow the filter." |

**Motion.** Charts animate on first draw only. Refreshes update in place (`animationDurationUpdate: 300`). Cards fade in
over 150 ms. With `prefers-reduced-motion: reduce`, all animation is off (CSS and ECharts `animation: false`).

**Dark-mode friendly (no switch in this phase).** Every colour lives in one place: Less variables at the top of
`dashboards.less` and one TypeScript palette in `dashboards.constants.ts`. Components contain no colour values. Charts
use an ECharts theme registered once as `recon-light` (`echarts.registerTheme`). A later `recon-dark` theme and a second
palette are then the whole change. antd 4.10 cannot switch themes at run time, so the antd parts need a separate
decision later.

## 6. Data sources

All chart data goes through Recon's existing proxy. Nothing new is needed in Recon.

| Use | Endpoint | Status |
|---|---|---|
| `timeseries`, `stat` (value + sparkline), `gauge` (last value), `heatmap` | `GET /api/v1/metrics/query_range?query=&start=&end=&step=` | Exists |
| `bar`, `table` | `GET /api/v1/metrics/query?query=&time=` | Exists |
| Variable values `{metric, label}` | `GET /api/v1/metrics/series?match[]=<metric>&start=&end=`, then the distinct values of `label` | Exists |
| Prometheus status in the toolbar | `GET /api/v1/metrics/query?query=up`, count values `1` and `0` | Exists |
| Agent available (menu item, Generate button) | Agent `GET /health` | Exists (Phase 3) |
| Generate | Agent `POST /generate`, NDJSON stream: `step`, then `done` or `error` | Exists (Phase 3) |
| Check an imported file | Agent `POST /validate {definition}` when the agent is up; otherwise the schema check in the browser only | Exists (Phase 3) |

Rules for calls:

- Use `encodeURIComponent` for every parameter; `match[]` is sent as `match%5B%5D`.
- `start` and `end` are Unix seconds, rounded to `step` (section 7.3), so identical queries from different panels share
  one request.
- A 502 means Prometheus rejected the query or is not configured. Show `body.error` (or the Recon message). Do not retry
  a 502 automatically; retry network errors once.
- If no Prometheus endpoint is set, show one page-level banner, not one error per panel.
- From the agent's `done` event the page keeps only `definition`, `notes`, `problems`, `accepted`, `tokens`, `seconds`.
  The `dossier` is large; drop it.

Agent change (T7): `server.py` reads `CORS_ORIGINS` (comma-separated, default `http://localhost:9888`) instead of the
fixed list. This is needed for the Vite dev server. Run the Vite dev server on port 5173.

Later, not in this phase: a Recon proxy `/api/v1/dashboards/*` for the agent (needed for secure clusters) and
server-side storage.

## 7. Components, state and data fetching

### 7.1 Files (all new unless marked)

Every new `.ts`, `.tsx` and `.less` file starts with the same ASF license block comment as `routes-v2.tsx`.

```text
<web>/src/
  v2/pages/dashboards/
    dashboards.tsx              page: reducer, context, the three views
    dashboards.less
    components/
      requestBox.tsx            TextArea, example chips, Generate (Ctrl/Cmd+Enter)
      generateProgress.tsx      Steps, elapsed time, Cancel
      dashboardLibrary.tsx      saved cards, Import, Export, Delete, Settings (agent URL)
      dashboardToolbar.tsx      time range, refresh, variables, active click filter, Prometheus status
      dashboardView.tsx         sections, grid, repeatBy expansion
      panelFrame.tsx            card, states (section 5), lazy loading, panel menu
      statPanel.tsx
      tablePanel.tsx
      chartOptions.ts           definition panel + data -> EChartsOption (timeseries, gauge, bar, heatmap)
      notesDrawer.tsx
    utils/
      definition.ts             light schema check for imported files (version 1, known types, limits)
      promql.ts                 placeholders, step, rate interval, variable regex
      queryClient.ts            proxy GETs: queue of 4, in-flight dedupe, abort
      units.ts                  formatValue(unit, value) with filesize and pretty-ms
      agent.ts                  agent URL, health, generate stream
      storage.ts                localStorage list, save, delete, export, import
  v2/constants/dashboards.constants.ts   palette, threshold colours, time presets, refresh options, caps
  v2/types/dashboards.types.ts           Definition, Panel, Variable, Note, Problem
  v2/routes-v2.tsx                       (edit) add the lazy route '/Dashboards'
  v2/components/navBar/navBar.tsx        (edit) add the menu item
  v2/components/eChart/eChart.tsx        (edit) call chart.off(name) before chart.on(name, ...)
  __tests__/dashboards/*.test.tsx
  __tests__/mocks/dashboardsMocks/       msw handlers + sample definitions (copy of agent/examples/*.json)
agent/recon_dashboards/server.py         (edit) CORS_ORIGINS
agent/recon_dashboards/validator.py      (edit) backslash doubling in _substitute (T1)
agent/tests/test_validator.py            (edit) one new test for it
```

The `EChart` fix: before each `chart.on(name, handler)` in the update effect, call `chart.off(name)` for the same name.
Do not change anything else. The page passes `settings={{ notMerge: true }}` when the number of series changes, so old
series do not stay on the chart.

`AutoReloadPanel` (`src/components/autoReloadPanel`) is not reused: it is built for OM DB sync.

### 7.2 Types (`dashboards.types.ts`)

Mirror Phase 3 section 5 exactly. Do not add fields.

```ts
export type PanelType = 'timeseries' | 'stat' | 'gauge' | 'bar' | 'table' | 'heatmap' | 'text';
export type ThresholdColor = 'green' | 'yellow' | 'orange' | 'red' | 'blue' | 'grey';
export type Query = { expr: string; legend?: string };
export type Panel = {
  id: string; type: PanelType; title: string; description?: string; unit?: string;
  width?: number; height?: number; stack?: boolean; horizontal?: boolean; min?: number; max?: number;
  queries?: Query[]; query?: Query; columns?: { query: Query; label: string; unit?: string }[]; by?: string;
  text?: string; repeatBy?: string | null;
  onClick?: { setVariable: string; fromLabel: string } | null;
  thresholds?: { value: number; color: ThresholdColor }[]; note?: string | null;
};
export type Variable = {
  name: string; label: string; multi?: boolean; includeAll?: boolean;
  query?: { metric: string; label: string }; values?: string[];
};
export type Note = { kind: 'missing' | 'alternative' | 'limitation' | 'idle'; text: string };
export type Definition = {
  version: 1; title: string; description?: string; time: { from: string; to: string };
  refresh: string; variables: Variable[]; sections: { title: string; panels: Panel[] }[]; notes?: Note[];
};
```

`width` and `height` are optional in the agent's schema (`definition.py`): the renderer defaults to 12 and 8. `notes`
is optional (treat missing as `[]`). Unknown extra fields are allowed and must be ignored. Before writing, re-read
`agent/recon_dashboards/definition.py` and `sdk.js` and fix any field that differs from the block above. The agent code
is the truth.

### 7.3 Placeholders (`promql.ts`)

Pure functions, each unit-tested. They must give the same result as `agent/recon_dashboards/validator.py: _substitute`
(after T1).

| Function | Rule |
|---|---|
| `rangeSeconds(time)` | Parse `now-1h`, `now-30m`, `now-6h`, `now-24h`, `now-7d`; `to` is `now`. At most 7 days. |
| `stepFor(rangeSec)` | `max(15, ceil(range / 300))`, rounded up to a multiple of 15 |
| `rateInterval(step)` | `max(60, 4 × step)` seconds, written as `<n>s` |
| `substitute(expr, ctx)` | `$__range` → `<rangeSec>s`; `$__rate_interval` → `rateInterval`; `$<name>` → the variable value (below). An unknown `$name` stays as it is and is reported as an error by the caller. |
| variable value | "All" or empty selection → `.*`. Otherwise `(v1\|v2\|...)`. Each value is regex-escaped (as Python `re.escape`: every non-alphanumeric character except `_` gets a backslash; for example `-` → `\-`, `.` → `\.`), and then **every backslash is doubled**, because the value is inside a PromQL double-quoted string. |

Backslash fix in the validator (T1): `_substitute` in `validator.py` must do the same doubling. Add a test with the value
`ozone-ha-datanode-1:9882` that asserts the substituted text contains `ozone\\-ha\\-datanode\\-1:9882`. It only matters
for fixed-list variables; query variables are checked with `.*`.

All 75 variable uses in the 4 examples are `label=~"$var"`. The renderer assumes `=~`.

### 7.4 State (one reducer in `dashboards.tsx`, shared with `DashboardContext`)

```text
view            'library' | 'generating' | 'dashboard'
definition      the Phase 3 definition
meta            request, notes, problems, accepted, tokens, seconds, savedId
time            { from: 'now-1h', to: 'now' }        relative, as in the definition
refreshMs       0 (off) | 10000 | 30000 | 60000 | 300000
variables       { [name]: string[] }                  [] means All
options         { [name]: string[] }                  values from the series endpoint
clickFilter     { variable, value, previous: string[] } | null
tick            number, +1 on each refresh
```

Panels read the context and never write it, except by dispatching actions.

### 7.5 Refresh and polling

- Reuse `useAutoReload`: `startPolling(refreshMs)` when the user picks an interval. The poll dispatches `tick`. It
  honours Recon's shared auto-reload switch (`sessionStorage.autoReloadEnabled`).
- Stop polling while the tab is hidden (`document.visibilitychange`); refresh once when it shows again.
- A new tick aborts the requests of the previous tick that are still running (latest wins).
- A panel queries again only when something it uses changes: its queries, the time, the tick, or a variable that appears
  in its expressions (found with `/\$(\w+)/g`, the same pattern as the validator's `VAR_RE`).

### 7.6 Caching

- `queryClient` shares requests that are in flight for the same URL, and keeps at most 4 running.
- Each panel keeps its last good result (for the "stale" state).
- Variable options load when a dashboard opens and when the time range changes, not on every tick.
- No cache across ticks. `ponytail:` add one only if the 4-at-a-time queue is slow on big clusters.

### 7.7 `repeatBy`, `onClick`

- `repeatBy`: for each selected value of the variable (All = all options), draw one copy of the panel with that variable
  fixed to the single value. The title gets " · <value>" appended. At most 24 copies; then a text card "+N more, narrow
  the filter".
- `onClick`: the ECharts `click` event gives the series. Keep a map from series index to its Prometheus labels, read
  `fromLabel`, and set the variable to that one value. The toolbar shows the filter as a closable `Tag`. Closing it
  restores `previous`.

### 7.8 Generate stream (`agent.ts`)

`fetch` with an `AbortController`, then `response.body.getReader()` and `TextDecoder`; split on `\n`; keep the last
partial line in a buffer; one `JSON.parse` per line. (axios cannot stream in the browser.)

- Cancel aborts the fetch. Known limit: the agent does not notice and finishes its run (at most 5 minutes, tokens are
  still spent). The progress view says so.
- The UI gives up after 6 minutes.
- A network error shows "Agent not reachable at <url>" with a link to Settings.

### 7.9 Error and empty states, page level

| Case | Shown |
|---|---|
| Agent down | Library and saved dashboards work. Generate is disabled with the reason in a tooltip. |
| Prometheus not configured or down | One `Alert` banner above the sections, not one per panel |
| Import of a bad file | `Modal` listing the schema or validator problems. Nothing is saved. |
| `localStorage` full or missing | `message.error`. The dashboard stays open and Export still works. |
| Unknown `version` | "Made by a newer agent" `Result`, with Export of the raw JSON |

## 8. Accessibility and performance

### 8.1 Accessibility (target: WCAG 2.1 AA)

- **Keyboard.** Every control can be reached with Tab (antd `Select`, `Dropdown`, `Drawer` already work with the
  keyboard). Ctrl/Cmd+Enter sends the request. Esc closes the drawer and modals. Each panel has a menu button
  (`aria-label="Panel menu: <title>"`) with "View data", "Copy query" and, when the panel has `onClick`, "Filter by…".
  That is the keyboard path for click-to-filter, because ECharts draws on a canvas.
- **Focus.** When generation ends, focus moves to the dashboard title (a heading with `tabIndex={-1}`). On failure it
  moves to the error.
- **Charts.** ECharts `aria: { enabled: true }` writes a text description of each chart. Each panel is `role="figure"`
  with `aria-label` set to its title. "View data" shows the same numbers as an antd `Table`.
- **Colour.** Text at least 4.5:1, series colours at least 3:1 (section 5). Thresholds also show an icon and the rule.
  Bar stacks use decal patterns.
- **Live regions.** Progress steps are `aria-live="polite"`. Page-level errors are `role="alert"`. Panel refreshes are
  not announced.
- **Zoom and reflow.** At 200 % zoom and at 320 px width, panels stack in one column with no sideways scrolling.
- **Motion.** `prefers-reduced-motion` is honoured (section 5).
- **Checks.** Testing Library queries by role in the unit tests, one manual keyboard-only pass (T10), a Chrome
  Lighthouse accessibility run (score 90 or more). An axe test (`@axe-core/playwright`) would be a new dependency: ask
  first, do not add it.

### 8.2 Performance on large clusters

The risk is "All" on a cluster with hundreds of DataNodes: many series per panel and many repeated panels.

| Measure | Limit or setting |
|---|---|
| Lazy route chunk | The page and its ECharts code load only on `#/Dashboards` |
| Only visible panels query | `IntersectionObserver`, `rootMargin: '200px'`. Off-screen panels are marked stale and query when scrolled into view. Collapsed sections send no queries. |
| Request queue | At most 4 proxy requests at a time; in-flight dedupe; superseded requests aborted |
| Points per series | About 300 (the step rule, section 7.3). Line series use `sampling: 'lttb'` and `showSymbol: false`. |
| Series per panel | At most 50 drawn (section 5, "Too many series") |
| Repeated panels | At most 24 copies (section 7.7) |
| React work | `React.memo` on panels. A panel re-renders only when its own inputs change (section 7.5). |
| Hidden tab | No polling |

Targets (checked by Claude Code in T10 with Chrome DevTools):

- The 4 examples show their first charts within 2 s of opening on `ozone-ha`.
- A refresh tick costs less than 200 ms of main-thread time.
- An msw mock with 500 series and 24 repeats stays responsive: scrolling works, variable changes finish within 1 s.

## 9. Build and run

From `<web>/` (needs Node and pnpm as in `package.json`; the Maven build installs them for Recon):

```bash
pnpm install
pnpm vitest run                 # one run, not watch mode (`pnpm test` starts the watcher); existing Recon tests must still pass
pnpm build                      # `vite build` only, it does not type-check
# type check: plain `tsc --noEmit` stops at a missing type (vite-plugin-svgr) and checks nothing; use the command in section 16.1.
# The new files must have 0 errors (214 errors already exist elsewhere).
pnpm vite --port 5173           # dev server; /api is proxied to localhost:9888
```

The dev server needs Recon on `localhost:9888` (the `ozone-ha` compose publishes it) and the agent on port 8090 with
CORS for the dev server. The agent already runs as a container (`dashboards.yaml`); to allow the dev origin, set the
variable on the service or run the agent from source:

```bash
cd hadoop-ozone/recon/recon-dashboards/agent
export GATEWAY_API_KEY=...            # never write it to a file; the user has it
export GATEWAY_BASE_URL=https://ai-gateway.cloudops.cloudera.com/v1    # needs VPN
export AGENT_MODEL=claude-sonnet-4-6 LANGSMITH_TRACING=false
export PROM_URL=http://localhost:9090 CORS_ORIGINS=http://localhost:5173,http://localhost:9888
uv run uvicorn recon_dashboards.server:app --port 8090
```

(Cursor does not run live LLM calls and does not need the key; the examples in `agent/examples/*.json` and msw cover
T1 to T6 and T8 to T9. Claude Code does T7's live check and T10.)

To test inside the real Recon: from the repository root run
`mvn -s ~/.m2/settings-cldr-updated.xml clean install -DskipTests -DskipShade` (no `-DskipRecon`, so the UI is built),
then restart the `recon` container from `hadoop-ozone/dist/target/ozone-*/compose/ozone-ha`. Stop the cluster before
`mvn clean` (it mounts `target/`).

## 10. Tasks

### 10.0 Where we are and what Cursor does next (2026-12-11)

| Task | State |
|---|---|
| T0 | Open: freon traffic (Claude Code), then the user reviews the 4 examples on the page |
| T1 to T7 | Built by Cursor; 12 defects found and fixed by Claude Code (sections 16.1, 16.2) |
| T8, T9 | Not started |
| T10 | Not started (Claude Code) |

Next for Cursor, in this order. Read sections 16.1 and 16.2 first, and keep every fix there.

1. **Finish T7 and T8 gaps:** "View data" in the panel menu (a `Modal` with an antd `Table` of the panel's last values);
   "Filter by…" listing **every** series' label value, not only the first; table columns sort by the number, not the
   formatted text; `stat` with more than one series shows the first and says "+N more series".
2. **T2 tests:** `agent.ts` (NDJSON split across chunks, a stream that ends with no `done`), `storage.ts` (with the
   `localStorage` stub from section 3).
3. **T9 tests:** each file in `agent/examples/` renders with the `EChart` mock and observer stubs; error, empty, stale
   and too-many-series states; the keyboard filter path; off-screen panels send no requests.
4. Run `pnpm vitest run`, `pnpm build` and the type check in section 16.1; report all three outputs. The new files must
   have 0 type errors, and only the 2 known `HeatmapLowReadCounts` failures may remain.

Do not change `chartOptions.ts`, `queryClient.ts` or `promql.ts` behaviour without a failing test that shows why:
their current tests cover the fixed defects.

Each task is one reviewable diff. Cursor builds them in order; T7 can run in parallel with T4 to T6. After each task,
run `pnpm vitest run`, `pnpm build` and the type check (section 16.1) and report the output.

| Task | Work | Depends on | Pass when |
|---|---|---|---|
| T0 | **Before T4 verification** (Claude Code and the user): Claude Code runs freon read and write load (DESIGN.md section 11, "Test traffic") so charts have data; once T4 and T5 draw the examples, the user reviews the 4 files in `agent/examples/` on the Dashboards page (Import) | Phase 3 | `rate(...)` queries in Prometheus (`localhost:9090`) return non-zero values; the user's feedback on layout and panel choice is recorded in section 16 |
| T1 | `dashboards.types.ts`, `dashboards.constants.ts`, `promql.ts`, `units.ts`, `definition.ts`. Fix the backslash rule in `validator.py` `_substitute`, and add the test. | Phase 3 format | Vitest table tests for placeholders, escaping (including `ozone-ha-datanode-1:9882`), step, rate interval, units, threshold choice; `uv run pytest -q` in `agent/` passes (36 or more) |
| T2 | `queryClient.ts`, `agent.ts`, `storage.ts` and the msw handlers in `__tests__/mocks/dashboardsMocks/` | T1 | msw tests: queue of 4, in-flight dedupe, abort, 502 error text, NDJSON split across chunks, localStorage round trip with the test stub |
| T3 | Route, menu item (shown only when the agent `/health` answers), library view: import, export, delete; example chips | T2 | The 4 files in `agent/examples/` import, list, and export with the same JSON content |
| T4 | Dashboard view: toolbar, sections, grid, `panelFrame` with all states, `timeseries` and `stat`; the `EChart` `off()` fix | T3 | `datanode-read-path.json` draws on `ozone-ha`; time range and refresh work; every existing Recon test still passes |
| T5 | `gauge`, `bar`, `table`, `heatmap`, `text`; thresholds; units on axes and tooltips | T4 | All 4 examples draw with no console errors; each panel type has a test (hand-written definitions for `bar`, `table`, `heatmap`, `text`) |
| T6 | `repeatBy`, `onClick`, "Filter by…" menu, series cap, repeat cap | T5 | `datanode-read-latency-dynamic.json`: one panel per DataNode; clicking a series filters all panels; closing the tag restores |
| T7 | Request box, progress, cancel, result to view, notes drawer, save; agent `CORS_ORIGINS` | T3 (T4 to show results) | msw-faked stream reaches "done" and opens; cancel works; agent down shows the reason; `pytest` still passes |
| T8 | Lazy loading, pause when hidden, reduced motion, `aria`, "View data", focus handling | T6, T7 | Off-screen panels send no requests (asserted in a test with a stubbed `IntersectionObserver`); the keyboard path to filter a panel works |
| T9 | Page-level tests with msw: each example renders; error, empty, stale and too-many-series states; keyboard filter path | T8 | `pnpm vitest run` and `pnpm build` pass, including the existing Recon tests; no new `tsc` errors |
| T10 | **Claude Code:** live test on `ozone-ha` with traffic, 4 examples + 1 new live request, each panel's numbers checked against the same query in Prometheus, the section 8.2 targets, Lighthouse, one keyboard-only pass; write section 16 | T9 | Section 14 is met; results recorded |

### Per-task details for Cursor

**T1.**

- `dashboards.constants.ts`: `PALETTE` (5 series colours), `THRESHOLD_COLORS` (section 5 table: fill, text, icon name),
  `TIME_PRESETS` (`now-15m`, `now-1h`, `now-6h`, `now-24h`, `now-7d`), `REFRESH_OPTIONS`, `LIMITS`
  (`MAX_SERIES: 50`, `MAX_REPEAT: 24`, `MAX_CONCURRENT_QUERIES: 4`, `POINTS_TARGET: 300`, `GENERATE_TIMEOUT_MS: 360000`).
- `units.ts`: `formatValue(unit, value)`. `ops` → "1.2K ops/s"; `Bps` → bytes per second using `filesize`; `bytes` →
  `filesize`; `ns`, `us`, `ms`, `s` → the best unit with `pretty-ms`, or "12.3 µs"; `percent` → "12.5%";
  `percentunit` → value × 100 as percent; `short` → "1.2K"; `dateTimeAsIso` → ISO string. `NaN`, `null` → "–".
- `definition.ts`: `checkDefinition(obj): string[]` returns problems, empty when fine. Checks: `version === 1`; known panel
  types; `width` 1 to 12, `height` 4 to 16 when present; 6 queries per panel, 10 variables; every `$name` in
  a query is a declared variable or one of `__range`, `__rate_interval`; title/description/note/text must not match the agent's plain-text rule `/(<|>|javascript:|\[[^\]]+\]\([^)]+\))/` (same as `PLAIN_TEXT_RE` in `definition.py`); at most 30 panels in total; `repeatBy` and `onClick.setVariable` name a declared variable; each variable has `query` or `values`.
- `promql.ts`: section 7.3.

**T2.**

- `queryClient.ts`: `queryRange(expr, ctx, signal)`, `queryInstant(expr, ctx, signal)`, `seriesValues(metric, label, ctx, signal)`,
  `promUp(signal)`. Returns parsed Prometheus JSON or throws `QueryError { message, status }`. Queue of 4; same URL in
  flight shares one promise; `signal` aborts only its own wait, and aborts the fetch when no one waits.
- `agent.ts`: `getAgentUrl()`, `setAgentUrl()`, `agentHealth()`, `generate(request, onEvent, signal)`, `validateRemote(def)`.
- `storage.ts`: key `reconDashboards.saved.v1` holding `{ id, savedAt, definition, meta }[]`; `listSaved()`, `save()`,
  `remove()`, `exportFile(def)` (download a `.json` Blob), `importFile(file)` (reads, `checkDefinition`, optional
  `validateRemote`). `ids` are `Date.now().toString(36)`. Catch quota errors and return them as messages.

**T3 to T6.** Follow sections 4, 5, 7. Keep each component under about 200 lines; if one grows, split it. Match the
style of the existing v2 pages (antd imports, `React.FC`, `.less` for layout only).

**T7.** `server.py`: read `os.environ.get("CORS_ORIGINS", "http://localhost:9888").split(",")`; no other change.
Add a test that the default stays `http://localhost:9888`.

**T8 and T9.** Section 8; tests use `@testing-library/react` queries by role/label, with the observer stubs and the
`EChart` mock from section 3.

## 11. Verification (Claude Code)

| # | Check | Pass when |
|---|---|---|
| V1 | `pnpm vitest run`, `pnpm build` and the type check (section 16.1) in `<web>/`; `uv run pytest -q` in `agent/` | all pass; Recon's existing tests unchanged |
| V2 | Read the code for shortcuts: stubbed data, hard-coded example titles, `dangerouslySetInnerHTML`, colour values outside the constants file, `any` hiding missing handling, TODOs | none found (this is where Phase 3 had 12 defects) |
| V3 | Open each of the 4 examples in the dev server against `ozone-ha`; for every panel, run the same expression in Prometheus (`localhost:9090`) over the same range and compare | same series, same shapes, same numbers within the time shift |
| V4 | With freon traffic: HDDS-18024 dashboard shows a real short-circuit / gRPC split | non-zero, plausible |
| V5 | Time range, refresh, variable filter, click-to-filter, `repeatBy` on a live dashboard | each works; closing the filter tag restores |
| V6 | Generate a live request from the page (needs VPN and the key) | progress shows; result opens; notes drawer lists the notes; saved dashboard reopens after a reload |
| V7 | Failure cases: stop the agent, stop Prometheus, import a broken JSON, fill `localStorage`, edit a definition to contain `<script>` in a title | each handled as in section 7.9; the script text shows as plain text |
| V8 | Performance targets in section 8.2 | met or recorded |
| V9 | Keyboard-only pass; Lighthouse accessibility run; 200 % zoom | no blocker; score 90 or more |
| V10 | `grep -rn "sk-" <web>/src agent/` and the browser's saved dashboards | no key anywhere |

If V6 cannot run (no VPN or key), V1 to V5 and V7 to V10 are recorded and V6 is marked pending. No faked LLM answers.

## 12. Instructions for Cursor

1. Build exactly the files in section 7.1. No other files, no new dependencies, no Java.
2. Read the code named in sections 3 and 7.2 first (`definition.py`, `sdk.js`, `eChart.tsx`, `navBar.tsx`,
   `routes-v2.tsx`, `useAutoReload.hook.tsx`). If this plan disagrees with the code, the code wins: report it.
3. Copy existing v2 patterns (lazy route, menu item, `useApiData`, antd imports). Do not touch `/Assistant` or any other
   page, except the two one-line `routes-v2.tsx` and `navBar.tsx` edits and the `EChart` fix.
4. Colours only in `dashboards.constants.ts` and the top of `dashboards.less`. Definition text only as React text nodes.
5. Every query goes through `queryClient`. No direct `axios` or `fetch` in components.
6. After each task run `pnpm vitest run`, `pnpm build` and the type check (section 16.1) (and `uv run pytest -q` for T1 and T7). Report the output and
   anything in this plan that is wrong or unclear.
7. Do not run live LLM calls. Never put a key in a file, test, log or command. Claude Code does T0 and T10.
8. Do not commit. No checkstyle or RAT.

## 13. Risks

| Risk | What we do |
|---|---|
| React 16 and antd 4.10 are old (no run-time themes, older `Table` and `Select`) | Use only components already used in v2 pages; dark mode stays a later decision (section 5) |
| Renderer and validator disagree on placeholders | One rule set, tested with the same cases on both sides (T1) |
| State bugs with `repeatBy` and click-to-filter across panels | One reducer; panels only dispatch; T6 and T9 tests |
| An idle cluster hides drawing bugs (flat lines look fine) | T0 traffic before V3 to V5 |
| The agent keeps spending tokens after Cancel | Shown to the user; a server-side cancel is a later agent change |
| No authentication on the browser-to-agent path | Dev cluster only; the Recon proxy is listed as later work (section 6) |
| ECharts in jsdom (no canvas) makes tests meaningless | Test `chartOptions.ts` output directly (pure function) and mock the wrapper; real drawing is checked in V3 |
| 24 repeated panels × several queries still too heavy on big clusters | Section 8.2 caps and lazy loading; measure in V8 before adding more |

## 14. Done when

- DESIGN.md section 13, row P4 is met: the page draws the dashboard, refreshes it, changes the time range, filters by
  DataNode, and saves and loads JSON.
- All 4 examples and one new live request draw with every panel type they use, on `ozone-ha` with traffic.
- V1 to V10 pass (V6 may be recorded as pending), and the user has looked at the page.

## 15. Open questions for the review

1. Should the menu item show only when the agent is up (as planned, like the chatbot), or always?
2. Is `localStorage` plus JSON files enough for saving in the POC, or is Recon-side storage needed now?
3. Should the browser keep calling the agent directly (P4-D3), or should a Recon proxy come in this phase?
4. Should the time range and variables go into the URL (shareable links), or only the saved dashboard id?

## 16. Verification log

### 16.1 First check of Cursor's T1 to T7 (Claude Code, 2026-12-11)

T0 (freon traffic, and the user's review of the example dashboards on the page) is still pending. Nothing here was run in a browser or against
a live cluster yet; this is tests, build, type check and a code read.

**Cursor's report: what holds**

| Claim | Result |
|---|---|
| Agent: 37 pytest pass | True. The validator doubles backslashes (`_promql_regex_value`) and has a test for `ozone-ha-datanode-1:9882`. `CORS_ORIGINS` is read in `server.py` (default `http://localhost:9888`). |
| `pnpm build` succeeds | True (re-run). |
| 2 failures in `HeatmapPlot.test.tsx` | The failing file is `HeatmapLowReadCounts.test.tsx` (2 tests, 146 others pass). Heatmap code imports nothing Cursor changed, so it is very likely not caused by this work. Not yet proven on a clean checkout. |
| `tsc` "fails only on the svgr types" | **Misleading.** That error (TS2688, `vite-plugin-svgr/client` is not installed) stops `tsc` before it type-checks anything, so "1 error" says nothing. With a temporary tsconfig that drops that type entry, `tsc` reports **224 errors: 214 already in the repo (mostly tests) and 10 in the new files** (below). |

Use this for the type check until the svgr types are installed (create the file, run, delete it, do not commit it):

```bash
echo '{ "extends": "./tsconfig.json", "compilerOptions": { "types": ["vite/client", "vitest/globals"] } }' > tsconfig.check.tmp.json
pnpm exec tsc --noEmit -p tsconfig.check.tmp.json | grep dashboards ; rm tsconfig.check.tmp.json
```

**Defects found (fix before T8). H = breaks the 4 examples, M = wrong or incomplete, L = polish**

| # | Sev | Where | Problem | Fix |
|---|---|---|---|---|
| 1 | H | `panelFrame.tsx` (`panelQueries(panel)[0]` for timeseries, heatmap, stat, gauge, bar) | Only the **first query** is drawn. 14 timeseries panels in the 4 examples have 2 to 6 queries (for example S3 `p10` has 6, read path `p18` has 2: "short-circuit vs gRPC"). The other lines never appear. | Run every query of the panel (`Promise.all`, still through the queue). Draw one set of series per query. For `bar` and `gauge` use the first query only if the plan says so (check Phase 3 SDK), otherwise all. |
| 2 | H | `chartOptions.ts` `legendName(panel.queries?.[i]?.legend, ...)` | The legend template is picked by **series index**, not by the query that made the series. One query that returns 3 series gives series 2 and 3 a raw `{"instance":...}` JSON name. | Keep `{ queryIndex }` with each series and use `panel.queries[queryIndex].legend`. Same for `barOption`. |
| 3 | H | `generateProgress.tsx` | `<Steps items=...>` needs antd 4.24 or newer; antd here is 4.10.3, so the progress steps render **nothing**. Same family: `<Skeleton style>` (`panelFrame.tsx:209`) and `<Typography.Title tabIndex>` (`dashboards.tsx:195`) are not in the 4.10 types. | Use `<Steps><Steps.Step title=.../></Steps>`; wrap the skeleton in a `div` with the height; focus the title through a wrapping element with `tabIndex={-1}` and a ref. |
| 4 | H | `dashboards.tsx` `runGenerate` | If the stream ends without a `done` or `error` event (agent restarted, connection dropped), the page stays on "generating" forever. The 6-minute limit (section 7.8) is not implemented. | After `generate()` returns with no result, show an error and go back to the library. Add the 6-minute `AbortController` timeout with the message "Agent did not answer in 6 minutes". |
| 5 | H | `queryClient.ts` `promGet` | The second caller for the same URL joins the first caller's request **and its abort signal**. If the first panel aborts (scrolled away, new tick), the second panel gets a cancel it never asked for, and shows nothing. `waiters` is never used and `{ abort } as AbortController` is a fake (type error `signal.abort`). | Make the shared fetch own its own `AbortController`. Each caller only stops waiting when its own signal aborts; abort the fetch only when no caller is left. |
| 6 | M | `chartOptions.ts` `gaugeOption` | ECharts colour stops are fractions (0 to 1) of the gauge range; the code passes the raw threshold values and uses "up to" semantics instead of "at or above". Bands are only right when `max` is 1. Also a type error. | Convert: `(value - min) / (max - min)`, sort ascending, band colour = colour of the highest threshold at or below the band start. |
| 7 | M | `dashboards.tsx` 107 to 114 | `ev.notes`, `ev.definition` and others are read before the event type is narrowed (6 type errors). | Handle `done` and `error` in separate branches. |
| 8 | M | `dashboardView.tsx` | `TOGGLE_SECTION` is never dispatched, `Collapse` has no `onChange`, so `sectionCollapsed` is dead state; `forceRender={!collapsed}` does nothing useful. Collapsed sections only stay quiet because hidden content does not intersect. | Wire `onChange` to the reducer and render panels only for open sections. |
| 9 | M | `panelFrame.tsx`, `dashboardView.tsx` | `repeatBy` on "All" before the variable options have loaded gives **zero copies**: the panel silently disappears. | Show one placeholder skeleton card until options load; an empty-options message if the metric has no series. |
| 10 | M | `dashboardToolbar.tsx` | `SET_PROMETHEUS_DOWN` is only ever set to `true`, never cleared. "0/0 targets up" is shown in the success colour. | Clear it on a good `promUp`. Warning colour when `total` is 0. |
| 11 | M | `dashboards.tsx` | `useAutoReload` starts polling on mount, also on the Library view, so `TICK` fires every 30 s when no dashboard is open. | Do not call `startPolling` until `view === 'dashboard'` and `refreshMs > 0` (the effect already does this; drop the mount start, or pass interval 0). |
| 12 | L | `chartOptions.ts` | `barOption`: `panel.horizontal ? values : values` (no-op), no sort by value (plan 5). `heatmapOption`: `visualMap` has no `max`. Option object changes twice on first draw (`firstDraw` flips) and re-applies with `notMerge`. | Sort bars descending; set `max` from the data; keep `animation` out of the option deps. |
| 13 | L | missing vs plan | "View data" (table of a chart's numbers), per-series "Filter by…" (only "first series" exists), section collapse, tests for `queryClient`, `agent` (NDJSON split across chunks), `storage`, page render with mocked `EChart`, observer stubs (T2, T8, T9). | As in the plan. |

**Cursor's report said "done" for T1 to T7, but** items 1 to 5 would each show up as soon as `datanode-read-path.json` or
`s3-gateway-requests.json` is opened with traffic. The same pattern as Phase 3: tests pass, behaviour is a shortcut.
Item 8 of the Phase 3 log was also "the analyst was a stub"; here the stub is "first query only".

**Next:** Cursor fixes items 1 to 7 and 10 to 11, adds a regression test for each (items 1, 2, 5, 6 are pure functions or
msw tests), then continues with T8 and T9. Then Claude Code repeats V1 to V3 against `ozone-ha` after T0.

### 16.2 Fixes by Claude Code (2026-12-11)

Items 1 to 12 of section 16.1 are fixed in code. Not yet seen in a browser or on a live cluster (T0 and T10 are still open).

| # | What changed |
|---|---|
| 1, 2 | `panelFrame.tsx` runs every query of a panel (`Promise.all`); state is now `matrices[]` and `vectors[]`. `chartOptions.ts`: each series remembers its query, so the legend template comes from the right query; a plain legend is `label=value, ...` instead of JSON. `barOption` takes all queries too. |
| 3 | `generateProgress.tsx` uses `<Steps.Step>` children; the skeleton sits in a sized `div`; the title is wrapped in a focusable `div` and gets focus when the dashboard opens. |
| 4 | `dashboards.tsx`: a stream that ends without a result shows an error and returns to the library; 6-minute timeout (`LIMITS.GENERATE_TIMEOUT_MS`) with its own message. |
| 5 | `queryClient.ts`: one fetch per URL with its own `AbortController`; each caller aborts only its own wait; the fetch aborts when the last caller leaves. |
| 6 | `gaugeColorStops`: fractions of the range, "at or above" bands, grey below the first threshold. |
| 7 | `done` and `error` events are handled in separate branches (no more union errors). |
| 8 | Sections: controlled `Collapse` wired to `TOGGLE_SECTION`, closed sections are unmounted. |
| 9 | `repeatBy` with no selected values: a skeleton while options load, an empty message if there are none. |
| 10 | Prometheus-down flag is cleared on a good `up` query; "0/0" shows the warning colour. |
| 11 | `onTick` does nothing unless a dashboard is open (no 30 s ticks on the library view). |
| 12 | Bars sorted (largest on top, also when horizontal); heatmap `visualMap.max` from the data. |

**Checks:** `pnpm vitest run`: 156 pass, 2 fail (the same 2 in `HeatmapLowReadCounts.test.tsx`, not touched). New tests: `chartOptions.test.tsx` (6) and `queryClient.test.tsx` (4); 14 in `__tests__/dashboards/` in all. `pnpm build` passes. Type check (section 16.1 command): **0 errors in the new files** (213 elsewhere, unchanged).

**Still open (Cursor, then Claude Code re-checks):** "View data" and a per-series "Filter by..." in the panel menu (item 13); tests for `agent.ts` (NDJSON split across chunks), `storage.ts` and page-level renders with the `EChart` mock and observer stubs (T2, T8, T9); table columns sort by the formatted text instead of the number; `stat` shows only the first series; the chart option changes twice on first draw (`firstDraw` flips). Then T0 and the live checks V3 to V9.

### 16.3 Second check: Cursor's T8/T9 round (Claude Code, 2026-12-11)

I re-ran everything and read the new code and tests.

| Claim | Result |
|---|---|
| `pnpm vitest run` 163 pass, 2 fail (`HeatmapLowReadCounts`) | True |
| `pnpm build` passes | True |
| 0 type errors in dashboards files | True (213 elsewhere, unchanged) |
| View data, Filter by every series, numeric table sort, "+N more series", `generate()` outcome | Present and read; behaviour as described |

**Defects found and fixed by Claude Code**

1. **Second filter lost the original selection** (`panelFrame.tsx` `applyClickFilter`): filtering twice saved the first
   filter as "previous", so closing the tag restored the wrong values. Now the original selection is kept while a
   filter on the same variable is active.
2. **View data could pair a series name with the wrong value** when a panel had more than 50 series (it used the
   sorted chart metadata with unsorted data). Names now come from the data itself.
3. **Weak tests:** the example test passed as soon as the panel cards existed, before any data drew, and the filter
   test never checked that closing the tag restored the selection (Cursor said so). The example test now also waits for
   all skeletons to go and checks that no panel is in the error state; the filter test checks the selected DataNodes
   after each step and covers two filters in a row. With defect 1 put back, the filter test fails; with the fix it passes.

**Notes, not changed**

- `node-shims.d.ts` (minimal `fs`, `path`, `url` types so `tsc` works without `@types/node`) was not asked for. It is
  test-only and harmless; remove it if `@types/node` is ever installed.
- The example directory is reached with a 9-level `../` path from the test file. It breaks if the test moves.
- `GenerateOutcome` is returned by `generate()` but `dashboards.tsx` still uses its own `gotResult` flag. Same behaviour.
- Not covered by tests (by decision): `storage.ts`, empty/stale/too-many-series panel states, off-screen panels not
  querying. These are checked live in T10.

**Next:** T0 (freon traffic, then the user looks at the 4 examples on the page) and T10 (live checks V3 to V9).

### 16.4 First live run: HTTP 502 on every panel (Claude Code, 2026-12-11)

The user opened the page on Recon (port 9888) and nearly every panel showed "HTTP 502" with no reason.

**Two causes, in this order**

1. **Recon had no Prometheus address.** It had been recreated from `docker-compose.yaml` alone, so `monitoring.conf`
   (which sets `ozone.recon.prometheus.http.endpoint`) was not loaded. Fixed by recreating only the Recon container with
   `COMPOSE_FILE=docker-compose.yaml:monitoring.yaml:short-circuit.yaml`. **Always start the cluster with all three
   files**, or Recon loses Prometheus again after a restart. (OM, SCM and the DataNodes were also created without
   `monitoring.conf`; they lack the RocksDB statistics and RPC percentile settings. Not changed yet.)
2. **Recon's metrics proxy broke most queries.** `MetricsProxyEndpoint` forwarded `uriInfo.getRequestUri().getQuery()`,
   which is the *decoded* query string. A browser sends a space as `%20` and `+` as `%2B`; the proxy turned them into a
   raw space and a `+`, and Prometheus then answered "400 Bad Request" (raw space) or a parse error (`+` read as a
   space). Replaying the 100 queries of the 4 examples as the page encodes them: **86 of 100 failed**. Hand-written test
   queries passed only because curl encodes spaces as `+`, which this bug happens to leave alone.

**Fix (the one Java change in Phase 4):** `getRawQuery()` in `MetricsProxyEndpoint.java:72`; the three existing tests in
`TestEndpoints` now stub `getRawQuery()`, and `testGetMetricsResponse` also checks that a query with `%20` and `%2B`
reaches `makeHttpCall` still encoded. Result: `TestEndpoints#testGetMetricsResponse*` 3 of 3 pass; replay of the same
100 queries through the running Recon: **100 of 100 succeed, none empty**, and `sum(up) + sum(up)` works.

**How it was deployed to the running cluster (no full rebuild):** compiled the module, patched only
`MetricsProxyEndpoint.class` into `share/ozone/lib/ozone-recon-2.3.0-SNAPSHOT.jar` (backup of the original in
`/tmp/ozone-recon-2.3.0-SNAPSHOT.jar.bak`), restarted the Recon container. The first restart failed with
`ClassNotFoundException: ReconServer` although the jar was intact (511 entries, integrity check passed); a second
`docker compose start recon` worked. A normal Maven build of the dist folder includes the fix.

**Lesson for the checks:** tests that hand-write queries with `curl --data-urlencode` hide encoding bugs. Replay the
real example definitions through the real proxy with the page's own encoding (V3 in section 11).

### 16.5 First end-to-end test with real traffic, and the polish round (Claude Code, 2026-12-11)

**Live test (read path, PR HDDS-18024 scenario).** After the cluster was rebuilt with `short-circuit.yaml` (3 DataNodes,
numbered 1, 2, 4), one 10 MB key was written and read 100 times each from `om1` (gRPC) and from inside `datanode-1` and
`datanode-2`. Prometheus counters: gRPC read raised `num_get_block` (+101) and `num_read_chunk` (+303) on datanode-2 only;
each in-DataNode read raised `num_get_block` and `num_local_get_block` (+101 each) with `num_read_chunk` flat. The page
(request typed on the page, dashboard generated by the agent, no hand edits) showed the same: for the last hour 205 / 509 /
914 / 40.2 % against Prometheus 203 / 507 / 912 / 40.0 %. **The chain request -> agent -> definition -> Recon drawing is proven.**

Findings from that run (not defects in the page): writes had failed earlier because Docker's disk was 97 % full (about 3 GB
reserved for open containers on each DataNode, 4.1 GB free, 1 GB needed per new container); the DataNodes had been created
without `short-circuit.yaml` (no short-circuit settings), which hid all short-circuit reads until they were recreated.

**Polish round (Cursor, verified by Claude Code):** axis ticks distinct (up to 2 decimals, trimmed), short time units
(`0 ms`, `1.5 ms`, `500 µs`), threshold rule formatted with the unit (`≥ 10%`), equal stat card heights (rule line always
reserved), filter label no longer "instance": the SDK now sets the display label from `title` or the capitalised variable
name (the old code reused the Prometheus label name), plus a toolbar fallback for older saved dashboards, and one line in
`designer.md` about units in descriptions. Checks re-run by Claude Code: `pnpm vitest run` 173 pass, 2 known heatmap
failures; `pnpm build` ok; 0 type errors in dashboards files; `uv run pytest -q` 38 pass. Probe of the new formatter on
realistic tick sets gave distinct labels for ms, ns, Bps, ops, percentunit and short.

**Notes, not changed:** `formatShort` has a redundant `if (abs >= 10)` branch with the same result; item 4 (equal
card heights) has no automated test, it needs a look in the browser; `percent` is not covered by the tick test.

**Deployed for the user:** agent image rebuilt and restarted (new SDK and prompt); the fresh UI build was patched into
`share/ozone/lib/ozone-recon-2.3.0-SNAPSHOT.jar` (original saved as `/tmp/ozone-recon-before-ui-patch.jar`; web files live
under `webapps/recon/` and `webapps/static/` in the jar) with Recon stopped during the change. A normal Maven build of the
dist folder gives the same result.

