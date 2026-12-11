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

# Recon Dashboards: design (POC)

Status: rewritten 2026-12-11 to match what is built. Branch: `recon-dashboards`, created from `master`.
The page (section 7) is the product. Everything else exists to feed it.

## 1. Goal

A new **Dashboards** page in Recon. The user describes a dashboard in plain English, for example
"show DataNode read performance: short-circuit vs gRPC, throughput and latency".
An AI agent designs the dashboard once. Recon draws it and keeps it live: refresh, time range, filters.
No AI is involved after the build.

The page is native to Recon. It needs **Prometheus** (Recon already has a setting for it) and nothing else:
no other dashboard tool is installed, configured or called.

This is separate from the Recon chatbot. It shares no code, config or endpoints with it.

## 2. Scope of the POC

In scope:

- Metrics from Prometheus only.
- The `compose/ozone-ha` Docker cluster.
- Creating a dashboard from a request.
- Viewing it: refresh, time range, variable filters, click-to-filter, one panel per DataNode.
- Saving and loading dashboards as JSON (browser storage and files).

Out of scope for now:

- Cloudera Manager and secure clusters (Kerberos, TLS) on the agent path.
- Editing a dashboard by asking (planned next, see section 13).
- The agent running commands on the cluster, such as freon (planned later, see section 13).
- AI explanations of what the charts show.
- Sharing dashboards between users (storage on the Recon server).

## 3. How it works

```text
1. User types a request on the Recon "Dashboards" page.
2. The page sends it to the agent container.
3. The agent (two LLM steps, then fixed code):
     a. analyst  - reads the metric knowledge, runs small JavaScript programs that test metrics
                   in Prometheus (do they exist, which DataNodes report them, do they have data);
     b. designer - writes a JavaScript program against our dashboard SDK;
     c. the program runs once in a sandbox and produces a JSON definition;
     d. the validator (fixed code) checks it. If it finds problems, the designer fixes them (at most 2 times).
4. The agent returns the definition, notes about what is missing, and the problems left.
5. The page draws it with ECharts. From now on, refresh, time range and filters only
   query Prometheus through Recon. No AI is involved.
```

```text
Recon UI (Dashboards page)
   │ 1. POST /generate (progress streamed)        │ 5. charts: /api/v1/metrics/{query,query_range,series}
   ▼                                              ▼
agent container ──── tests metrics ────────► Recon metrics proxy ───► Prometheus ◄── scrapes OM, SCM,
(Python, LLM via the gateway)                 (already exists)                       DataNodes, S3G, Recon
```

## 4. Components

| Component | What it does | Where |
|---|---|---|
| Recon Dashboards page | Request box, progress, drawing, refresh, time range, filters, save/load, notes | `ozone-recon-web/src/v2/pages/dashboards/` |
| Agent container | Analyst, designer, sandbox, validator, HTTP API (port 8090) | `hadoop-ozone/recon/recon-dashboards/agent/` |
| Metric knowledge | What each Ozone metric means and how to chart it (OKF bundle) | `hadoop-ozone/recon/recon-dashboards/catalog/` |
| Sandbox | Runs the designer's program once in QuickJS: no network, no files, 5 s, 32 MB | Inside the agent process |
| Validator | Fixed Python code that checks every definition. Never written by the AI. | Agent container |
| Prometheus | Stores metric history and runs PromQL | `ozone-ha` compose overlay |
| Recon metrics proxy | Already exists (`MetricsProxyEndpoint`, `/api/v1/metrics/{api}`). Forwards the page's queries to Prometheus. | Recon |

## 5. Decisions

| # | Decision | Why |
|---|---|---|
| D1 | The AI designs the dashboard once. Charts run without AI. | Refreshing is free and results are predictable. |
| D2 | A fixed pipeline of two LLM steps (analyst, designer) and one repair call at most, not an open agent loop | Few calls, predictable cost and time. |
| D3 | "Visualization Code Mode": the designer writes a small program against our dashboard SDK (`dashboard`, `section`, `timeseries`, ...). It runs once, at build time, and returns the definition. | Loops, repeat per node and click filters are easy to express, and the AI never touches the page, the network or keys. |
| D4 | The analyst investigates with code too: one program can test many metrics in one turn | Fewer LLM turns |
| D5 | The validator is fixed code, never written by the AI | If the AI writes the checks, it can make its own dashboard pass. |
| D6 | The dashboard format is our own small JSON ("definition", section 6) | We control every field, limit and meaning, so the page and the validator can both rely on it. |
| D7 | The AI never writes chart options or HTML. Fixed TypeScript turns the definition into charts. All text is shown as plain text. | Generated chart code is unreliable and a cross-site-scripting risk. |
| D8 | The agent is read-only: it reads Prometheus and the knowledge files, nothing else | Nothing it does can change the cluster. |
| D9 | The agent is a Python container outside Ozone's Java code | Fast to build a POC. The knowledge, the format and the validator rules are plain files that can be reused later. |
| D10 | **The page is native and needs no new Recon backend API.** It queries Prometheus through the existing metrics proxy. | No new API and no extra service to deploy; it works wherever Recon already reaches Prometheus. One small fix to the existing proxy was needed (it decoded the query string, so spaces and `+` reached Prometheus broken; see the Phase 4 plan, section 16.4). |
| D11 | Knowledge is an OKF bundle (one page per metric group, a root index, topic pages) | A model reads a few small pages instead of 2,400 entries. The index test finds the right page for 40 of 40 questions. |
| D12 | Prometheus is the only required outside service | Recon already supports it (`ozone.recon.prometheus.http.endpoint`). |

## 6. Dashboard definition

One JSON object. The full format, limits and SDK are in [phases/PHASE_3_AGENT.md](phases/PHASE_3_AGENT.md) sections 5 and 6.

```json
{
  "version": 1,
  "title": "DataNode read path",
  "description": "Short-circuit versus gRPC reads on each DataNode.",
  "time": { "from": "now-1h", "to": "now" },
  "refresh": "30s",
  "variables": [
    { "name": "datanode", "label": "DataNode", "multi": true, "includeAll": true,
      "query": { "metric": "storage_container_metrics_num_get_block", "label": "instance" } }
  ],
  "sections": [
    { "title": "Throughput", "panels": [
      { "id": "p1", "type": "timeseries", "title": "GetBlock per second: short-circuit vs gRPC",
        "description": "Short-circuit is the local domain-socket path; gRPC is the total minus local.",
        "unit": "ops", "width": 12, "height": 8,
        "queries": [
          { "expr": "sum by (instance) (rate(storage_container_metrics_num_local_get_block{instance=~\"$datanode\"}[1m]))",
            "legend": "short-circuit {{instance}}" }
        ],
        "onClick": { "setVariable": "datanode", "fromLabel": "instance" } }
    ]}
  ],
  "notes": [ { "kind": "missing", "text": "No metric counts short-circuit bytes; bytes panels show gRPC only." } ]
}
```

Rules:

- Panel types: `timeseries`, `stat`, `gauge`, `bar`, `table`, `heatmap`, `text`.
- `width` is 1 to 12 grid columns; `height` is 4 to 16.
- Variables come from a metric and a label (`{metric, label}`) or a fixed list (`{values}`).
- `repeatBy` draws one copy of a panel per selected value of a variable. `onClick.setVariable` makes a click on a series filter every panel that uses the variable.
- Query placeholders: `$<variable>`, `$__range`, `$__rate_interval`.
- Units: `ops`, `Bps`, `bytes`, `ns`, `us`, `ms`, `s`, `percent`, `percentunit`, `short`, `dateTimeAsIso`.
- Limits: title 100 characters, description and note 300, at most 30 panels, 6 queries per panel, 10 variables.
- Titles, descriptions, notes and `text` panels are plain text. No HTML and no Markdown links.
- Notes have a kind: `missing`, `alternative`, `limitation` or `idle`. They tell the user what the agent could not do.

## 7. The Recon Dashboards page

This is the design of the page. The build plan (files, tasks, checks) is in
[phases/PHASE_4_RECON_PAGE.md](phases/PHASE_4_RECON_PAGE.md).

### 7.1 Purpose and place in Recon

Recon's current pages (Overview, Datanodes, Pipelines, Containers, Capacity) show the state of Ozone *now*, from Recon's
own database. The Dashboards page shows how metrics *change over time*, from Prometheus, and lets the user ask for a new
view instead of waiting for a developer to build one. The two do not overlap and do not link to each other in this POC.

The menu item "Dashboards" sits after "Heatmap". It shows when the agent answers its health check, like the chatbot
item. The route always works, so saved dashboards open even when the agent is down.

### 7.2 Design principles

1. **Answer first.** A dashboard opens on its numbers. The request box is a doorway, not the centre of the page.
2. **Honest about gaps.** What the agent could not build is shown (notes, validator problems), never hidden.
3. **Live and cheap.** Refresh, filters and time range never call the AI. The page asks Prometheus only for what is on
   screen, a few queries at a time.
4. **Plain text only.** Nothing the AI wrote is ever treated as markup.
5. **Never blocked by one panel.** A slow or failing panel shows its own state; the rest of the page keeps working.
6. **Keyboard and screen reader usable.** Every action has a keyboard path. Colour is never the only signal.
7. **Recon look.** antd cards, Recon's green (`#1DA57A`), the same spacing as the Overview page.

### 7.3 User journeys

| Journey | Steps |
|---|---|
| Ask | Type a request (or click an example) → progress shows analyst, designer, validate, repair → the dashboard opens |
| Explore | Pick a time range, a refresh interval, or DataNodes in the toolbar; click a line to filter every panel to that node; close the filter tag to go back |
| Understand gaps | Open **Notes**: what is missing, alternatives, limits, idle cluster, validator problems, tokens and seconds |
| Keep | **Save** to the browser, **Export** to a JSON file, **Import** a file; saved dashboards are listed on the library view |
| Recover | Agent down: saved dashboards still open. Prometheus down or not configured: one banner, charts show their last data |

### 7.4 Views

One view at a time:

```text
A. Library                                   B. Generating
┌──────────────────────────────────────┐     request text
│ Dashboards            [Import][Settings]    Steps: Analyst → Designer → Validate → Repair → Done
│ [ Describe a dashboard...  ][Generate]│     elapsed 0:42            [Cancel]
│ Try: [DataNode read path] [S3 requests]│    "Cancel stops the page only; the agent may
│ Saved dashboards                      │      keep running for up to 5 minutes."
│ ┌────────┐ ┌────────┐ ┌────────┐      │
│ │ title  │ │ title  │ │ title  │      │
│ │ 20 pan.│ │        │ │        │      │
│ │Open Exp│ │        │ │        │      │
│ └────────┘ └────────┘ └────────┘      │
└──────────────────────────────────────┘

C. Dashboard
┌──────────────────────────────────────────────────────────────────────────┐
│ ← Library   DataNode read path   [Accepted]       [Save] [Export] [Notes 3]│
│ description                                                              │
├─ toolbar (sticky) ───────────────────────────────────────────────────────┤
│ Time [Last 1 hour ▾]  Refresh [30s ▾] [⟳] updated 10:42:05               │
│ DataNode [All ▾]   filter: dn-2 ✕                Prometheus ● 11/11 up   │
├──────────────────────────────────────────────────────────────────────────┤
│ ▾ Overview        [stat][stat][stat][gauge]                              │
│ ▾ Throughput      [timeseries 12 wide]                                   │
│                   [timeseries 6][timeseries 6]                           │
└──────────────────────────────────────────────────────────────────────────┘
```

- Sections keep the definition's order, can collapse, and a collapsed section sends no queries.
- A result the validator did not accept still opens, with a badge "Not accepted, N problems".
- If any note is `missing`, a short banner above the first section says so and opens the notes.

### 7.5 Panels

| Type | Drawn as |
|---|---|
| `stat` | KPI card: big value with unit, small sparkline, left border and value colour from thresholds |
| `gauge` | ECharts gauge with threshold bands |
| `timeseries` | Line chart (area when stacked), one line per series, scrolling legend, axis tooltip |
| `bar` | Bars of current values, sorted, largest first (for "top 5") |
| `table` | One row per node, one column per query, sortable by number |
| `heatmap` | Time on x, one row per series, colour is the value |
| `text` | A paragraph |

A panel can show many queries (for example "short-circuit" and "gRPC" in one chart). The legend comes from each query's
own `legend` template.

Every panel has the same states:

| State | What the user sees |
|---|---|
| Loading | Skeleton at the panel's height, so the page does not jump |
| Refreshing | The old chart stays; a small spinner in the header |
| No data | "No data in this time range"; if the dashboard has an `idle` note, "The cluster may be idle" |
| Error | Prometheus's own error text and a Retry button |
| Stale | The last good chart plus a tag "Refresh failed at 10:43" |
| Too many series | The 50 largest, plus a tag "50 of 412 series. Narrow the filter." |

### 7.6 Interaction model

- **Time range** (15 minutes to 7 days) and **refresh** (off, 10 s, 30 s, 1 m, 5 m). A refresh is paused while the
  browser tab is hidden and runs once when it is shown again.
- **Variables** (for example DataNode) are filled from Prometheus series. Empty selection means "All".
- **`repeatBy`**: one copy of the panel per selected value, at most 24, then "+N more, narrow the filter".
- **Click-to-filter**: clicking a series sets the variable to that series' label. A tag shows the filter. Closing it
  restores the earlier selection. A panel menu offers the same action for keyboard users.
- **Only visible panels query**, at most 4 requests at once; identical queries from different panels share one request;
  a newer refresh cancels the older one.

### 7.7 Visual design

- **Look.** antd 4 cards and grid, Roboto, primary colour `#1DA57A`. The definition's 12 columns become antd's 24
  (`span = width × 2` on large screens, two columns on medium, one on small).
- **Status colours** (thresholds): green OK, yellow warning, orange degraded, red critical, blue info, grey no data.
  Each has a fill, a darker text colour (text contrast 5.2:1 or better on white), and an icon. A fill never carries
  meaning alone: stat and gauge panels also show the icon and the rule ("≥ 0.9").
- **Series colours:** a colour-blind-safe set (five colours that pass 3:1 contrast on white); from the sixth series on,
  colours repeat with dashed lines.
- **Motion.** Charts animate on the first draw only; refreshes update in place; cards fade in. With
  `prefers-reduced-motion`, nothing animates.
- **Dark mode.** No switch in the POC. All colours live in one place (Less variables and one TypeScript palette) and
  charts use one registered theme, so a dark theme is later a small change. Recon's antd version cannot switch themes at
  run time, so the antd parts need their own decision then.

### 7.8 Accessibility and performance

- WCAG 2.1 AA as the target. Everything works with the keyboard; every chart has a text description and a "View data"
  table; progress and errors are announced; focus moves to the dashboard title when it opens; panels stack in one column
  at 320 px or 200 % zoom.
- Performance on large clusters: the page loads as its own chunk; off-screen panels do not query; about 300 points per
  line; at most 50 series per panel and 24 repeated copies; no polling in a hidden tab. Targets: first charts within 2 s
  on `ozone-ha`; a refresh costs less than 200 ms of main-thread time.

### 7.9 Data and storage

- Chart data: `GET /api/v1/metrics/query_range`, `/query` and `/series` (the existing proxy, GET only). A Prometheus
  error comes back as HTTP 502 with Prometheus's message; the page shows that message.
- The agent: `GET /health`, `POST /generate` (a stream of `step` events, then `done` or `error`), `POST /validate`.
  The page keeps only the definition, notes, problems, accepted flag, tokens and seconds. The agent's URL defaults to
  the page's host on port 8090 and can be changed in Settings.
- Saved dashboards are kept in the browser (`localStorage`) and can be exported and imported as files.
- No new Recon backend API. One-line fix in the existing metrics proxy: it now forwards the query string exactly as received.

### 7.10 Not in this version

Editing by asking, saving on the Recon server and sharing, links from other Recon pages into a dashboard, a Recon-side
proxy for the agent (needed for secure clusters), a dark-mode switch, annotations and alerts.

## 8. The agent

The agent is a fixed pipeline. Details: [phases/PHASE_3_AGENT.md](phases/PHASE_3_AGENT.md).

1. **Analyst** (an LLM with tools): reads the root index and charting rules, opens the pages for the metrics it needs,
   and runs one or a few programs that test metrics in Prometheus. It ends with structured findings: what the user
   asked, the metrics chosen and why, tested queries, and what is missing. Facts that tools learned (series counts,
   label values, catalog kind and unit) are written to a **dossier** by code, not by the LLM.
2. **Designer** (one LLM call): gets the dossier and the SDK reference and writes the program.
3. **Sandbox**: runs the program once and returns the definition.
4. **Validator**: section 9. If it finds problems, the designer gets them and fixes only those (at most 2 times).

Model: `claude-sonnet-4-6` through the OpenAI-compatible gateway (needs the VPN). The key lives only in the agent
container's environment.

Tools the analyst's programs can call: `read_page(path)`, `page_for_metric(name)`, `list_metrics(regex)`,
`label_values(metric, label)`, `probe(expr, range)`. `finish(findings)` ends the step.

Limits: 5 minutes per request; 3 program runs, 8 page reads and 40 tool calls for the analyst; 5 seconds and 32 MB per
program. Each Prometheus call times out after 10 s, covers at most 24 h, uses a step of at least 15 s and returns a
summary when there are more than 500 series.

A flat counter does not mean a metric is broken: the cluster may be idle. So "the metric exists and has series" decides
whether a panel goes in. "The counter is not moving" only adds a note.

Measured on 2026-12-11 (four live requests, all accepted): 65 to 260 seconds; the analyst uses 120k to 215k tokens and
the designer 8k to 68k.

## 9. Validator rules

Fixed code. Every definition must pass all of these:

1. The schema and limits pass, and every variable used in a query, `repeatBy` or `onClick` exists.
2. Every metric name exists in Prometheus.
3. Every query runs over the default time range and returns at least one series.
4. `rate`, `irate` and `increase` are used only on counters.
5. `avg_time`, `min_time`, `max_time`, `stdev_time` metrics are never passed to `rate`. They are already averages.
6. Percentile gauges are never averaged or summed across nodes.
7. Range windows are at least `1m`.
8. A query that returns more than 50 series must aggregate, unless the panel has `repeatBy`.
9. No catch-all selector such as `{__name__=~".+"}`.
10. No metric from a "never update" list (metrics that are known to be dead or misleading).
11. The panel unit fits the metric's unit (checked for single-metric queries).
12. All text is plain: no `<`, `>`, `javascript:` or Markdown links.

Known gap: summing a Ratis-applied counter across OMs cannot be told from a correct sum by syntax. The knowledge pages
and the prompt cover it.

## 10. Metric knowledge

Prometheus gives metric names and types but no descriptions: Ozone's `PrometheusMetricsSink` writes only `# TYPE`
lines. Some meanings are not in the code either. For example, `numLocal<Type>` and `num<Type>` have the same text in
`ContainerMetrics.java`; nothing says "local" means short-circuit, or that it is part of the total.

How the knowledge was built (Phases 2 and 2b):

1. **Script:** take all metric names and types from Prometheus, fold run-time-built names into one entry each (9,094
   names became 2,411 metrics in 75 groups), and copy the descriptions written in the code.
2. **Sonnet subagents:** one per batch of metrics classes; each writes meaning, unit, relationships and usage notes.
3. **Review:** an independent Sonnet review of about 1,720 entries; about a quarter needed fixes. The 625 RocksDB
   entries are not yet reviewed and their pages are marked draft.
4. **OKF bundle:** a generated set of Markdown pages (one per metric group, topic pages for common questions, a root
   index and charting rules). Every example query in it was run against live data.

Example entry:

```yaml
storage_container_metrics_num_local_get_block:
  type: counter
  component: datanode
  unit: ops
  meaning: GetBlock calls served over the short-circuit (domain socket) path
  subset_of: storage_container_metrics_num_get_block
  usage: rate() or increase(); gRPC GetBlock = num_get_block - num_local_get_block
```

## 11. Cluster setup

New files in `hadoop-ozone/dist/src/main/compose/ozone-ha/`. The Maven build copies them into `target/`.

| File | What it does |
|---|---|
| `prometheus.yml` | Scrape targets with a `component` label: `om1..3:9874`, `scm1..3:9876`, DataNodes `:9882`, `s3g:19878`, `recon:9888` |
| `monitoring.yaml` | Adds Prometheus (port 9090), plus Ozone's standard monitoring services. The POC uses only Prometheus. |
| `monitoring.conf` | `OZONE-SITE.XML_ozone.recon.prometheus.http.endpoint=http://prometheus:9090` |
| `short-circuit.yaml` | Short-circuit reads on, needed for the read-path test |
| `dashboards.yaml` | Adds the agent container (port 8090). The LLM key comes from the shell environment, never from a file. |

Compose files must not contain `${...}`, because Maven filters them.

Build and run:

```bash
mvn -s ~/.m2/settings-cldr-updated.xml clean install -DskipTests -DskipShade
docker build -t recon-dashboards-agent hadoop-ozone/recon/recon-dashboards/agent
cd hadoop-ozone/dist/target/ozone-2.3.0-SNAPSHOT/compose/ozone-ha
export COMPOSE_FILE=docker-compose.yaml:monitoring.yaml:short-circuit.yaml:dashboards.yaml
export OZONE_REPLICATION_FACTOR=3 OZONE_SAFEMODE_MIN_DATANODES=3
export GATEWAY_API_KEY=...        # never write it to a file in the repo
docker compose up -d --scale datanode=3   # ozone-ha has no run.sh
```

Check: `http://localhost:9090/targets` shows every service as UP, then open `http://localhost:9888/#/Dashboards`.

Test traffic (by hand in v1), so rate-based panels have data:

1. Write keys with `ozone freon ockg`.
2. Read them with `ozone freon ocokr` from `om1`. This uses the gRPC path.
3. Read them again from `datanode-1`. This uses the short-circuit path.

## 12. Safety

- The agent only reads. It can query Prometheus and read the knowledge files, and nothing else.
- Generated programs run in QuickJS. They have no network, files, clock or keys; only our SDK and the facts passed in.
- The LLM key lives only in the agent container's environment.
- The existing chatbot key in `ozone-ha/docker-config` is loaded by every container. Move it to the `recon` service only.
- The agent container runs as a normal user, has no Docker socket and no shell tool.
- Data sent to the LLM is limited to metric names, label values (hostnames) and short summaries. That is acceptable on a dev cluster.
- LLM tracing stays off.
- The page shows every title, description and note as plain text, never as HTML.
- The browser talks to the agent directly in the POC, without Recon authentication. This is for dev clusters only.

## 13. Plan

Each phase has its own detailed plan in [phases/](phases/). Cursor builds each phase.
Claude Code writes the plan, verifies the result and records it in the phase file.

| Phase | Work | Done when | Status |
|---|---|---|---|
| P1 | Prometheus in `ozone-ha` (section 11, [plan](phases/PHASE_1_PROMETHEUS.md)) | All targets UP. Recon's `/api/v1/metrics/query` returns data. | Done |
| P2 | Metric catalog (section 10, [plan](phases/PHASE_2_CATALOG.md)) | Every Prometheus metric name has an entry. The DataNode family is reviewed. | Done (RocksDB unreviewed) |
| P2b | Metric catalog as an OKF bundle ([plan](phases/PHASE_2B_OKF.md)) | `okf.py check` and the OKF validator pass. The index test hits the right page for 90% of questions. | Done |
| P3 | Agent and validator (sections 8, 9, [plan](phases/PHASE_3_AGENT.md)) | From the command line, the read-path request produces a definition that passes the validator. | Done |
| P4 | **Recon Dashboards page** (section 7, [plan](phases/PHASE_4_RECON_PAGE.md)) | It draws the dashboard, refreshes it, changes the time range, filters by DataNode, and saves and loads JSON. | In progress |
| P5 | Tests (section 14) | Scores recorded. | Not started |

Later, in this order:

1. Edit a dashboard by asking ("split this by DataNode").
2. Let the agent generate test traffic with freon, only after the user approves each run.
3. AI explanations of what the charts show.
4. Dashboards stored on the Recon server, a Recon-side proxy for the agent, secure-cluster support.

## 14. Tests

Five requests, each with a reference to compare against. The references are the dashboard definition files that
already ship in the repo (under `hadoop-ozone/dist/src/main/compose/common/`). They are read as data, only
to see which metrics a human chose. Nothing runs them.

| Request | Reference file |
|---|---|
| DataNode read path: short-circuit vs gRPC, throughput, latency | the read-path dashboard in PR #12267 (HDDS-18024) |
| DataNode overview | `Ozone - DataNode Overview.json` |
| OM RPC overview | `Ozone - RPC Metrics.json` |
| S3 Gateway requests | `Ozone - S3 Dashboard.json` |
| SCM safemode | `Ozone - SCM Safemode.json` |

Score per dashboard:

- the share of queries that run and return data;
- whether all validator rules pass;
- the share of the reference's metrics that are covered;
- tokens used and time taken;
- **on the Recon page:** every panel draws, with and without traffic; refresh, time range, variable filter and
  click-to-filter work; the page meets the performance targets in section 7.8.

For the first request, it also has to:

- use `num_local_get_block`;
- compute gRPC as total minus local;
- use `increase()` for the share over the time range;
- plot `_avg_time` without `rate()`.

Retrieval is tested again with questions written in users' own words, not ours.

## 15. Open questions

1. Should the `ozone-ha` monitoring overlay go upstream as a separate change?
2. Should the menu item show only when the agent is up (as planned), or always?
3. Is browser storage plus JSON files enough for saving, or is storage on the Recon server needed now?
4. Should the browser keep calling the agent directly, or should a Recon proxy come in this phase?
5. Should the time range and filters go into the URL (shareable links)?
6. The cost of a dashboard (120k to 215k analyst tokens) is high. Is a cheaper analyst model worth trying?
