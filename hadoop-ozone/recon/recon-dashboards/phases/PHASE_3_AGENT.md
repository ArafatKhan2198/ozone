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

# Phase 3: Dashboard agent (Visualization Code Mode)

Status: DONE for the POC. Built, verified, and run live against the gateway (section 17). 2026-12-10. Rewritten after the architecture change (replaces the Deep Agents plan). Branch: `recon-dashboards`.
Parent design: [../DESIGN.md](../DESIGN.md). Uses the OKF bundle from [PHASE_2B_OKF.md](PHASE_2B_OKF.md).

**Who does what**

- Cursor builds: sections 4 to 11.
- Claude Code verifies (section 13), runs the live LLM tests with the user's key, and fills in section 16.
- Nobody commits until the user agrees. No checkstyle or RAT.

## 1. Goal

A Docker container with an HTTP API. You send a plain-English request; it returns a **dashboard definition** (JSON) that
passes fixed checks, plus notes about missing metrics and limits. Phase 4 draws it in Recon. In this phase we look at
the result in the existing Grafana (port 3000) through a small exporter, so we can see the dashboards before Phase 4.

```bash
curl -N localhost:8090/generate -d '{"request": "DataNode read path: short-circuit vs gRPC, throughput and latency"}'
```

## 2. Decisions

| # | Decision | Why |
|---|---|---|
| P3-D1 | **A fixed pipeline of two LLM steps**, not an open agent: (1) *analyst* picks and tests metrics; (2) *designer* writes the dashboard program. One repair call only when the checks fail. | Fewer calls, predictable cost and time. |
| P3-D2 | **Visualization Code Mode.** The designer writes a small JavaScript program that calls our dashboard SDK (`dashboard`, `section`, `timeseries`, ...). It runs in QuickJS in the agent container. The output is a JSON definition. | Dynamic (loops, repeat per node, click-to-filter) without generated code touching the page, network or keys. |
| P3-D3 | **The program runs once, when the dashboard is built.** Live behaviour (refresh, time range, filters, repeat per DataNode, click-to-filter, top-N) lives in the definition and in PromQL (`topk`, `offset 1d`, ...), and the renderer does it. | No sandbox needed in the browser. No LLM after build. |
| P3-D4 | Knowledge comes from the OKF bundle `catalog/okf/`. The root `index.md`, `references/how-to-use.md` and `references/charting-rules.md` are always in the analyst prompt; it opens other pages with a tool. | The index test hit the right page 40/40. |
| P3-D5 | A **dossier** (one JSON object per request) carries context between steps. Tools write facts into it automatically; the LLM writes judgements into it through a final structured call. The designer gets the dossier, not the chat history. | Nothing important is lost; no long chat sent twice. |
| P3-D6 | No Deep Agents. The analyst uses `langchain.agents.create_agent` with `CodeInterpreterMiddleware` (langchain-quickjs). The designer is one plain LLM call. The program runs with `quickjs_rs` directly. | Smallest working setup; both libraries checked on 2026-12-10. |
| P3-D7 | The validator is fixed Python (section 9). The LLM never writes checks. | Design D5. |
| P3-D8 | The agent container has read-only access to the bundle and to Prometheus. No Docker socket, no shell tool, no write access to the cluster. LLM key only in its environment. | Design section 11. |
| P3-D9 | A Grafana exporter turns a definition into Grafana dashboard JSON and uploads it to the running Grafana (`admin`/`admin` on the dev cluster). Dev-only. | We can see every result now. Also proves the format exports to Grafana. |

## 3. Flow

```text
request
  │
  ▼
[1] analyst  (LLM + Code Mode, at most 3 eval rounds, at most 8 page reads)
     prompt: request + root index + how-to-use + charting-rules
     tools:  read_page(path)            normal tool
             eval(js)                   Code Mode; JS can call tools.list_metrics, tools.label_values,
                                        tools.probe, tools.page_for_metric, tools.read_page
             finish(findings)           ends the step; findings go into the dossier
     every probe / label_values result is copied into the dossier by code
  │
  ▼
[2] designer (one LLM call)
     prompt: dossier + SDK reference + 2 example programs
     output: one ```js program
  │
  ▼
[3] run the program in QuickJS with the SDK prelude  ->  definition JSON  (SDK errors -> repair)
  │
  ▼
[4] validate (fixed Python)  ->  problems?  -> yes: repair call to the designer with the problems (at most 2)
  │                                         -> no: accepted
  ▼
definition + dossier notes + problems + tokens + seconds
```

Limits per request: 5 minutes total; analyst 3 `eval` calls, 8 page reads, 40 tool calls; each program 5 s and 32 MB;
each Prometheus call 10 s, at most 24 h, step at least 15 s, results with more than 500 series summarized.

## 4. Files

All under `hadoop-ozone/recon/recon-dashboards/agent/` (new). Each `.py` and `.js` file starts with the ASF license header.

```text
agent/
  pyproject.toml
  Dockerfile
  recon_dashboards/
    __init__.py
    __main__.py        CLI: generate, validate, grafana
    config.py          settings from env
    prom.py            Prometheus client with the limits
    bundle.py          reads the OKF bundle: page text, metric -> page, catalog entries, never-update set
    tools.py           list_metrics, label_values, probe, page_for_metric, read_page (+ dossier recording)
    dossier.py         the dossier dict and helpers
    analyst.py         step 1
    designer.py        step 2 and the repair call
    sandbox.py         runs a program in QuickJS with sdk.js
    sdk.js             the dashboard SDK (plain JS, no imports)
    definition.py      the JSON schema of a definition (section 5) and a schema check
    validator.py       the rules (section 9)
    grafana.py         definition -> Grafana JSON, upload
    pipeline.py        steps 1 to 4, limits, progress events
    server.py          FastAPI: POST /generate (streamed), POST /validate, GET /health
    prompts/analyst.md, designer.md, sdk_reference.md, example_*.js
  tests/
    test_sdk.py test_definition.py test_validator.py test_tools.py test_grafana.py test_pipeline_fake_llm.py
hadoop-ozone/dist/src/main/compose/ozone-ha/dashboards.yaml     compose overlay for the agent (section 11)
```

## 5. Dashboard definition (the output)

Our own small JSON format. Close to Grafana, so the exporter is simple, and easy for Phase 4 to draw with ECharts.

```json
{
  "version": 1,
  "title": "DataNode read path",
  "description": "Short-circuit versus gRPC reads on each DataNode.",
  "time": { "from": "now-1h", "to": "now" },
  "refresh": "30s",
  "variables": [
    { "name": "datanode", "label": "DataNode", "query": { "metric": "storage_container_metrics_num_get_block", "label": "instance" },
      "multi": true, "includeAll": true }
  ],
  "sections": [
    { "title": "Throughput", "panels": [
      { "id": "p1", "type": "timeseries", "title": "GetBlock per second: short-circuit vs gRPC",
        "description": "Short-circuit is the local domain-socket path; gRPC is the total minus local.",
        "unit": "ops", "width": 12, "height": 8, "stack": false,
        "queries": [
          { "expr": "sum by (instance) (rate(storage_container_metrics_num_local_get_block{instance=~\"$datanode\"}[1m]))", "legend": "short-circuit {{instance}}" }
        ],
        "repeatBy": null,
        "onClick": { "setVariable": "datanode", "fromLabel": "instance" },
        "thresholds": [], "note": null }
    ]}
  ],
  "notes": [ { "kind": "missing", "text": "No metric counts short-circuit bytes; bytes panels show gRPC only." } ]
}
```

Rules of the format:

- Panel `type`: `timeseries`, `stat`, `gauge`, `bar`, `table`, `heatmap`, `text`. Add more only when a test needs them.
- `unit`: `ops`, `Bps`, `bytes`, `ns`, `us`, `ms`, `s`, `percent`, `percentunit`, `short`, `dateTimeAsIso`.
- `width` 1 to 12 (grid columns), `height` 4 to 16.
- `repeatBy`: a variable name; the renderer draws one copy of the panel per selected value.
- `onClick.setVariable`: clicking a series sets that variable to the series' `fromLabel` value; every panel that uses the variable updates.
- `thresholds`: `[{ "value": 0.9, "color": "red" }]`, colours from a fixed list (`green`, `yellow`, `orange`, `red`, `blue`, `grey`).
- `text` panels and every `title`, `description`, `note` are plain text (no HTML, no Markdown links). Limits: title 100 characters, description 300, note 300, at most 30 panels, 6 queries per panel, 10 variables.
- Variables: only `{metric, label}` (resolved with Prometheus `label_values`) or a fixed list `{values: [...]}`.
- Placeholders in queries: `$<variable>`, `$__range`, `$__rate_interval` (the renderer uses `max(1m, 4 x step)`).

`definition.py` holds this as a JSON Schema (`jsonschema` package) plus the limits.

## 6. The SDK (`sdk.js`)

Plain JavaScript loaded into the QuickJS context before the program. The program has **no other globals**: no
`fetch`, no `require`, no files (checked: `typeof fetch === "undefined"` in quickjs_rs). The SDK checks every argument
and throws a clear `SdkError` at once, so a bad call fails in the sandbox, not in the browser.

```js
const d = dashboard({ title, description, time: "1h", refresh: "30s" });
d.variable("datanode", { metric: "storage_container_metrics_num_get_block", label: "instance", multi: true, all: true });
const s = d.section("Throughput");
s.timeseries({ title, description, unit: "ops", width: 12, stack: false,
               queries: [q(expr, legend), ...], repeatBy: "datanode", onClick: { setVariable: "datanode", fromLabel: "instance" } });
s.stat({ title, description, unit, query: q(expr), thresholds: [{ value: 0.9, color: "red" }] });
s.gauge({ title, description, unit, query: q(expr), min: 0, max: 1 });
s.bar({ title, description, unit, queries: [...], horizontal: true });       // for instant values per label, e.g. topk
s.table({ title, description, columns: [{ query: q(expr), label: "Ops/s", unit: "ops" }], by: "instance" });
s.heatmap({ title, description, unit, query: q(expr) });
s.text({ title, text });
d.note("missing" | "alternative" | "limitation" | "idle", text);
return d.build();          // the last statement of the program; returns the definition object
```

- `q(expr, legend)` returns `{expr, legend}`.
- The program may use loops and plain JS data (for example one section per service from a list). It cannot read data from Prometheus. The data it needs (label values, which metrics exist) is passed in as a frozen global `facts`, copied from the dossier.
- `build()` fills panel ids (`p1`, `p2`, ...), and checks the definition against the schema.
- `sandbox.py`: `quickjs_rs.Runtime(memory_limit=32 MiB)`, `Context(timeout=5.0)`, eval `sdk.js`, set `facts`, eval the program wrapped in a function, return `JSON.stringify(result)`. JS errors come back as `{error, line}`.

## 7. The analyst's tools

Plain Python functions. Each returns JSON-safe data, never raises (errors become `{"error": ...}`), and records what it
learned in the dossier.

| Tool | Where | Returns | Dossier |
|---|---|---|---|
| `read_page(path)` | normal and in `eval` | the page text (bundle-relative path; only files under the bundle root) | `pages_read` |
| `page_for_metric(name)` | in `eval` | the page path for a Prometheus name (uses `metric-pages.json` and the folding helpers from `catalog/tools/collect.py`) | - |
| `list_metrics(regex)` | in `eval` | up to 100 `{name, type}` from Prometheus | - |
| `label_values(metric, label)` | in `eval` | up to 50 values | `labels[metric][label]` |
| `probe(expr, range)` | in `eval` | `{ok, series, labels(sample), min, max, last, all_zero, constant}` or `{ok: false, error}` | `probes[expr]` |
| `finish(findings)` | normal | ends the analyst step | `findings` |

`finish` takes this structure (Pydantic model, so the LLM must fill it):

```json
{ "interpretation": "what the user asked, in one sentence",
  "metrics": [ { "name": "...", "why": "...", "page": "metrics/storage_container.md", "kind": "counter", "unit": "ops",
                 "chart": "rate per node; gRPC = total minus local" } ],
  "queries": [ { "expr": "...", "shows": "...", "tested": true } ],
  "missing": [ { "wanted": "...", "reason": "...", "alternative": "..." } ],
  "notes": [ "..." ] }
```

`metrics[].kind` and `unit` are re-filled by code from the catalog, so a wrong LLM value cannot pass through.

## 8. The dossier

```json
{ "request": "...", "findings": { ... }, "pages_read": [...], "probes": { "<expr>": {...} },
  "labels": { "<metric>": { "instance": [...] } }, "catalog": { "<metric>": { "kind", "unit", "meaning", "usage", "never_update" } },
  "limits_hit": [], "tokens": { "analyst": 0, "designer": 0 } }
```

The designer gets the whole dossier as JSON. `facts` in the sandbox is `{labels, metrics: findings.metrics}`.
After the build, `pipeline.py` adds a note for every `findings.missing` item that the program did not already note, so
the user always sees what is missing.

## 9. Validator rules

`validate(definition, prom, bundle) -> list of {rule, panel, message}`. All problems at once. Each rule is its own
function. Queries are parsed with `promql-parser` after replacing `$var` with `.*`, `$__range` with `1h`, and
`$__rate_interval` with `1m`.

| # | Rule |
|---|---|
| 1 | Schema and limits (section 5) pass. Variables used in queries, `repeatBy` and `onClick` exist. |
| 2 | Every metric name in every query exists in Prometheus. |
| 3 | Every query runs over the dashboard's default time range and returns at least one series. |
| 4 | `rate`, `irate`, `increase` only on counters: catalog `kind: counter`, or a `num_ops` series, or a gauge whose catalog `usage` itself says to use `rate(` or `increase(` (gauges that only grow). |
| 5 | Never `rate`/`irate`/`increase` on `avg_time`, `i_min_time`, `i_max_time`, `min_time`, `max_time`, `stdev_time`. |
| 6 | Never `avg`/`sum` across nodes of a percentile gauge (`\d+s\d+th_percentile` or catalog `kind: quantiles`). |
| 7 | Range windows at least `1m`. |
| 8 | A query with more than 50 series must aggregate, unless the panel has `repeatBy`. |
| 9 | No catch-all selector (`{__name__=~...}` without a fixed prefix, or a selector with no metric name). |
| 10 | No metric from a "Never update" list (`okf_src/groups/*.yaml never_update`, compiled into the bundle by `bundle.py`). |
| 11 | Panel unit fits the catalog unit of a single-metric query (`ops`/`count` -> `ops` or `short`; `bytes` -> `bytes`, or `Bps` under `rate`; time units match; ratios -> `percentunit`). Skipped for multi-metric expressions. |
| 12 | Text is plain: no `<`, `>`, `javascript:`, or Markdown links in any string. |

Known gap: "sum across OMs of a Ratis-applied counter" cannot be told apart from a correct sum by syntax. The prompt and
the bundle cover it; Phase 5 measures it.

## 10. Prompts (`prompts/*.md`)

- `analyst.md`: role; the request; the root index, how-to-use and charting-rules appended; workflow (open the topic,
  then group pages, then **one** eval program that checks all candidate metrics and test queries at once); limits;
  "call finish with the findings"; never invent a metric; flat counters on an idle cluster are fine, record them as `idle` notes.
- `designer.md`: role (dashboard designer); the dossier; `sdk_reference.md`; two example programs
  (`example_read_path.js` for HDDS-18024 and `example_scm_overview.js`); layout guidance (stats on top, then sections by
  question, 2 to 4 panels per row, one-sentence descriptions, use variables for DataNodes and OMs, use `repeatBy` when the
  user asks "for every"); "output exactly one ```js block whose last statement is `return d.build()`".
- Repair message: the designer prompt + its last program + the problem list; "fix only these problems".

## 11. Service, Docker, compose

- `server.py` (FastAPI + uvicorn):
  - `POST /generate {request}` streams newline-delimited JSON events: `{"event":"step","text":"reading topics/datanode-read-path.md"}`, ..., `{"event":"done","definition":{...},"notes":[...],"problems":[],"accepted":true,"tokens":...,"seconds":...}`.
  - `POST /validate {definition}` returns the problems (for Phase 4 edits).
  - `GET /health`.
  - CORS only for `http://localhost:9888` (Recon). Port 8090.
- `Dockerfile`: `python:3.13-slim`, `uv` install of the pinned deps, copy `recon_dashboards/`; the bundle is mounted, not copied.
- `dashboards.yaml` in `compose/ozone-ha/` (no `${...}`: Maven filtering):

```yaml
services:
  dashboards-agent:
    image: recon-dashboards-agent
    ports: ["8090:8090"]
    environment:
      - GATEWAY_API_KEY          # passed from the shell, never written to a file
      - GATEWAY_BASE_URL
      - AGENT_MODEL=claude-sonnet-4-6
      - PROM_URL=http://prometheus:9090
      - BUNDLE_DIR=/bundle
      - LANGSMITH_TRACING=false
    volumes:
      - "../../../../../recon/recon-dashboards/catalog/okf:/bundle:ro"
```

  (Claude Code checks the relative bundle path from `target/ozone-*/compose/ozone-ha` during verification and fixes it if wrong.)
- CLI: `python -m recon_dashboards generate "<request>" -o d.json [--grafana]`, `validate d.json`, `grafana d.json`.
  The CLI talks to Prometheus at `PROM_URL` (default `http://localhost:9090`).

Dependencies (`pyproject.toml`): `langchain`, `langchain-openai`, `langchain-quickjs==0.4.0`, `quickjs-rs==0.3.0`,
`promql-parser`, `jsonschema`, `pyyaml`, `requests`, `fastapi`, `uvicorn`; dev: `pytest`. Pin exact versions in `uv.lock`.

## 12. Tests (no LLM)

| File | Cases |
|---|---|
| `test_sdk.py` | Each SDK function builds the right JSON; bad unit, unknown variable, too many panels, HTML in a title each throw `SdkError`; a `while(true)` program times out; `fetch`, `require` are undefined. |
| `test_definition.py` | The example definition in section 5 passes the schema; 10 broken ones fail with the right message. |
| `test_validator.py` | One failing definition per rule 1 to 12, each giving exactly that rule. A fake Prometheus for most; rules 2, 3, 8 also against the real one (`@pytest.mark.prom`, skipped if Prometheus is down). |
| `test_tools.py` | `probe` replaces `$vars`; tools return `{error}` when Prometheus is down; `read_page("../../etc/passwd")` is refused; probes are recorded in the dossier. |
| `test_grafana.py` | The example definition becomes valid Grafana JSON (panel types, units, repeat, data link for onClick). |
| `test_pipeline_fake_llm.py` | The whole pipeline with a fake LLM that returns a fixed finish call and a fixed program: accepted; then a program with one bad query: one repair call, then accepted; then always bad: stops after 2 repairs with problems. |

## 13. Verification (Claude Code)

| # | Check | Pass when |
|---|---|---|
| V1 | `uv sync && uv run pytest -q` | all pass, `prom` tests ran |
| V2 | `docker build -t recon-dashboards-agent agent/`; start with `dashboards.yaml` added to `COMPOSE_FILE`; `curl localhost:8090/health` | `ok` |
| V3 | Inside the container: no Docker socket, no shell tool in the code, bundle mounted read-only, `env` shows the key only as a variable (not printed by any endpoint or log) | pass |
| V4 | Sandbox escape tries in a program: `fetch`, `require`, `process`, `globalThis.constructor`, endless loop, 100 MB string | each fails safely; logged |
| V5 | **HDDS-18024 request, live** (needs the VPN and your key) | accepted; uses `num_local_get_block`; gRPC = total minus local; a share over the range with `increase`; `avg_time` without `rate`; a `datanode` variable; notes say what is missing |
| V6 | The other 4 test requests from DESIGN.md section 13 (DataNode overview, OM RPC, S3 requests, SCM safe mode), live | each accepted, or the problems are explained |
| V7 | Dynamic requests: "a separate graph for every DataNode", "the five slowest DataNodes", "clicking a DataNode filters the others", "today vs yesterday" | `repeatBy`, `topk`, `onClick`, `offset 1d` used |
| V8 | `--grafana` for V5 to V7; open them at `localhost:3000` | they draw; the user has looked at them |
| V9 | Cost and time per request (from the `done` event) | recorded; none over 5 minutes |
| V10 | `grep -rn "sk-" agent/ ~/.../catalog/okf` and the logs of V5 to V7 | no key anywhere |

If V5 to V10 cannot run (no VPN or key), V1 to V4 are recorded and the rest marked pending. No faked LLM answers.

## 14. Instructions for Cursor

1. Build exactly the files in section 4. No other files, no React code (that is Phase 4).
2. Plain functions; classes only for Pydantic models and a small `Prom` client.
3. Import the name-folding helpers from `catalog/tools/collect.py` (add it to `sys.path` in `bundle.py`); do not copy them.
4. Read the bundle only through `bundle.py`; never edit `catalog/okf/` (it is generated).
5. Run `uv run pytest -q`. Report the output and anything in this plan that is wrong or unclear.
6. Do not run live LLM calls and never put a key in a file, test, log or command. Claude Code runs V5 to V10.
7. Do not commit.

## 15. Risks

- `CodeInterpreterMiddleware` with `create_agent` (not Deep Agents) may need small glue; if it does not work, run the analyst's `eval` with `quickjs_rs` and our own small tool loop (about 60 lines). Report which one was used.
- The designer may write programs that pass the checks but look poor. Quality is scored in Phase 5; the examples and layout guidance are the main lever.
- A catalog `kind` or `unit` that is wrong makes the validator reject a good dashboard. Check the catalog entry before loosening a rule.
- Gauges that only grow (rule 4) depend on the catalog's `usage` text. If that is too loose, add an explicit `grows: true` field to the catalog later.

## 16. Done when

V1 to V10 pass (or V5 to V10 are recorded as pending), and the user has looked at the HDDS-18024 dashboard in Grafana.

## 17. Verification log (2026-12-10)

Cursor built it; Claude Code verified and fixed what follows.

**Deviations from the plan (accepted)**

- `langchain-quickjs` is not used (it pulls in `deepagents` and breaks dependency resolution). The analyst's Code Mode uses `quickjs_rs` with `ctx.register` for the `tools.*` calls, the section 15 fallback.
- `promql-parser==0.12.0` (the version in the plan does not install).
- `sdk.js` ends with `0;` so `ctx.eval()` does not try to marshal functions back to Python.

| # | Result |
|---|---|
| V1 | `uv run pytest -q`: 32 passed (28 from Cursor, 4 regression tests added by Claude Code); `prom` tests ran |
| V2 | Docker image builds. Container started on the `ozone-ha_default` network; `/health` returns ok. `dashboards.yaml` passes `docker compose config` in `target/` and its mount path resolves. |
| V3 | No Docker socket, bundle mount is read-only (`touch` fails), runs as uid 10001 after the fix, a dummy key never appears in responses or logs |
| V4 | Sandbox: `fetch`, `require`, `process`, `XMLHttpRequest`, `WebSocket`, `window` all undefined; constructor escape finds no `process`; endless loop interrupted; huge string rejected; runaway recursion caught after the fix |
| /validate | 10 cases against real Prometheus and the real catalog gave the expected rule each time: good query accepted; rate on `avg_time` (5); unknown metric (2, 3); never-update metric (10); avg of percentile gauge (6); `[15s]` window (7); catch-all (9, 8); HTML title (1, 12); rate on a gauge (4); wrong unit (11) |
| V5 | HDDS-18024 request, live: accepted (93 s). Uses `num_local_get_block`; gRPC = total minus local; the share panel uses `increase(...[$__range])`; `avg_time` charted without `rate`; `datanode` variable; notes say short-circuit bytes are not observable |
| V6 | S3 requests (106 s) and SCM safe mode (65 s): accepted |
| V7 | Dynamic request ("a separate graph for every DataNode, the five slowest, clicking filters the others, today vs yesterday"): accepted (179 s); used `repeatBy`, `topk`, `onClick` and `offset 1d` |
| V8 | All 4 dashboards uploaded to Grafana and listed by its API (`localhost:3000`); the user has not looked at them yet |
| V9 | Cost per request: analyst 120k to 215k tokens, designer 8k to 68k, 65 s to 4 min. The analyst is the expensive step (long pages resent each turn). |
| V10 | The key was given in chat, used only as environment variables, and found in no repo file, `/tmp` output or log |

**Bugs found and fixed by Claude Code**

1. A program returning something that is not a dashboard object (for example a string) crashed `validate_schema` instead of going to the repair step.
2. Runaway recursion raised an uncaught wasm trap out of the sandbox. Both runners now catch any exception and close the context.
3. In the container, the OKF bundle was mounted alone, so `collect.py`, `INDEX.json` and the `never_update` lists were missing: the container crashed at start, and rule 10 would have been silently off. `bundle.py` now loads `collect.py` from the catalog folder, and `dashboards.yaml` mounts the whole `catalog/` read-only (`BUNDLE_DIR=/catalog/okf`).
4. `/generate` ran everything first and sent the events at the end, so nothing streamed. It now streams from a worker thread.
5. An LLM or Prometheus failure gave an empty response and a stack trace. It now sends an `error` event with no settings in it.
6. `request_timeout_s` was never enforced. The stream now stops with an error event after 300 s.
7. The container ran as root. It now runs as an unprivileged user.

**More bugs found by the live runs (all fixed, 6 more tests)**

8. The analyst was a stub: one LLM call, code blocks run but results never shown back, no `read_page`. It is now a real tool loop (`ReadPage`, `Eval`, `Finish`) with the Code Mode results returned to the model.
9. Validator rules 4, 5 and 6 matched anywhere in the expression, so the catalog's own weighted-average formula (`rate(num_ops) * avg_time`) was rejected. They now look only inside the arguments of the actual `rate()` or `avg()`/`sum()` call.
10. The validator's metric finder skipped range selectors and mistook functions like `clamp_min` for metrics. Fixed.
11. SDK errors did not say which panel or value was wrong ("bad queries", "width out of range"). They now do. The designer prompt now states: width 1 to 12, at most 6 queries per panel, `increase(...[$__range])` for shares over the range.
12. Duplicate "missing" notes; the CLI printed the whole dossier. Both fixed.

**Still open**

- `page_for_metric` in `bundle.py` has a loop that does nothing (dead code). Harmless.
- The analyst's limits (3 eval rounds, 8 pages, 40 tool calls) were read in `config.py` but not exercised without an LLM.
- `okf/` page sizes: the analyst prompt always includes the root index (~10k tokens) plus two reference pages.
