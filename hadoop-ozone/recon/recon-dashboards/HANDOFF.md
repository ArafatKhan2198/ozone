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

# Handoff: Recon natural-language dashboards (POC)

Written 2026-12-11 by Claude Code, for the next Claude Code session. Branch `recon-dashboards` (from `master`).
**Nothing is committed.** Everything below is untracked files in the working tree.

Read this file first. It points to the detailed documents; do not re-derive what is already written there.

## 0. Ten-line summary

1. Goal: a new **Recon "Dashboards" page**. The user types a dashboard request in plain English; an AI builds it; Recon draws it and keeps it live (refresh, time range, filters) with no AI after the build. It is **separate from the Recon chatbot** (no shared code, config or endpoints).
2. POC scope: Prometheus only, the `compose/ozone-ha` Docker cluster (3 OM, 3 SCM, 3 DataNodes, S3G, Recon), no Cloudera Manager.
3. Inspiration: HDDS-18024 / apache/ozone PR #12267 (Grafana short-circuit-read dashboard).
4. **Done and working:** Phase 1 (Prometheus + Grafana on ozone-ha), Phase 2 (metric catalog, 2,411 metrics), Phase 2b (the catalog as an OKF knowledge bundle), Phase 3 (dashboard agent container, run live: 4 of 4 requests accepted, uploaded to Grafana).
5. **Not started:** Phase 4 (the Recon React page that draws the definition), Phase 5 (formal tests and scoring), Grafana-dashboard catalog.
6. Architecture: a fixed pipeline, not an open agent. Analyst LLM (tool loop + Code Mode) -> designer LLM (writes a JS program against our dashboard SDK) -> QuickJS sandbox runs the program once -> JSON definition -> fixed Python validator (12 rules, up to 2 repair calls) -> trusted renderer draws it.
7. Workflow the user set: **Cursor builds, Claude Code plans, verifies and fills verification logs.** Claude Code also did the catalog work with Sonnet subagents.
8. The user wants **simple English** and short answers. Never run or request checkstyle or RAT for this work.
9. The user pasted an LLM gateway key in chat for the POC and will rotate it. **Never write it to any file.** Use environment variables only (section 7).
10. Next step the user was heading to: look at the 4 generated dashboards in Grafana (`localhost:3000`), then plan Phase 4.

## 1. Read these, in this order

| # | File | What it gives you |
|---|---|---|
| 1 | this file | orientation, state, gotchas, next steps |
| 2 | `DESIGN.md` | original design (sections 1 to 14). Parts are superseded; see section 3 below |
| 3 | `phases/PHASE_3_AGENT.md` | the agent: architecture, definition format (section 5), SDK (6), validator rules (9), verification log (17) |
| 4 | `phases/PHASE_2B_OKF.md` | the OKF bundle: layout, page formats, build and check, test results (section 12) |
| 5 | `phases/PHASE_2_CATALOG.md` | the metric catalog: how it was built and reviewed, results log (section 9) |
| 6 | `phases/PHASE_1_PROMETHEUS.md` | the compose overlay and its verification log |
| 7 | `catalog/okf_src/CATALOG_BUGS.md`, `catalog/okf_src/review_log/*.md` | known catalog errors and 164 logged review changes |
| 8 | memory: `~/.claude/projects/-Users-mohammad-khan-Desktop-ozone/memory/` | `project-recon-nl-dashboards.md` (running log), `feedback-no-checkstyle.md`, `reference-ozone-build-command.md`. (`project-recon-stress-test.md` is a different initiative.) |

`DESIGN.md` is out of date in places. Where it disagrees with `PHASE_3_AGENT.md`, the phase file wins: the design still describes Deep Agents, ECharts options never written by the AI, a Grafana-subset format and `agent/` Python with `create_deep_agent`.

## 2. How the user wants to work

- **Language:** simple English, short, points. The user said twice "too verbose, simple English". Lead with the answer.
- **Division of labour:** Cursor builds from a detailed per-phase plan (full file lists, commands, pass/fail checks). Claude Code writes the plan, verifies Cursor's output, fixes defects, runs the live LLM tests, and fills the verification log in the phase file. Plans should be written so Cursor can follow them exactly. When Cursor reports back, **verify independently**: in Phase 3 Cursor's work passed its own tests but had 12 real defects (section 6).
- **No checkstyle, no RAT**, not even as a suggestion (these are Python and docs outside Maven here).
- **No commits** unless the user asks. No destructive git. Plan said: when committing, commit the compose files only and keep `recon-dashboards/` docs, catalog and agent out of git until the user decides.
- **Don't get stuck:** the user twice asked "you seem stuck, verify". When that happens, re-verify state with commands and answer plainly. Long background batches can look like a hang; say what is running.
- **Subagents:** use Sonnet (`model: "sonnet"`), many in parallel, in background. The Agent tool has **no effort setting**. A process exit kills running background agents ("failed ... process exited") and leaves partial or no edits: **check for partial work, then rerun the whole batch**. This happened once (5 batches rerun, nothing lost).
- **Build command for Ozone Java:** `mvn -s ~/.m2/settings-cldr-updated.xml clean install -DskipTests -DskipShade`. Stop the docker cluster before `mvn clean` (it mounts `target/`). No Java code has been changed so far.

## 3. Architecture (final, as built)

```text
user request
   |
   v
[agent container, Python, port 8090]                                   [Recon, later: React page]
 1. analyst  (LLM + tool loop: ReadPage, Eval = Code Mode in QuickJS, Finish)
      reads OKF bundle pages, tests metrics and queries in Prometheus
      -> dossier (facts written by code, judgements by the LLM)
 2. designer (one LLM call): writes a JS program using the dashboard SDK
 3. sandbox  (quickjs_rs, no network/files, 5 s, 32 MB): runs the program once -> JSON definition
 4. validator (fixed Python, 12 rules) -> up to 2 repair calls to the designer
 5. definition + notes (missing metrics, alternatives, limits) + tokens + seconds
   |
   v
Grafana exporter (dev preview now)   /   Recon React+ECharts renderer (Phase 4: refresh, time range,
                                         variables, repeatBy, click-to-filter; queries via Recon's
                                         existing /api/v1/metrics proxy to Prometheus; no LLM)
```

Key decisions and why (all made with the user):

- **No open agent loop / no Deep Agents.** The user wanted few LLM calls and no complex workflows. (My first Phase 3 plan used Deep Agents; it was put on hold and rewritten.)
- **"Visualization Code Mode":** the LLM writes a *program against our SDK*, not page code. The user first wanted LLM-written frontend JS for maximum dynamism; ChatGPT's "Generative UI" notes (approaches A/B/C) and my analysis moved it to B. Program runs once at build time; live behaviour lives in the definition and in PromQL (`topk`, `offset 1d`, ...).
- **The AI never writes ECharts options or HTML.** Fixed React code draws the definition.
- **Knowledge = OKF bundle.** The user pointed to Google's Open Knowledge Format. Current spec is **v0.3** in `open-knowledge-format/open-knowledge-format` (commit `dfef2d1`); the Google Cloud repos linked earlier are frozen or deprecated.
- **Agent runs in its own container** (LLM calls, catalog, Code Mode); only the page code belongs to Recon.
- **The validator is fixed code, never written by the AI** (otherwise the AI can pass its own checks).

## 4. What exists, where, and how well it works

All paths relative to `hadoop-ozone/recon/recon-dashboards/` unless noted.

### Phase 1: Prometheus and Grafana on ozone-ha (DONE, verified on a clean build)

- Files (untracked): `hadoop-ozone/dist/src/main/compose/ozone-ha/{prometheus.yml, monitoring.yaml, monitoring.conf, short-circuit.yaml}`.
- Prometheus `v3.16.0` (port 9090) scrapes 11 targets with `component` labels (`om`, `scm`, `datanode`, `s3g`, `recon`); Grafana `13.0.1-security-01` (3000, admin/admin) with the 21 existing Ozone dashboards; Recon points at Prometheus (`ozone.recon.prometheus.http.endpoint`); short-circuit reads enabled.
- Gotchas: Maven filters `src/main/compose`, so **no `${...}` in compose files**. 21 (not 22) dashboards load. Volume and bucket names need at least 3 characters.

### Phase 2: metric catalog (DONE except RocksDB review)

- `catalog/metrics/*.yaml` = **source of truth** (36 files, 2,411 entries, 75 groups). `merge.py` refuses to overwrite without `--force` because reviews edited it in place. `INDEX.json` is generated by `merge.py` and is **stale for 8 entries** fixed afterwards (rebuild before relying on it).
- Tools: `catalog/tools/{collect.py (folding of names; reused by the agent), validate.py, merge.py, coverage.py}`. `coverage.py`: every Prometheus name maps to an entry (0 missing at last check).
- Facts: Ozone's `PrometheusMetricsSink` emits only `# TYPE`, no `# HELP`; many names are built at run time; Hadoop `MutableStat` exposes `num_ops`, `avg_time` (last interval with samples; do not `rate()`), `i_*`, quantile gauges per node (never average across nodes); Ratis timers are exported in **seconds**.
- Quality: independent Sonnet review of ~1,720 of 2,411 entries; about a quarter needed fixes. The 7 RocksDB batches (~625 entries) are **unreviewed**, medium confidence, pages marked `draft`.

### Phase 2b: OKF bundle (DONE)

- Generated bundle: `catalog/okf/` (120 files: 75 group pages, RocksDB split into sub-pages, 24 topic pages, 4 references, indexes, `metric-pages.json`). **Never hand-edit it.** Writable input is `catalog/okf_src/` (group notes `groups/*.yaml`, `topics/*.md`, `references/*.md`, `meta.yaml`, prompts in `PROMPTS.md`, test questions `eval/questions.yaml`, review logs).
- Rebuild and check (from `catalog/tools/`, Prometheus must be up):
  `uv run --with pyyaml python okf.py build` then `... okf.py check` then `uv run --with pyyaml python ../work/okf/validate.py ../okf --strict`.
- Results: 0 check problems; OKF validator clean (0 errors, 0 warnings); all example queries run on live data; build is byte-for-byte reproducible; trust: 111 machine-confirmed, 3 reference pages unverified, 0 human-reviewed, 13 draft. **Index test: 30/30 (top-3 and first) and held-out 10/10.** Caveat: the questions were written by the same side as the aliases; retest with real user phrasing.
- Page size limits: 16k tokens hard, 8k soft. Over 8k: `om_metrics` (~15k), `csm_metrics` (~14k), `storage_container` (~13k), root `index.md` (~10k), `ratis_server`, `om_performance`, `replication_manager`.
- To change knowledge: edit `okf_src/`, rebuild, re-run check, re-stamp `meta.yaml` (`generated_at` earlier than the `verified.at` events, or the trust tier drops). Do not stamp "human-reviewed": only `human:<id>` actors give that tier.

### Phase 3: dashboard agent (DONE for the POC)

- Code: `agent/recon_dashboards/` (22 Python files + `sdk.js` + `prompts/`). Key files: `analyst.py` (tool loop), `designer.py`, `sandbox.py`, `sdk.js`, `definition.py` (schema, limits), `validator.py` (12 rules), `grafana.py` (definition to Grafana JSON and upload), `pipeline.py`, `server.py` (FastAPI: `POST /generate` streamed NDJSON, `POST /validate`, `GET /health`, CORS for `http://localhost:9888`), `bundle.py`, `tools.py`, `dossier.py`, `prom.py`, `config.py`.
- Tests: `agent/tests/` **35 pass** (no LLM needed; `@pytest.mark.prom` tests need Prometheus on `localhost:9090`).
- Docker: `agent/Dockerfile` (non-root user, no Docker socket); compose overlay `hadoop-ozone/dist/src/main/compose/ozone-ha/dashboards.yaml` mounts the whole `catalog/` folder read-only at `/catalog` and sets `BUNDLE_DIR=/catalog/okf` (the container needs `catalog/tools/collect.py`, `INDEX.json` and `okf_src/groups` as well, not just the bundle).
- Live results (2026-12-11, `claude-sonnet-4-6` through the gateway): HDDS-18024 read path accepted in 93 s; "graph per DataNode + five slowest + click filters + today vs yesterday" accepted in 179 s (uses `repeatBy`, `topk`, `onClick`, `offset 1d`); S3 requests 106 s; SCM safe mode 65 s. Saved examples: `agent/examples/*.json`. All four were uploaded to Grafana (`localhost:3000`).
- Cost: analyst 120k to 215k tokens, designer 8k to 68k per request; 1 to 4 minutes.
- The definition format (Phase 3 plan section 5) is our own JSON, close to Grafana: panel types `timeseries, stat, gauge, bar, table, heatmap, text`; `width` 1 to 12; at most 6 queries per panel; variables; `repeatBy`; `onClick.setVariable`; thresholds; notes. Placeholders in queries: `$<variable>`, `$__range`, `$__rate_interval`.

## 5. Current runtime state on this Mac (may be gone in a new session)

- Docker cluster `ozone-ha` running: 3 OM, 3 SCM, 3 DataNodes, s3g, httpfs, recon, **prometheus (9090), grafana (3000)**. Network `ozone-ha_default`. The cluster is idle (counters flat or zero), so rate-based panels show zeros.
- The agent container is **not** running (test container `dash-agent` was removed). Image `recon-dashboards-agent` is built.
- `dashboards.yaml` was copied into `hadoop-ozone/dist/target/ozone-2.3.0-SNAPSHOT/compose/ozone-ha/` (stale build output otherwise).
- Python uses `uv`. `agent/.venv` is about 120 MB; ignore it in any commit.
- Scratch: `/tmp/live/*` (live outputs), `/tmp/okf3` (OKF repo clone), `/tmp/da_probe` (venv used to probe libraries), `catalog/work/` (batches, entries, `libsrc/` Ratis 3.3.1 and Hadoop 3.4.3 sources, OKF validator copy, test answers; ~6 MB).

## 6. What went wrong and what it teaches (analysis)

Phase 3 live runs and verification found **12 real defects in Cursor's build** even though its 28 tests passed. Remember these patterns:

1. **Stub instead of real behaviour.** The analyst made one LLM call, ran code blocks but never fed results back, and never offered `read_page`. Streaming sent all events at the end. A configured 5-minute limit was never enforced. -> After Cursor reports, run the real flow and read the code for shortcuts.
2. **Regex validator instead of AST.** Rules 4, 5, 6 matched anywhere in an expression, so the catalog's own recommended weighted-average formula was rejected; range selectors were skipped and function names like `clamp_min` looked like metrics. Now argument-scoped (`_call_args`) plus an AST walk that includes `vector_selector` and `param`.
3. **Container worked only because of the host layout.** It crashed when started alone (missing `collect.py`; `INDEX.json` and `never_update` lists live outside the mounted bundle, which would have silently disabled rule 10).
4. **Crashes escaped the sandbox:** runaway recursion raised a wasm trap; a non-object result crashed the schema check. Now caught.
5. **Vague errors cost LLM repair attempts.** "bad queries" and "width out of range" gave the designer nothing to fix. Errors now name the panel and value, and the designer prompt states the limits.
6. **The model sometimes ignores soft guidance** (share over a time range via `increase(...[$__range])`). Putting the rule in `designer.md` fixed it; the validator does not enforce it.

Catalog and bundle lessons: reviews catch ~25% errors even after careful writing; aliases that belong to another group are the biggest threat to retrieval (about 40 removed); examples must be executed against live data (they were, via `okf.py check` C4).

## 7. Running things (commands)

**Secrets.** Never put the gateway key in a file. Export in the shell only:

```bash
export GATEWAY_BASE_URL=https://ai-gateway.cloudops.cloudera.com/v1   # needs VPN
export GATEWAY_API_KEY=...           # the user has it; they said they will rotate the one shared in chat
export AGENT_MODEL=claude-sonnet-4-6 LANGSMITH_TRACING=false
```

The same gateway and key family is what the Recon chatbot config uses (`OZONE-SITE.XML_ozone.recon.chatbot.gateway.*` in `ozone-ha/docker-config`, commented block). The built `docker-config` holds a live key and every container loads it; never print it. (A `${!var}` indirect expansion fails in zsh; check env vars with `[ -n "$VAR" ]`.)

```bash
# tests (no LLM)
cd hadoop-ozone/recon/recon-dashboards/agent && uv sync --extra dev && uv run pytest -q          # 35 pass

# one request from the CLI (writes the definition; --grafana uploads to localhost:3000)
uv run python -m recon_dashboards generate "DataNode read path: short-circuit vs gRPC, throughput and latency" -o /tmp/d.json --grafana

# the container, standalone on the cluster network
docker build -t recon-dashboards-agent agent
docker run -d --name dash-agent --network ozone-ha_default -p 8090:8090 \
  -e PROM_URL=http://prometheus:9090 -e BUNDLE_DIR=/catalog/okf -e GATEWAY_API_KEY -e GATEWAY_BASE_URL \
  -e AGENT_MODEL=claude-sonnet-4-6 -v "$PWD/catalog:/catalog:ro" recon-dashboards-agent
curl -N localhost:8090/generate -H 'Content-Type: application/json' -d '{"request":"SCM safemode"}'

# or via compose from target/ozone-*/compose/ozone-ha
export COMPOSE_FILE=docker-compose.yaml:monitoring.yaml:short-circuit.yaml:dashboards.yaml
export OZONE_REPLICATION_FACTOR=3 OZONE_SAFEMODE_MIN_DATANODES=3
docker compose up -d --scale datanode=3          # ozone-ha has no run.sh
```

Test traffic for short-circuit vs gRPC (planned, not yet done): write keys with `ozone freon ockg`; read from `om1` with `ocokr` (gRPC); read inside a DataNode container (short-circuit). Without traffic every panel is flat.

## 8. Known issues and open items (prioritised)

**High**

1. **Nobody has looked at the generated dashboards yet** (user action). The validator proves correctness of queries, not quality of layout.
2. **No traffic test.** All dashboards were built on an idle cluster. Run freon read/write loads and confirm the HDDS-18024 panels show a real short-circuit/gRPC split (also settles the leader-only claims below).
3. **Analyst cost** (120k to 215k tokens per request): long pages are resent every turn. Options: shorter pages in the prompt, drop the always-included root index (~10k) in favour of retrieval, cache, or a cheaper analyst model. Measure before optimising.
4. **Test questions were written in our own vocabulary.** Retest retrieval with real user phrasings.

**Medium**

5. Validator gaps: "sum across OMs of a Ratis-applied counter" is not detectable by syntax; the "share over the range uses `increase`" rule is prompt-only; rule 11 (units) skips multi-metric expressions.
6. `catalog/okf_src/CATALOG_BUGS.md` items: `ratis_server_<peer>_lastHeartbeatElapsedTime` unit (ns) looks wrong (live value does not behave like ns); `rocksdb_*_backup_*` meaning claims checkpoints; 4 `container_client` entries still say ns; OM `*_latency_ms` gauges.
7. `INDEX.json` stale for ~8 entries; rebuild with `merge.py` rules in mind (it needs `--force`) or regenerate from `catalog/metrics`.
8. RocksDB entries unreviewed (~625). About 0.7M tokens to review.
9. "Leader only" advice for Replication Manager, deleting and lifecycle services comes from code reading, not a busy cluster.
10. `bundle.py: page_for_metric` has a no-op loop (dead code). The CLI `serve` and `grafana` subcommands exist but only `generate`/`validate` and the HTTP API were exercised.
11. Four pages over the 8k-token soft limit; the root index at ~10k tokens grows with every group.
12. 61 warnings from `okf.py check` are only size notes and "do not chart" mentions not yet in `never_update`.

**Low**

13. Grafana credentials are `admin`/`admin` defaults in `config.py` (dev only).
14. Duplicate-ish notes can still appear when the model words a missing item differently from the findings.

## 9. Next steps (suggested order)

1. **User review** of the four dashboards in Grafana; collect specific complaints (layout, panel choice, names).
2. **Phase 4: the Recon page** (not planned yet; write `phases/PHASE_4_RECON_PAGE.md` for Cursor, same style as the other phase plans). Facts gathered:
   - Recon web app: `hadoop-ozone/recon/src/main/resources/webapps/recon/ozone-recon-web/`; pages in `src/v2/pages/` (existing: assistant (the chatbot, do not touch), buckets, capacity, containers, datanodes, heatmap, insights, namespaceUsage, notFound, overview, pipelines, volumes). Stack: React 16, antd 4.10, **echarts ^6.1.0 already a dependency**.
   - Data path: charts call Recon's `MetricsProxyEndpoint` (`/api/v1/metrics/{api}`, source `hadoop-ozone/recon/src/main/java/org/apache/hadoop/ozone/recon/api/MetricsProxyEndpoint.java`), which forwards to Prometheus. Variables resolve through the series/label endpoints.
   - The page: request box and progress (stream from the agent `POST /generate`, NDJSON events `step` / `done` / `error`), a renderer from definition to ECharts (all 7 panel types, `repeatBy`, `onClick` filter, thresholds, units, `$__range`/`$__rate_interval` substitution), time range and refresh controls, variable pickers, notes panel, save and load definitions as JSON. Titles and descriptions are plain text only (XSS rule).
   - Open design choices to settle with the user: where saved dashboards live (files vs Recon storage), whether the Recon backend proxies `/generate` (CORS for `localhost:9888` is set today), and how Recon finds the agent URL.
3. **Phase 5: formal tests.** The five requests in `DESIGN.md` section 13 compared against the existing Grafana dashboards; score share of queries returning data, validator pass, metric coverage, tokens and time. Also compare plain `create_agent` vs the current pipeline if wanted.
4. **Grafana-dashboard catalog** (user postponed): parse the 21 dashboards into a `dashboards/` folder of the OKF bundle and add `usage_count` (panels per metric) to group pages. Good source of reference queries.
5. **Edit-by-asking** ("split this by DataNode"), then agent-run traffic generation (freon with user approval), then AI explanations of the charts (all listed as "later" in `DESIGN.md`).
6. **Commit plan** (only when the user agrees): compose files in `ozone-ha/` first; decide separately whether `recon-dashboards/` (docs, catalog, agent) goes upstream. `agent/.venv`, `catalog/work/`, `__pycache__` must not be committed. Consider a separate upstream change for the ozone-ha monitoring overlay (`DESIGN.md` open question 1).

## 10. Gotchas (things that cost time)

- **zsh:** `${!var}` is a bad substitution; use `[ -n "$VAR" ]`. macOS `sed -i` needs `''`. macOS `tar` has no `--wildcards`. Unquoted URLs with `?` or `[` glob-fail. Long `sleep` chains are blocked: use background commands with an `until` loop or notifications.
- **Files edited between turns** show up as "modified by user or linter" notices: that is expected; re-read before editing and do not revert.
- **The Edit tool needs a prior Read** of the file in the current conversation; for bulk patches a short Python script worked well.
- **YAML:** unquoted `Foo: bar` in a notes list becomes a mapping (`okf.py` converts it), and unquoted descriptions with a colon break parsing. Quote strings.
- **Prometheus:** `rate()` drops `__name__`, so `sum by (__name__) (rate({__name__=~"..."}[1m]))` errors with duplicate labelsets; `$__range` is Grafana-only (substitute before querying Prometheus).
- **OKF spec:** subfolder `index.md` and `log.md` have no frontmatter; a verification event counts only if its `at` is later than `generated.at`; our own keys use the `x-ozone-` prefix.
- **QuickJS (`quickjs_rs`):** `Context.eval` cannot return JS functions to Python (the SDK file ends with `0;`); the library's timeout counts VM time only, so tools enforce their own 10 s Prometheus timeout; deep recursion raises a wasm trap, so always catch `Exception`.
- **`langchain-quickjs` was not used** (it pulls in `deepagents` and breaks dependency resolution). `promql-parser` is pinned to 0.12.0 (the version in the original plan does not install).
- **The `ozone-ha` `docker-config`** loads a chatbot key into every container; the design says move it to the `recon` service only (not done, not part of this POC).

## 11. Honest assessment

**Strong**

- The pipeline works end to end on real data and produces reasonable, validated dashboards for four different kinds of request, including the HDDS-18024 case, in 1 to 4 minutes.
- The knowledge layer is unusually well checked: independent reviews, live-executed examples, trust labels, a frozen test set, and a bundle that validates against the OKF spec.
- Safety design is sound and verified: the generated program has no network, files or keys; the validator is fixed code; the container is non-root, read-only on the bundle, no Docker socket; nothing the agent does can change the cluster.

**Weak or unproven**

- Quality of dashboards is unmeasured beyond "queries run and rules pass"; no human review yet and no comparison with the Grafana originals.
- Everything ran on an idle cluster, so correctness of rate-based panels under load is untested.
- Cost per dashboard is high for production use; there is no caching and no cheaper-model experiment.
- The renderer (Phase 4) is the largest remaining piece and the real test of the "definition" format (does it draw well in ECharts, is it enough for edits).
- The retrieval test is optimistic (our own wording, small set); the catalog still has unreviewed RocksDB entries and a few known wrong lines.
- Nothing is committed, so the whole effort lives in one working tree.

**Biggest risks for Phase 4:** React 16 / antd 4.10 age limits, state management for `repeatBy` and click-to-filter across panels, and the fact that the renderer must reproduce every PromQL placeholder rule the validator assumes.

## 12. File map

```text
recon-dashboards/
  HANDOFF.md                    this file
  DESIGN.md                     original design (partly superseded)
  phases/PHASE_{1_PROMETHEUS,2_CATALOG,2B_OKF,3_AGENT}.md
  catalog/
    metrics/*.yaml              catalog facts (source of truth)   INDEX.json  stats.yaml  LOW_CONFIDENCE.md
    tools/                      collect, validate, merge, coverage, okf (build+check), okf_score
    okf/                        GENERATED bundle: index.md, metrics/, topics/, references/, metric-pages.json
    okf_src/                    group notes, topics, references, prompts, eval/questions.yaml, review_log/, CATALOG_BUGS.md, meta.yaml
    work/                       scratch: batches, libsrc (Ratis, Hadoop), OKF validator copy, test answers (okf_eval/)
    BATCH_PROMPT.md REVIEW_PROMPT.md
  agent/
    recon_dashboards/           the agent (see section 4)      prompts/   sdk.js
    tests/                      35 tests
    examples/                   4 accepted definitions from the live runs
    Dockerfile  pyproject.toml  uv.lock  README.md
hadoop-ozone/dist/src/main/compose/ozone-ha/
  prometheus.yml monitoring.yaml monitoring.conf short-circuit.yaml dashboards.yaml     (all untracked)
```

## 13. Quick start for the next session

1. Read sections 0, 2, 8 and 9 of this file, then `phases/PHASE_3_AGENT.md` section 5 (definition) and 17 (log).
2. Check the cluster: `curl -s localhost:9090/-/ready`, `curl -s -u admin:admin localhost:3000/api/health`, `docker ps`. If it is down, bring it up as in section 7 (build first if `target/` is missing).
3. Run `cd agent && uv run pytest -q` (35 pass) and `cd catalog/tools && uv run --with pyyaml python okf.py check` (0 problems) to confirm nothing drifted.
4. Ask the user whether they reviewed the Grafana dashboards, then write the Phase 4 plan.
