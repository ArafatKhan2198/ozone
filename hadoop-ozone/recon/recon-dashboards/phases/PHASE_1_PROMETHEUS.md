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

# Phase 1: Prometheus and Grafana in `ozone-ha`

Status: DONE. Verified on a clean Maven build, 2026-12-10 (section 9). Written 2026-12-10. Branch: `recon-dashboards`.
Parent design: [../DESIGN.md](../DESIGN.md), sections 10 and 12.

**Who does what**

- Cursor builds: sections 4 and 5.
- Claude Code verifies: section 6, and writes the result in section 9.
- Nobody commits until the verification passes and the user agrees.

## 1. Goal

When this phase is done, the `ozone-ha` cluster:

1. runs Prometheus, which collects metrics from every Ozone service;
2. runs Grafana, which shows the existing Ozone dashboards;
3. lets Recon query Prometheus through its existing `/api/v1/metrics/*` proxy;
4. can do short-circuit reads, needed later to test the HDDS-18024 dashboard.

Ozone's Java code does not change. All changes are new compose files.

## 2. Facts this plan relies on (checked in this checkout)

| Fact | Where |
|---|---|
| `ozone-ha` has no Prometheus, Grafana or `run.sh`. Its services are `datanode`, `om1..3`, `scm1..3`, `httpfs`, `s3g`, `recon`. | `compose/ozone-ha/docker-compose.yaml` |
| `compose/ozone` already has a working monitoring overlay. We copy its pattern. | `compose/ozone/monitoring.yaml`, `monitoring.conf`, `prometheus.yml` |
| That `prometheus.yml` uses single-node names (`om`, `scm`). They do not exist in `ozone-ha`, so it can't be reused as is. | `compose/ozone/prometheus.yml` |
| Every Ozone service already serves metrics on `/prom`. `hdds.prometheus.endpoint.enabled` defaults to `true`. | `ozone-default.xml` line 390 |
| HTTP ports: OM 9874, SCM 9876, S3G 19878, DataNode 9882, Recon 9888 | `ozone-default.xml`; `ozone-ha/docker-config` sets the Recon port |
| Recon finds Prometheus through `ozone.recon.prometheus.http.endpoint` | `ReconConfigKeys.java` line 61 |
| Grafana provisioning (Prometheus data source at `http://prometheus:9090`, dashboard folder) is shared in `compose/common/grafana/` | `common/grafana/provisioning/` |
| There are 22 dashboards in `compose/common/grafana/dashboards/`. HDDS-18024 is not merged yet. | `common/grafana/dashboards/` |
| Short-circuit reads need two settings on the DataNode service. The existing smoke test checks `numLocalGetBlock > 0` after a read inside the DataNode container. | `compose/ozone/short-circuit.yaml`, `smoketest/short-circuit/short-circuit.robot` |
| The build copies `src/main/compose` into `target/` **with Maven filtering on**. Any `${name}` that matches a Maven property gets replaced. | `hadoop-ozone/dist/pom.xml`, `copy-compose-files` |
| The compose project name is the folder name (`ozone-ha`), so DataNode containers are named `ozone-ha-datanode-1`, `-2`, … | Docker Compose v2 naming |
| Ports 9090, 3000 and 8090 were free on this machine on 2026-12-10 | `lsof` |
| Latest stable Prometheus image: `prom/prometheus:v3.16.0`. Grafana is already pinned in `compose/ozone` to `grafana/grafana:13.0.1-security-01`. | Docker Hub; `compose/ozone/monitoring.yaml` |

## 3. Decisions for this phase

| # | Decision | Why |
|---|---|---|
| P1-D1 | Run **3 DataNodes** with replication factor 3 | `ozone-ha` sets `ozone.datanode.pipeline.limit=1`, so 3 DataNodes form one RATIS/THREE pipeline. Every DataNode then holds a copy of every key, and a read from `datanode-1` can always use short-circuit. |
| P1-D2 | List DataNode scrape targets by name (`ozone-ha-datanode-1..3`) | The `instance` label then shows readable names, which the HDDS-18024 DataNode filter uses. With 3 targets and 3 DataNodes, every target is UP. |
| P1-D3 | Pin Prometheus to `v3.16.0`. Keep Grafana at the same pinned version as `compose/ozone`. | Repeatable results while we build and test. |
| P1-D4 | Use the same labels as `compose/ozone`: `component` = `om`, `scm`, `datanode`, `s3g`, `recon` | The existing Grafana dashboards keep working, and P2 can group metrics by component. |
| P1-D5 | No Jaeger or tracing | Not needed for dashboards. |
| P1-D6 | Start with `docker compose up` | `ozone-ha` has no `run.sh`. |

## 4. Files to create

All four go in `hadoop-ozone/dist/src/main/compose/ozone-ha/`. Each starts with the same
ASF license header as `compose/ozone/prometheus.yml` (the `#` comment block). That header is
left out of the listings below.

Do **not** use `${...}` in any of these files. Maven filtering would try to replace it.

### 4.1 `prometheus.yml`

```yaml
global:
  scrape_interval: 15s # By default, scrape targets every 15 seconds.
scrape_configs:
  - job_name: ozone
    metrics_path: /prom
    static_configs:
     - targets:
        - "scm1:9876"
        - "scm2:9876"
        - "scm3:9876"
       labels:
         component: scm
     - targets:
        - "om1:9874"
        - "om2:9874"
        - "om3:9874"
       labels:
         component: om
     - targets:
        - "s3g:19878"
       labels:
         component: s3g
     - targets: # One entry per DataNode. Add more if you scale beyond 3.
        - "ozone-ha-datanode-1:9882"
        - "ozone-ha-datanode-2:9882"
        - "ozone-ha-datanode-3:9882"
       labels:
         component: datanode
     - targets:
         - "recon:9888"
       labels:
         component: recon
```

### 4.2 `monitoring.conf`

Lines starting `OZONE-SITE.XML_` and `HDFS-SITE.XML_` become config entries. The first three
match `compose/ozone/monitoring.conf` without the tracing lines. The last one is new.

```properties
OZONE-SITE.XML_ozone.metastore.rocksdb.statistics=ALL
HDFS-SITE.XML_rpc.metrics.quantile.enable=true
HDFS-SITE.XML_rpc.metrics.percentiles.intervals=60,300
OZONE-SITE.XML_ozone.recon.prometheus.http.endpoint=http://prometheus:9090
```

### 4.3 `monitoring.yaml`

```yaml
# Adds Prometheus (http://localhost:9090) and Grafana (http://localhost:3000).
# Usage: export COMPOSE_FILE=docker-compose.yaml:monitoring.yaml

x-monitoring-config:
  &monitoring-config
  env_file:
    - monitoring.conf

services:
  prometheus:
    image: prom/prometheus:v3.16.0
    volumes:
      - "./prometheus.yml:/etc/prometheus.yml"
    command: ["--config.file","/etc/prometheus.yml"]
    ports:
      - 9090:9090
  grafana:
    image: grafana/grafana:13.0.1-security-01
    volumes:
      - "../common/grafana/dashboards:/var/lib/grafana/dashboards"
      - "../common/grafana/provisioning:/etc/grafana/provisioning"
      - "../common/grafana/conf/grafana.ini:/etc/grafana/grafana.ini"
    command: ["-config","/etc/grafana/grafana.ini"]
    ports:
      - 3000:3000
  datanode:
    <<: *monitoring-config
  om1:
    <<: *monitoring-config
  om2:
    <<: *monitoring-config
  om3:
    <<: *monitoring-config
  scm1:
    <<: *monitoring-config
  scm2:
    <<: *monitoring-config
  scm3:
    <<: *monitoring-config
  s3g:
    <<: *monitoring-config
  recon:
    <<: *monitoring-config
```

### 4.4 `short-circuit.yaml`

Copy `compose/ozone/short-circuit.yaml` exactly. It adds these two settings to the `datanode` service:

```yaml
x-short-circuit-config:
  &short-circuit-config
  environment:
    - OZONE-SITE.XML_ozone.client.read.short-circuit=true
    - OZONE-SITE.XML_ozone.domain.socket.path=/opt/ozone_dn_socket

services:
  datanode:
    <<: *short-circuit-config
```

No other file changes in this phase.

## 5. Build and start (Cursor)

**Before you build**

1. Stop any running cluster. The cluster mounts `target/`, which `mvn clean` deletes.
2. Save the five chatbot lines in
   `hadoop-ozone/dist/target/ozone-2.3.0-SNAPSHOT/compose/ozone-ha/docker-config`.
   The clean build replaces that file with the source copy, and those lines are local only.
   Never print the API key or copy it into the repo.

**Build**

```bash
mvn -s ~/.m2/settings-cldr-updated.xml clean install -DskipTests -DskipShade
```

**Start**

```bash
cd hadoop-ozone/dist/target/ozone-2.3.0-SNAPSHOT/compose/ozone-ha
export COMPOSE_FILE=docker-compose.yaml:monitoring.yaml:short-circuit.yaml
export OZONE_REPLICATION_FACTOR=3 OZONE_SAFEMODE_MIN_DATANODES=3
docker compose up -d --scale datanode=3
```

**Quick iteration without a full build.** Copy the four files straight into the `target/` folder
above, then run `docker compose up -d` again. Keep `src/` as the master copy.
The final check (section 6) must run after a full build.

**Report back to Claude Code**

- The `git status` output.
- Any command that failed, with its error.

## 6. Verification (Claude Code)

Run the commands from the `target/.../compose/ozone-ha` folder, with the same exports as in section 5.
Every check must pass.

| # | Check | Command | Pass when |
|---|---|---|---|
| V1 | Prometheus config is valid | `docker run --rm -v "$PWD/prometheus.yml:/p.yml" --entrypoint promtool prom/prometheus:v3.16.0 check config /p.yml` | `SUCCESS` |
| V2 | The overlays merged correctly | `docker compose config` | `recon` has both the `docker-config` settings (for example `ozone.recon.address`) and `ozone.recon.prometheus.http.endpoint`. `datanode` has `ozone.server.default.replication` and `ozone.client.read.short-circuit`. |
| V3 | The cluster is healthy | `docker compose exec scm1 ozone admin safemode status` | Out of safe mode |
| V4 | All targets are UP | `curl -s localhost:9090/api/v1/targets \| jq -r '.data.activeTargets[] \| "\(.labels.component) \(.labels.instance) \(.health)"'` | 11 lines (3 scm, 3 om, 1 s3g, 3 datanode, 1 recon), all `up` |
| V5 | Metrics have data | `curl -s 'localhost:9090/api/v1/query?query=storage_container_metrics_num_ops' \| jq '.data.result \| length'` | `3` |
| V6 | Recon proxy works | `curl -s 'localhost:9888/api/v1/metrics/query?query=up' \| jq '.status, (.data.result \| length)'` | `"success"`, `11` |
| V7 | Grafana loaded the dashboards | `curl -s 'localhost:3000/api/search?type=dash-db' \| jq length` | `21`. There are 22 files, but `Ozone - Container Balancer Metrics.json` is in Grafana's new "v2" format and Grafana refuses to provision it ("dashboard appears to be in v2 format"). That file comes from HDDS-15395 and is not caused by this phase. |
| V8 | gRPC read path | Write a key from `om1`, wait 30 s, then read it from `om1` (commands below) | `num_get_block` goes up on at least one DataNode. `num_local_get_block` stays the same on all three. |
| V9 | Short-circuit read path | Read the same key from `datanode-1`, wait 30 s | `num_local_get_block` goes up on `ozone-ha-datanode-1` |
| V10 | Input for Phase 2 | `curl -s localhost:9090/api/v1/label/__name__/values \| jq '.data \| length'` | Record the number. No pass/fail. |
| V11 | Percentile metrics (for information) | `curl -s localhost:9090/api/v1/label/__name__/values \| jq -r '.data[]' \| grep -c percentile` | Record the number. No pass/fail. |

V8 and V9 commands (based on the short-circuit smoke test). Volume and bucket names need at least 3 characters:

```bash
docker compose exec om1 bash -c 'ozone sh volume create /vfy1 && ozone sh bucket create /vfy1/bkt1 &&
  dd if=/dev/urandom of=/tmp/f bs=1024 count=1024 && ozone sh key put --type=RATIS --replication=THREE /vfy1/bkt1/k1 /tmp/f'
q='storage_container_metrics_num_get_block'; l='storage_container_metrics_num_local_get_block'
show() { for m in $q $l; do curl -s "localhost:9090/api/v1/query?query=$m" |
  jq -r --arg m "$m" '.data.result[] | "\($m) \(.metric.instance) \(.value[1])"'; done; }
show                                                              # before
docker compose exec om1 ozone sh key get --force /vfy1/bkt1/k1 /tmp/g   # gRPC path (V8)
sleep 30; show
docker exec ozone-ha-datanode-1 ozone sh key get --force /vfy1/bkt1/k1 /tmp/g   # short-circuit path (V9)
sleep 30; show
```

**If a check fails**

| Fails | Likely cause | Fix |
|---|---|---|
| V2: `docker-config` settings missing on a service | The `env_file` from the overlay replaced the base one instead of adding to it | Move the `monitoring.conf` lines into `environment:` on each service in `monitoring.yaml` |
| V4: a DataNode target is DOWN | Wrong container name: different folder name, or a different DataNode count | Fix the names in `prometheus.yml` and run `docker compose restart prometheus` |
| V6: 502 from Recon | Recon did not get the endpoint setting | Check V2. Restart `recon`. |
| V9: `num_local_get_block` doesn't move | Short-circuit is not active on that DataNode | Check the `datanode-1` log for domain socket errors. Compare with `compose/ozone/test-short-circuit.sh`. |

## 7. Done when

- V1 to V9 pass.
- V10 and V11 numbers are recorded in section 9.
- The user has seen the Grafana dashboards at `http://localhost:3000` and the Prometheus targets at `http://localhost:9090/targets`.

## 8. Not in this phase

- The agent container (`dashboards.yaml`): Phase 3.
- Moving the chatbot key out of the shared `docker-config`: Phase 3.
- Sending the overlay upstream as its own Jira: decide after this phase.
- Tracing and Jaeger.

**Undo:** unset `COMPOSE_FILE` and the cluster runs exactly as before. Deleting the four files removes the phase.

## 9. Verification log (Claude Code, 2026-12-10)

Cursor built the four files and ran the clean build (section 10). I then re-ran the checks myself on the
rebuilt cluster, which started from `target/` only with no hand-copied files.

| Check | Result | Notes |
|---|---|---|
| V1 | PASS (Cursor) | `promtool check config` returned SUCCESS. |
| V2 | PASS | `ozone-site.xml` in `recon` has `recon.prometheus.http.endpoint`. `ozone-site.xml` in a DataNode has the short-circuit setting. |
| V3 | PASS | `scm1` reports out of safe mode. |
| V4 | PASS | 11 targets, all `up`: 3 scm, 3 om, 1 s3g, 3 datanode, 1 recon. |
| V5 | PASS | `storage_container_metrics_num_ops` has 3 series. |
| V6 | PASS | Recon `/api/v1/metrics/query?query=up` returns `success` with 11 series. |
| V7 | PASS with a changed expectation | 21 dashboards load, not 22. `Ozone - Container Balancer Metrics.json` is in Grafana's v2 format and Grafana refuses it. It comes from HDDS-15395 and is not caused by this phase. |
| V8 | PASS | A read from `om1` raised `num_get_block` on dn2 (0 to 1). `num_local_get_block` stayed 0 on all three. |
| V9 | PASS | A read from `datanode-1` raised both `num_get_block` and `num_local_get_block` on dn1 (0 to 1). |
| V10 | 9067 | Metric names in Prometheus. This is the input for Phase 2. (Cursor saw 9085 earlier, before the rebuild.) |
| V11 | 1455 | Names containing `percentile`. |

**Clean build.** The four files in `target/` are byte-identical to `src/`, so Maven's filtering changed nothing.
The first `mvn ... clean install` stopped at `:ozone-dist` because `clean` could not delete
`target/ozone-2.3.0-SNAPSHOT`. Cursor removed the leftover empty folder and resumed with
`mvn ... install -DskipTests -DskipShade -rf :ozone-dist`, which succeeded. The earlier modules had already built.
If this happens again, stop the cluster first. Docker may still have the folder mounted.

**Corrections made to this plan after running it**

- V7 expects 21 (above).
- Volume and bucket names need at least 3 characters. The V8 and V9 commands now use `/vfy1/bkt1/k1`.
- The RAT check was removed on the user's instruction. It is not part of any plan.

## 10. Clean build: instructions for Cursor

Paste this to Cursor. Do not run checkstyle or RAT.

```text
Run the Phase 1 clean build for the ozone-ha cluster. Never print or copy any API key.

1. Stop the cluster:
   cd hadoop-ozone/dist/target/ozone-2.3.0-SNAPSHOT/compose/ozone-ha
   export COMPOSE_FILE=docker-compose.yaml:monitoring.yaml:short-circuit.yaml
   docker compose down

2. Save the local chatbot lines. They are in target/.../ozone-ha/docker-config and will be lost.
   Copy only the lines that contain "recon.chatbot" to /tmp/chatbot-lines.conf
   (this is outside the repo; do not print it).

3. Build, from the repo root:
   mvn -s ~/.m2/settings-cldr-updated.xml clean install -DskipTests -DskipShade

4. Check that Maven copied the four files unchanged:
   cd hadoop-ozone/dist
   for f in prometheus.yml monitoring.conf monitoring.yaml short-circuit.yaml; do
     diff src/main/compose/ozone-ha/$f target/ozone-2.3.0-SNAPSHOT/compose/ozone-ha/$f && echo "$f identical"
   done

5. Put the chatbot lines back:
   cat /tmp/chatbot-lines.conf >> target/ozone-2.3.0-SNAPSHOT/compose/ozone-ha/docker-config

6. Start from target only, with no hand-copied files:
   cd target/ozone-2.3.0-SNAPSHOT/compose/ozone-ha
   export COMPOSE_FILE=docker-compose.yaml:monitoring.yaml:short-circuit.yaml
   export OZONE_REPLICATION_FACTOR=3 OZONE_SAFEMODE_MIN_DATANODES=3
   docker compose up -d --scale datanode=3

7. Wait for safe mode to end, then run V4 and V6 from section 6:
   docker compose exec -T scm1 ozone admin safemode status
   curl -s localhost:9090/api/v1/targets | jq -r '.data.activeTargets[] | "\(.labels.component) \(.labels.instance) \(.health)"' | sort
   curl -s 'localhost:9888/api/v1/metrics/query?query=up' | jq -r '.status, (.data.result | length)'

Report back: any diff output from step 4, the 11 target lines, and the V6 result.
Any failed command: paste the error. Do not commit.
```

Pass when all four `diff` commands print "identical" and V4 and V6 pass. Claude Code then repeats V4 to V9
and updates section 9.

