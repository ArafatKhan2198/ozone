# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from __future__ import annotations

import argparse
import json
import sys

from recon_dashboards.bundle import Bundle
from recon_dashboards.config import Settings
from recon_dashboards.grafana import upload_grafana
from recon_dashboards.pipeline import generate
from recon_dashboards.prom import Prom
from recon_dashboards.validator import validate


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="recon_dashboards")
    sub = parser.add_subparsers(dest="cmd", required=True)

    g = sub.add_parser("generate", help="generate a dashboard")
    g.add_argument("request")
    g.add_argument("-o", "--output", required=True)
    g.add_argument("--grafana", action="store_true")

    v = sub.add_parser("validate", help="validate a definition JSON file")
    v.add_argument("path")

    gr = sub.add_parser("grafana", help="upload definition to Grafana")
    gr.add_argument("path")

    srv = sub.add_parser("serve", help="run HTTP API")
    srv.add_argument("--host", default="0.0.0.0")
    srv.add_argument("--port", type=int, default=8090)

    args = parser.parse_args(argv)
    settings = Settings()

    if args.cmd == "generate":
        result = generate(args.request, settings, to_grafana=args.grafana)
        if result.get("definition"):
            open(args.output, "w", encoding="utf-8").write(
                json.dumps(result["definition"], indent=2)
            )
        print(json.dumps({k: v for k, v in result.items() if k not in ("definition", "dossier")}, indent=2))
        return 0 if result.get("accepted") else 1

    if args.cmd == "validate":
        defn = json.load(open(args.path, encoding="utf-8"))
        prom = Prom(settings.prom_url, settings.prom_timeout_s)
        bundle = Bundle(settings.bundle_dir)
        problems = validate(defn, prom, bundle)
        print(json.dumps(problems, indent=2))
        return 0 if not problems else 1

    if args.cmd == "grafana":
        defn = json.load(open(args.path, encoding="utf-8"))
        print(json.dumps(upload_grafana(defn, settings), indent=2))
        return 0

    if args.cmd == "serve":
        import uvicorn

        uvicorn.run("recon_dashboards.server:app", host=args.host, port=args.port)
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())