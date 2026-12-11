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

import os

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from recon_dashboards.config import Settings
from recon_dashboards.pipeline import generate, generate_stream
from recon_dashboards.prom import Prom
from recon_dashboards.validator import validate
from recon_dashboards.bundle import Bundle

settings = Settings()
_cors = os.environ.get("CORS_ORIGINS", "http://localhost:9888")
app = FastAPI(title="Recon Dashboards Agent")
app.add_middleware(
    CORSMiddleware,
    allow_origins=[o.strip() for o in _cors.split(",") if o.strip()],
    allow_methods=["*"],
    allow_headers=["*"],
)


class GenerateRequest(BaseModel):
    request: str


class ValidateRequest(BaseModel):
    definition: dict


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/generate")
def post_generate(body: GenerateRequest):
    return StreamingResponse(
        generate_stream(body.request, settings),
        media_type="application/x-ndjson",
    )


@app.post("/validate")
def post_validate(body: ValidateRequest):
    prom = Prom(settings.prom_url, settings.prom_timeout_s)
    bundle = Bundle(settings.bundle_dir)
    return {"problems": validate(body.definition, prom, bundle)}