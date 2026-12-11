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

from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore", populate_by_name=True)

    gateway_api_key: str = ""
    gateway_base_url: str = ""
    agent_model: str = "claude-sonnet-4-6"
    prom_url: str = "http://localhost:9090"
    bundle_dir: Path = Path(__file__).resolve().parents[2] / "catalog" / "okf"
    grafana_url: str = "http://localhost:3000"
    grafana_user: str = "admin"
    grafana_password: str = "admin"
    langsmith_tracing: bool = False
    request_timeout_s: float = 300.0
    analyst_max_eval: int = 3
    analyst_max_pages: int = 8
    analyst_max_tool_calls: int = 40
    designer_max_repairs: int = 2
    program_timeout_s: float = 5.0
    program_memory_mb: int = 32
    prom_timeout_s: float = 10.0


def catalog_root(bundle_dir: Path) -> Path:
    return bundle_dir.parent