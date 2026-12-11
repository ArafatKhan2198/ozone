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

import json
from pathlib import Path
from typing import Any, Callable

from quickjs_rs import JSError, Runtime, TimeoutError
from quickjs_rs.errors import MarshalError, MemoryLimitError

from recon_dashboards.definition import validate_schema

_SDK_PATH = Path(__file__).with_name("sdk.js")


def run_designer_program(
    program: str,
    facts: dict[str, Any],
    *,
    timeout_s: float = 5.0,
    memory_mb: int = 32,
) -> dict[str, Any]:
    sdk = _SDK_PATH.read_text(encoding="utf-8")
    rt = Runtime(memory_limit=memory_mb * 1024 * 1024)
    ctx = rt.new_context(timeout=timeout_s)
    try:
        ctx.eval(sdk + "\n;0;")
        ctx.eval(f"var facts = {json.dumps(facts)};")
        wrapped = "(function(){\n" + program + "\n})()"
        result = ctx.eval(wrapped)
    except (JSError, TimeoutError, MemoryLimitError, MarshalError) as e:
        return {"error": str(e), "line": None}
    except Exception as e:  # e.g. a wasm trap from runaway recursion
        return {"error": "program crashed the sandbox: %s" % type(e).__name__}
    finally:
        ctx.close()
    if result is None:
        return {"error": "program returned undefined"}
    if isinstance(result, dict):
        defn = result
    else:
        defn = json.loads(json.dumps(result))
    if not isinstance(defn, dict):
        return {"error": "program must end with `return d.build()` (returned %s)" % type(defn).__name__}
    schema_errors = validate_schema(defn)
    if schema_errors:
        return {"error": "; ".join(schema_errors[:5])}
    return {"definition": defn}


def run_analyst_eval(
    code: str,
    tool_fns: dict[str, Callable[..., Any]],
    *,
    timeout_s: float = 5.0,
    memory_mb: int = 32,
) -> Any:
    rt = Runtime(memory_limit=memory_mb * 1024 * 1024)
    ctx = rt.new_context(timeout=timeout_s)

    for name, fn in tool_fns.items():
        ctx.register(name, fn)
    tools_obj = "var tools = {" + ",".join(f"{n}:{n}" for n in tool_fns) + "};"
    ctx.eval(tools_obj)
    wrapped = "(function(){\n" + code + "\n})()"
    try:
        return ctx.eval(wrapped)
    except (JSError, TimeoutError, MemoryLimitError) as e:
        return {"error": str(e)}
    except Exception as e:  # e.g. a wasm trap from runaway recursion
        return {"error": "program crashed the sandbox: %s" % type(e).__name__}
    finally:
        ctx.close()