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

export type SubstituteContext = {
  rangeSec: number;
  step: number;
  variables: Record<string, string[]>;
};

const RELATIVE = /^now-(\d+)(m|h|d)$/;

export function rangeSeconds(time: { from: string; to: string }): number {
  if (time.to !== 'now') {
    return 3600;
  }
  const m = time.from.match(RELATIVE);
  if (!m) {
    return 3600;
  }
  const n = parseInt(m[1], 10);
  const mult: Record<string, number> = { m: 60, h: 3600, d: 86400 };
  return Math.min(n * (mult[m[2]] ?? 3600), 7 * 86400);
}

export function stepFor(rangeSec: number): number {
  const raw = Math.max(15, Math.ceil(rangeSec / 300));
  return Math.ceil(raw / 15) * 15;
}

export function rateIntervalSec(step: number): number {
  return Math.max(60, 4 * step);
}

export function rateInterval(step: number): string {
  return `${rateIntervalSec(step)}s`;
}

/** Same rules as Python `re.escape` for non-alphanumeric except `_`. */
export function regexEscape(value: string): string {
  return value.replace(/[^A-Za-z0-9_]/g, (ch) => `\\${ch}`);
}

export function doubleBackslashes(s: string): string {
  return s.replace(/\\/g, '\\\\');
}

export function variableRegex(values: string[]): string {
  if (!values.length) {
    return '.*';
  }
  const parts = values.map((v) => doubleBackslashes(regexEscape(v)));
  return `(${parts.join('|')})`;
}

export function substitute(expr: string, ctx: SubstituteContext): string {
  let out = expr.split('$__range').join(`${ctx.rangeSec}s`);
  out = out.split('$__rate_interval').join(rateInterval(ctx.step));
  return out.replace(/\$(\w+)/g, (match, name: string) => {
    if (name === '__range' || name === '__rate_interval') {
      return match;
    }
    if (!(name in ctx.variables)) {
      return match;
    }
    return variableRegex(ctx.variables[name]);
  });
}

export function timeWindowUnix(
  time: { from: string; to: string },
  step: number,
): { start: number; end: number } {
  const end = Math.floor(Date.now() / 1000 / step) * step;
  const start = end - rangeSeconds(time);
  return { start: Math.floor(start / step) * step, end };
}

export function variablesInExpr(expr: string): string[] {
  const found = new Set<string>();
  let m: RegExpExecArray | null;
  const re = /\$(\w+)/g;
  while ((m = re.exec(expr)) !== null) {
    if (m[1] !== '__range' && m[1] !== '__rate_interval') {
      found.add(m[1]);
    }
  }
  return [...found];
}

export function makeSubstituteContext(
  time: { from: string; to: string },
  variables: Record<string, string[]>,
): SubstituteContext {
  const rangeSec = rangeSeconds(time);
  const step = stepFor(rangeSec);
  return { rangeSec, step, variables };
}