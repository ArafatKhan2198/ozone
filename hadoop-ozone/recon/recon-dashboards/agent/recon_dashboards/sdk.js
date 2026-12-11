// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements.  See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

function SdkError(msg) {
  this.name = "SdkError";
  this.message = String(msg);
}
SdkError.prototype.toString = function () {
  return "SdkError: " + this.message;
};

var UNITS = {
  ops: 1, Bps: 1, bytes: 1, ns: 1, us: 1, ms: 1, s: 1, percent: 1, percentunit: 1, short: 1, dateTimeAsIso: 1
};
var COLORS = { green: 1, yellow: 1, orange: 1, red: 1, blue: 1, grey: 1 };
var NOTE_KINDS = { missing: 1, alternative: 1, limitation: 1, idle: 1 };
var MAX_TITLE = 100;
var MAX_DESC = 300;
var MAX_NOTE = 300;
var MAX_PANELS = 30;
var MAX_QUERIES = 6;
var MAX_VARS = 10;

function plain(s, field) {
  if (s == null) return "";
  var t = String(s);
  if (t.length > (field === "title" ? MAX_TITLE : field === "note" ? MAX_NOTE : MAX_DESC)) {
    throw new SdkError(field + " too long");
  }
  if (/[<>`]/.test(t) || /javascript:/i.test(t) || /\[[^\]]+\]\([^)]+\)/.test(t)) {
    throw new SdkError(field + " must be plain text");
  }
  return t;
}

function q(expr, legend) {
  if (!expr || typeof expr !== "string") throw new SdkError("q() needs expr string");
  var o = { expr: expr };
  if (legend != null) o.legend = String(legend);
  return o;
}

function parseTime(t) {
  if (!t) return "now-1h";
  if (typeof t === "object" && t.from) return t;
  if (typeof t === "string") {
    if (t.indexOf("now") === 0) return { from: t.indexOf("-") > 0 ? t : "now-" + t, to: "now" };
    return { from: "now-" + t, to: "now" };
  }
  throw new SdkError("bad time");
}

function dashboard(opts) {
  if (!opts || !opts.title) throw new SdkError("dashboard needs title");
  var state = {
    title: plain(opts.title, "title"),
    description: plain(opts.description || "", "description"),
    time: parseTime(opts.time || "1h"),
    refresh: opts.refresh || "30s",
    variables: [],
    sections: [],
    notes: [],
    _panelCount: 0,
    _varNames: {},
  };

  function nextId() {
    state._panelCount += 1;
    if (state._panelCount > MAX_PANELS) throw new SdkError("too many panels");
    return "p" + state._panelCount;
  }

  function checkUnit(u) {
    if (!u || !UNITS[u]) throw new SdkError("unknown unit: " + u);
  }

  function checkVar(name) {
    if (!state._varNames[name]) throw new SdkError("unknown variable: " + name);
  }

  function addPanel(section, panel) {
    section.panels.push(panel);
  }

  return {
    variable: function (name, spec) {
      if (state.variables.length >= MAX_VARS) throw new SdkError("too many variables");
      if (!name || !spec) throw new SdkError("variable needs name and spec");
      var displayLabel = spec.title
        ? plain(spec.title, "title")
        : name.charAt(0).toUpperCase() + name.slice(1);
      var v = { name: name, label: displayLabel, multi: !!spec.multi, includeAll: !!spec.all };
      if (spec.metric) {
        v.query = { metric: spec.metric, label: spec.label || "instance" };
      } else if (spec.values) {
        v.values = spec.values;
      } else {
        throw new SdkError("variable needs metric or values");
      }
      state.variables.push(v);
      state._varNames[name] = true;
    },
    section: function (title) {
      var sec = { title: plain(title, "title"), panels: [] };
      state.sections.push(sec);
      return {
        timeseries: function (p) {
          checkUnit(p.unit);
          if (!p.queries || p.queries.length < 1 || p.queries.length > MAX_QUERIES) throw new SdkError("timeseries \"" + p.title + "\" needs 1 to " + MAX_QUERIES + " queries, got " + (p.queries ? p.queries.length : 0) + "; split it into several panels or use one query with `sum by (label)`");
          if (p.repeatBy) checkVar(p.repeatBy);
          if (p.onClick && p.onClick.setVariable) checkVar(p.onClick.setVariable);
          addPanel(sec, {
            id: nextId(),
            type: "timeseries",
            title: plain(p.title, "title"),
            description: plain(p.description || "", "description"),
            unit: p.unit,
            width: p.width != null ? p.width : 12,
            height: p.height != null ? p.height : 8,
            stack: !!p.stack,
            queries: p.queries,
            repeatBy: p.repeatBy || null,
            onClick: p.onClick || null,
            thresholds: p.thresholds || [],
            note: p.note ? plain(p.note, "note") : null,
          });
        },
        stat: function (p) {
          checkUnit(p.unit);
          if (!p.query) throw new SdkError("stat needs query");
          addPanel(sec, {
            id: nextId(),
            type: "stat",
            title: plain(p.title, "title"),
            description: plain(p.description || "", "description"),
            unit: p.unit,
            width: p.width != null ? p.width : 6,
            height: p.height != null ? p.height : 4,
            query: p.query,
            thresholds: p.thresholds || [],
            note: p.note ? plain(p.note, "note") : null,
          });
        },
        gauge: function (p) {
          checkUnit(p.unit);
          if (!p.query) throw new SdkError("gauge needs query");
          addPanel(sec, {
            id: nextId(),
            type: "gauge",
            title: plain(p.title, "title"),
            description: plain(p.description || "", "description"),
            unit: p.unit,
            width: p.width != null ? p.width : 6,
            height: p.height != null ? p.height : 4,
            query: p.query,
            min: p.min != null ? p.min : 0,
            max: p.max != null ? p.max : 1,
            thresholds: p.thresholds || [],
            note: p.note ? plain(p.note, "note") : null,
          });
        },
        bar: function (p) {
          checkUnit(p.unit);
          if (!p.queries || p.queries.length < 1 || p.queries.length > MAX_QUERIES) throw new SdkError("bar \"" + p.title + "\" needs 1 to " + MAX_QUERIES + " queries, got " + (p.queries ? p.queries.length : 0));
          addPanel(sec, {
            id: nextId(),
            type: "bar",
            title: plain(p.title, "title"),
            description: plain(p.description || "", "description"),
            unit: p.unit,
            width: p.width != null ? p.width : 12,
            height: p.height != null ? p.height : 8,
            queries: p.queries,
            horizontal: !!p.horizontal,
            note: p.note ? plain(p.note, "note") : null,
          });
        },
        table: function (p) {
          if (!p.columns || !p.columns.length) throw new SdkError("table needs columns");
          addPanel(sec, {
            id: nextId(),
            type: "table",
            title: plain(p.title, "title"),
            description: plain(p.description || "", "description"),
            width: p.width != null ? p.width : 12,
            height: p.height != null ? p.height : 8,
            columns: p.columns,
            by: p.by || "instance",
            note: p.note ? plain(p.note, "note") : null,
          });
        },
        heatmap: function (p) {
          checkUnit(p.unit);
          if (!p.query) throw new SdkError("heatmap needs query");
          addPanel(sec, {
            id: nextId(),
            type: "heatmap",
            title: plain(p.title, "title"),
            description: plain(p.description || "", "description"),
            unit: p.unit,
            width: p.width != null ? p.width : 12,
            height: p.height != null ? p.height : 8,
            query: p.query,
            note: p.note ? plain(p.note, "note") : null,
          });
        },
        text: function (p) {
          addPanel(sec, {
            id: nextId(),
            type: "text",
            title: plain(p.title, "title"),
            text: plain(p.text || "", "description"),
            width: p.width != null ? p.width : 12,
            height: p.height != null ? p.height : 4,
          });
        },
      };
    },
    note: function (kind, text) {
      if (!NOTE_KINDS[kind]) throw new SdkError("bad note kind");
      state.notes.push({ kind: kind, text: plain(text, "note") });
    },
    build: function () {
      for (var i = 0; i < state.sections.length; i++) {
        var panels = state.sections[i].panels;
        for (var j = 0; j < panels.length; j++) {
          var pan = panels[j];
          if (pan.width < 1 || pan.width > 12) throw new SdkError("panel \"" + pan.title + "\": width " + pan.width + " is out of range, use 1 to 12 (12 = full row)");
          if (pan.height != null && (pan.height < 4 || pan.height > 16)) throw new SdkError("panel \"" + pan.title + "\": height " + pan.height + " is out of range, use 4 to 16");
          if (pan.thresholds) {
            for (var k = 0; k < pan.thresholds.length; k++) {
              if (!COLORS[pan.thresholds[k].color]) throw new SdkError("bad threshold color");
            }
          }
        }
      }
      return {
        version: 1,
        title: state.title,
        description: state.description,
        time: state.time,
        refresh: state.refresh,
        variables: state.variables,
        sections: state.sections,
        notes: state.notes,
      };
    },
  };
}
0;