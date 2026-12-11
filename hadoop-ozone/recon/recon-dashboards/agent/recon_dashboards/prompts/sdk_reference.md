# SDK reference

```js
const d = dashboard({ title, description, time: "1h", refresh: "30s" });
d.variable("datanode", { metric: "...", label: "instance", title: "DataNode", multi: true, all: true });
// Variable `label` on the definition is the toolbar display name: use optional `title`, else the variable name with a capital first letter ("Datanode").
// `label` in the spec is the Prometheus label name on series (usually "instance"); it becomes `query.label`, not the display name.
const s = d.section("Section title");
s.timeseries({ title, description, unit: "ops", width: 12, height: 8, stack: false,
  queries: [q(expr, legend)], repeatBy: "datanode", onClick: { setVariable: "datanode", fromLabel: "instance" } });
s.stat({ title, description, unit, query: q(expr), thresholds: [{ value: 0.9, color: "red" }] });
s.gauge({ title, description, unit, query: q(expr), min: 0, max: 1 });
s.bar({ title, description, unit, queries: [...], horizontal: true });
s.table({ title, description, columns: [{ query: q(expr), label: "Ops/s", unit: "ops" }], by: "instance" });
s.heatmap({ title, description, unit, query: q(expr) });
s.text({ title, text: "plain text only" });
d.note("missing" | "alternative" | "limitation" | "idle", text);
return d.build();
```

Global `facts` has `labels` and `metrics` from the dossier. No fetch, require, or filesystem.

Layout: the grid has 12 columns. `width` is 1 to 12 (12 = a full row, 6 = half, 4 = a third, 3 = a quarter); `height` is 4 to 16 (8 is usual). Never use Grafana's 24-column widths.
