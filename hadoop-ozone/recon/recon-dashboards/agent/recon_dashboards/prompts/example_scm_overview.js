const d = dashboard({
  title: "SCM overview",
  description: "Container and safemode signals from SCM.",
  time: "1h",
});
d.variable("scm", {
  metric: "scm_container_metrics_num_open_containers",
  label: "instance",
  multi: true,
  all: true,
});
const s = d.section("Containers");
s.stat({
  title: "Open containers",
  description: "Same on every SCM; max across HA.",
  unit: "short",
  query: q('max(scm_container_metrics_num_open_containers{instance=~"$scm"})'),
  width: 6,
});
s.timeseries({
  title: "Open containers over time",
  unit: "short",
  width: 12,
  height: 6,
  queries: [q('max(scm_container_metrics_num_open_containers{instance=~"$scm"})')],
});
return d.build();