const d = dashboard({
  title: "DataNode read path",
  description: "Short-circuit versus gRPC GetBlock throughput and latency.",
  time: "1h",
  refresh: "30s",
});
d.variable("datanode", {
  metric: "storage_container_metrics_num_get_block",
  label: "instance",
  multi: true,
  all: true,
});
const t = d.section("Throughput");
t.timeseries({
  title: "GetBlock per second: short-circuit",
  description: "Domain-socket path per DataNode.",
  unit: "ops",
  width: 12,
  height: 8,
  queries: [
    q(
      'sum by (instance) (rate(storage_container_metrics_num_local_get_block{instance=~"$datanode"}[1m]))',
      "short-circuit {{instance}}"
    ),
  ],
  repeatBy: "datanode",
  onClick: { setVariable: "datanode", fromLabel: "instance" },
});
t.timeseries({
  title: "GetBlock per second: gRPC",
  description: "Total minus short-circuit per DataNode.",
  unit: "ops",
  width: 12,
  height: 8,
  queries: [
    q(
      'sum by (instance) (rate(storage_container_metrics_num_get_block{instance=~"$datanode"}[1m])) - sum by (instance) (rate(storage_container_metrics_num_local_get_block{instance=~"$datanode"}[1m]))',
      "gRPC {{instance}}"
    ),
  ],
});
const l = d.section("Latency");
l.timeseries({
  title: "GetBlock average latency",
  description: "avg_time is charted without rate().",
  unit: "ns",
  width: 12,
  height: 8,
  queries: [
    q(
      'max by (instance) (storage_container_metrics_latency_ns_get_block_avg_time{instance=~"$datanode"})',
      "{{instance}}"
    ),
  ],
});
return d.build();