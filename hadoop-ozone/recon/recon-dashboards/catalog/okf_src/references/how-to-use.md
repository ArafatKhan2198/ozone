---
type: Reference
title: How to use this bundle
description: Read first. Which page to open for a dashboard request, how to read trust and the Never update tables, and how to follow links.
tags: [guide, start]
x-ozone-aliases: [start, how to, find metric, which page, trust, reviewed, never update]
generated: { by: "claude-code/claude-sonnet-4-6", at: "2026-12-10T00:00:00Z" }
status: stable
---

# Find the right pages

1. Read the root `index.md`. Every line says what a page is for and lists the words users type for it.
2. For a request that names a task ("DataNode read path", "SCM safe mode"), open the **topic** page first. A topic lists the right metrics across groups, the traps, and tested example queries. Its `Opens:` list names the group pages behind it.
3. For a request that names one thing ("S3 PutObject errors"), open the **group** page of the service that reports it. A group page lists every metric with its kind, unit, meaning and how to chart it.
4. Follow **See also** on a page when the question crosses groups. A related group is linked when its metrics are `related` or a subset of this group's metrics.
5. Open at most 4 pages for one request. Prefer a topic plus one or two group pages.

# Read trust

* **Trust** column: `reviewed` means the entry was checked against the code by an independent pass. `unreviewed (medium)` was written from the code but not re-checked. `unresolved` could not be decided: say so on the dashboard instead of guessing.
* A page with `status: draft` is mostly unreviewed (the RocksDB pages). Use it, but prefer a reviewed page for the same question.
* The `verified` header says who checked the page text. Only `human:` entries mean a person reviewed it.

# Never update

Each group page has a **Never update** table: metrics that exist in Prometheus but nothing updates. They stay 0. Do not chart them. Say on the dashboard if the user asked for one of them.

# Names

Prometheus names are the catalog keys, plus a suffix for Hadoop rate metrics. See [naming](naming.md) and [Hadoop metric suffixes](hadoop-stats.md). Charting rules are in [charting rules](charting-rules.md).
