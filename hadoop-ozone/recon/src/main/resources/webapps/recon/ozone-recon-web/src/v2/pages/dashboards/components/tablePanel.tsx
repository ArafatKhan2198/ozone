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

import React from 'react';
import { Table } from 'antd';
import type { Panel } from '@/v2/types/dashboards.types';
import type { PromVector } from '@/v2/pages/dashboards/utils/queryClient';
import { formatValue } from '@/v2/pages/dashboards/utils/units';

type Row = {
  key: string;
  [field: string]: string | number;
};

type Props = {
  panel: Panel;
  columnsData: PromVector[];
};

const TablePanel: React.FC<Props> = ({ panel, columnsData }) => {
  const by = panel.by || 'instance';
  const labelSet = new Set<string>();
  columnsData.forEach((col) => {
    col.data?.result?.forEach((r) => {
      if (r.metric[by]) labelSet.add(r.metric[by]);
    });
  });
  const rows: Row[] = [...labelSet].map((label) => {
    const row: Row = { key: label, [by]: label };
    panel.columns?.forEach((col, i) => {
      const hit = columnsData[i]?.data?.result?.find((r) => r.metric[by] === label);
      const val = hit ? parseFloat(hit.value[1]) : NaN;
      const numKey = `${col.label}__num`;
      row[numKey] = Number.isNaN(val) ? -Infinity : val;
      row[col.label] = formatValue(col.unit || panel.unit, val);
    });
    return row;
  });
  const cols = [
    {
      title: by,
      dataIndex: by,
      key: by,
      sorter: (a: Row, b: Row) => String(a[by]).localeCompare(String(b[by])),
    },
    ...(panel.columns ?? []).map((c) => {
      const numKey = `${c.label}__num`;
      return {
        title: c.label,
        dataIndex: c.label,
        key: c.label,
        sorter: (a: Row, b: Row) => (Number(a[numKey]) - Number(b[numKey])),
      };
    }),
  ];
  return <Table size="small" pagination={false} columns={cols} dataSource={rows} />;
};

export default TablePanel;