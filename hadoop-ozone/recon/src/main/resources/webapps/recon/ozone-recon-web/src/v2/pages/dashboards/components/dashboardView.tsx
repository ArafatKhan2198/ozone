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

import React, { useEffect, useRef, useState } from 'react';
import { Alert, Col, Collapse, Empty, Row, Skeleton, Typography } from 'antd';
import { useDashboard } from '@/v2/pages/dashboards/dashboardContext';
import PanelFrame from '@/v2/pages/dashboards/components/panelFrame';
import { LIMITS } from '@/v2/constants/dashboards.constants';

function colSpans(width: number): { lg: number; md: number; xs: number } {
  const lg = Math.min(24, (width ?? 12) * 2);
  const md = (width ?? 12) <= 6 ? 12 : 24;
  return { lg, md, xs: 24 };
}

const LazyPanel: React.FC<{
  panel: import('@/v2/types/dashboards.types').Panel;
  titleSuffix?: string;
  variableOverrides?: Record<string, string[]>;
}> = ({ panel, titleSuffix, variableOverrides }) => {
  const ref = useRef<HTMLDivElement>(null);
  const [visible, setVisible] = useState(false);
  useEffect(() => {
    const el = ref.current;
    if (!el) return undefined;
    const obs = new IntersectionObserver(([e]) => setVisible(e.isIntersecting), { rootMargin: '200px' });
    obs.observe(el);
    return () => obs.disconnect();
  }, []);
  return (
    <div ref={ref}>
      <PanelFrame panel={panel} titleSuffix={titleSuffix} variableOverrides={variableOverrides} visible={visible} />
    </div>
  );
};

const DashboardView: React.FC = () => {
  const { state, dispatch } = useDashboard();
  const def = state.definition;
  if (!def) return null;

  const hasMissing = (state.meta?.notes ?? def.notes ?? []).some((n) => n.kind === 'missing');

  return (
    <div>
      {state.prometheusDown && (
        <Alert type="error" message="Prometheus is not configured or unreachable." style={{ marginBottom: 16 }} />
      )}
      {hasMissing && (
        <Alert
          type="info"
          message="Some requested metrics are missing. Open Notes for details."
          style={{ marginBottom: 16 }}
        />
      )}
      <Collapse
        destroyInactivePanel
        activeKey={def.sections.filter((s) => !state.sectionCollapsed[s.title]).map((s) => s.title)}
        onChange={(keys) => {
          const open = new Set(Array.isArray(keys) ? keys : [keys]);
          def.sections.forEach((s) => {
            if (open.has(s.title) === !!state.sectionCollapsed[s.title]) {
              dispatch({ type: 'TOGGLE_SECTION', title: s.title });
            }
          });
        }}
      >
        {def.sections.map((sec) => {
          return (
            <Collapse.Panel header={sec.title} key={sec.title}>
              <Row gutter={[16, 16]}>
                {sec.panels.flatMap((panel) => {
                  const spans = colSpans(panel.width ?? 12);
                  if (!panel.repeatBy) {
                    return (
                      <Col key={panel.id} lg={spans.lg} md={spans.md} xs={spans.xs}>
                        <LazyPanel panel={panel} />
                      </Col>
                    );
                  }
                  const opts = state.options[panel.repeatBy] ?? [];
                  const selected = state.variables[panel.repeatBy]?.length
                    ? state.variables[panel.repeatBy]
                    : opts;
                  if (!selected.length) {
                    const loaded = state.options[panel.repeatBy] !== undefined;
                    return [
                      <Col key={`${panel.id}-none`} span={24}>
                        {loaded ? (
                          <Empty description={`No values for ${panel.repeatBy}`} image={Empty.PRESENTED_IMAGE_SIMPLE} />
                        ) : (
                          <Skeleton active paragraph={{ rows: 2 }} />
                        )}
                      </Col>,
                    ];
                  }
                  const copies = selected.slice(0, LIMITS.MAX_REPEAT);
                  const rows = copies.map((val) => (
                    <Col key={`${panel.id}-${val}`} lg={spans.lg} md={spans.md} xs={spans.xs}>
                      <LazyPanel
                        panel={panel}
                        titleSuffix={val}
                        variableOverrides={{ [panel.repeatBy!]: [val] }}
                      />
                    </Col>
                  ));
                  if (selected.length > LIMITS.MAX_REPEAT) {
                    rows.push(
                      <Col key={`${panel.id}-more`} span={24}>
                        <Typography.Text>{`+${selected.length - LIMITS.MAX_REPEAT} more, narrow the filter.`}</Typography.Text>
                      </Col>,
                    );
                  }
                  return rows;
                })}
              </Row>
            </Collapse.Panel>
          );
        })}
      </Collapse>
    </div>
  );
};

export default DashboardView;