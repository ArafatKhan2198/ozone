/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hadoop.ozone.recon.metrics;

import static org.apache.ozone.test.MetricsAsserts.getLongCounter;
import static org.apache.ozone.test.MetricsAsserts.getMetrics;
import static org.assertj.core.api.Assertions.assertThat;

import org.apache.hadoop.metrics2.MetricsRecordBuilder;
import org.apache.hadoop.ozone.recon.metrics.ChatbotMetrics.Counter;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link ChatbotMetrics}.
 */
class TestChatbotMetrics {

  @Test
  void testCountersIncrementAndAreExposed() {
    ChatbotMetrics metrics = new ChatbotMetrics();

    metrics.increment(Counter.CODE_GENERATE_REQUESTS);
    metrics.increment(Counter.CODE_GENERATE_REQUESTS);
    metrics.increment(Counter.CODE_REJECTED_BUDGET);
    metrics.add(Counter.CODE_TOOL_LATENCY_MS_TOTAL, 42L);

    MetricsRecordBuilder builder = getMetrics(metrics);
    assertThat(getLongCounter("CodeGenerateRequests", builder)).isEqualTo(2L);
    assertThat(getLongCounter("CodeRejectedBudget", builder)).isEqualTo(1L);
    assertThat(getLongCounter("CodeToolLatencyMsTotal", builder)).isEqualTo(42L);
    assertThat(getLongCounter("CodeSummarizePartial", builder)).isEqualTo(0L);
  }

  @Test
  void testRegisterTwiceReplacesTheSourceAndUnregisterIsSafe() {
    ChatbotMetrics first = new ChatbotMetrics();
    ChatbotMetrics second = new ChatbotMetrics();

    first.register();
    second.register();
    second.unregister();
    second.unregister();

    assertThat(second.get(Counter.CODE_TOOL_CALLS)).isEqualTo(0L);
  }

  @Test
  void testMetricNamesCarryNoRequestData() {
    // Names are fixed by the enum, so a question, program or argument can never become a name.
    for (Counter counter : Counter.values()) {
      assertThat(counter.name()).matches("CODE_[A-Z_]+");
    }
  }
}
