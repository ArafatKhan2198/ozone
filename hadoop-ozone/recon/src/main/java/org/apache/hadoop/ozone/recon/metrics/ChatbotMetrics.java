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

import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.hdds.annotation.InterfaceAudience;
import org.apache.hadoop.metrics2.MetricsCollector;
import org.apache.hadoop.metrics2.MetricsInfo;
import org.apache.hadoop.metrics2.MetricsRecordBuilder;
import org.apache.hadoop.metrics2.MetricsSource;
import org.apache.hadoop.metrics2.annotation.Metrics;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.metrics2.lib.Interns;
import org.apache.hadoop.ozone.OzoneConsts;

/**
 * Counters for the Recon AI Assistant's Code Mode. Names carry no question text, program text,
 * tool arguments or hashes. Average tool latency is {@code CodeToolLatencyMsTotal / CodeToolCalls}.
 */
@InterfaceAudience.Private
@Metrics(about = "Recon Chatbot Metrics", context = OzoneConsts.OZONE)
public final class ChatbotMetrics implements MetricsSource {

  private static final String SOURCE_NAME = ChatbotMetrics.class.getSimpleName();

  /** One monotonically increasing counter. */
  public enum Counter {
    CODE_GENERATE_REQUESTS("CodeGenerateRequests", "Code Mode generate requests, including repairs"),
    CODE_REPAIR_REQUESTS("CodeRepairRequests", "Code Mode generate requests that repair a failed program"),
    CODE_PROGRAMS_ISSUED("CodeProgramsIssued", "Programs handed to the browser"),
    CODE_TOOL_CALLS("CodeToolCalls", "Code Mode tool calls that reached a Recon API"),
    CODE_TOOL_CALL_FAILURES("CodeToolCallFailures", "Code Mode tool calls that failed on the server"),
    CODE_TOOL_LATENCY_MS_TOTAL("CodeToolLatencyMsTotal", "Total time spent in Code Mode tool calls in milliseconds"),
    CODE_REJECTED_BUDGET("CodeRejectedBudget", "Tool calls refused because an execution budget was spent"),
    CODE_REJECTED_CONCURRENCY("CodeRejectedConcurrency", "Tool calls refused because no permit freed up in time"),
    CODE_REJECTED_RUN_LIMIT("CodeRejectedRunLimit", "Generate requests refused by the per-user run limit"),
    CODE_REJECTED_TOO_LARGE("CodeRejectedTooLarge", "Tool results or summarize bodies over the size cap"),
    CODE_REJECTED_INVALID("CodeRejectedInvalid", "Tool calls refused as invalid: unknown tool or bad arguments"),
    CODE_SUMMARIZE_REQUESTS("CodeSummarizeRequests", "Code Mode summarize requests"),
    CODE_SUMMARIZE_PARTIAL("CodeSummarizePartial", "Summaries of runs that hit a budget");

    private final MetricsInfo info;

    Counter(String name, String description) {
      this.info = Interns.info(name, description);
    }
  }

  private final Map<Counter, AtomicLong> counters = new EnumMap<>(Counter.class);

  public ChatbotMetrics() {
    for (Counter counter : Counter.values()) {
      counters.put(counter, new AtomicLong());
    }
  }

  /** Registers the source; an earlier registration under the same name is replaced. */
  public void register() {
    DefaultMetricsSystem.instance().unregisterSource(SOURCE_NAME);
    DefaultMetricsSystem.instance().register(SOURCE_NAME, "Recon Chatbot Metrics", this);
  }

  public void unregister() {
    DefaultMetricsSystem.instance().unregisterSource(SOURCE_NAME);
  }

  public void increment(Counter counter) {
    counters.get(counter).incrementAndGet();
  }

  public void add(Counter counter, long delta) {
    counters.get(counter).addAndGet(delta);
  }

  public long get(Counter counter) {
    return counters.get(counter).get();
  }

  @Override
  public void getMetrics(MetricsCollector collector, boolean all) {
    MetricsRecordBuilder builder = collector.addRecord(SOURCE_NAME);
    for (Counter counter : Counter.values()) {
      builder.addCounter(counter.info, get(counter));
    }
  }
}
