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

package org.apache.hadoop.ozone.recon.chatbot.agent;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.util.Collections;
import java.util.Map;
import org.apache.hadoop.hdds.HddsUtils;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.recon.chatbot.ChatbotConfigKeys;
import org.apache.hadoop.ozone.recon.chatbot.llm.LLMClient;
import org.apache.hadoop.ozone.recon.chatbot.recon.ReconApiAllowlist;
import org.apache.hadoop.ozone.recon.chatbot.recon.ReconQueryExecutor;
import org.apache.hadoop.ozone.recon.chatbot.recon.ReconQueryResult;
import org.apache.ozone.test.GenericTestUtils.LogCapturer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/**
 * Log hygiene of {@link ChatbotAgent}: text that comes from the question or the model must not
 * reach INFO or WARN verbatim, and a model-supplied tool name cannot forge a log line.
 */
@ExtendWith(MockitoExtension.class)
public class TestChatbotLogHygiene {

  private static final String CANARY = "canary-6f1d2c-do-not-log";

  @Mock
  private LLMClient mockLlmClient;

  @Mock
  private ReconQueryExecutor mockReconQueryExecutor;

  @Mock
  private ReconApiAllowlist mockReconApiAllowlist;

  @Mock
  private LlmToolSpecFactory mockLlmToolSpecFactory;

  private ChatbotAgent agent;

  @BeforeEach
  public void setUp() throws Exception {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(ChatbotConfigKeys.OZONE_RECON_CHATBOT_ENABLED, true);
    lenient().when(mockReconQueryExecutor.execute(anyString(), anyMap()))
        .thenReturn(new ReconQueryResult(JsonNodeFactory.instance.objectNode(), 0, false, 1000));
    agent = new ChatbotAgent(mockLlmClient, mockReconQueryExecutor, mockReconApiAllowlist,
        mockLlmToolSpecFactory, conf);
  }

  @Test
  public void testMalformedToolArgumentsAreNotLogged() throws Exception {
    when(mockReconApiAllowlist.isRegistered("api_v1_datanodes")).thenReturn(true);
    when(mockLlmClient.chatCompletion(anyList(), any(), any(), any(), anyList()))
        .thenReturn(toolCall("api_v1_datanodes", "{\"startPrefix\": \"" + CANARY + "\" oops"));
    when(mockLlmClient.chatCompletion(anyList(), any(), any(), any(), isNull()))
        .thenReturn(new LLMClient.LLMResponse("done", "test-model", 1, 1, null));

    try (LogCapturer logs = LogCapturer.captureLogs(ChatbotAgent.class)) {
      agent.processQuery("How many datanodes?", null, null);
      assertThat(logs.getOutput()).contains("Failed to parse native tool call arguments");
      assertThat(logs.getOutput()).doesNotContain(CANARY);
    }
  }

  @Test
  public void testSingleToolCallLogsRecordCountersLikeTheMultiToolPath() throws Exception {
    when(mockReconApiAllowlist.isRegistered("api_v1_datanodes")).thenReturn(true);
    when(mockLlmClient.chatCompletion(anyList(), any(), any(), any(), anyList()))
        .thenReturn(toolCall("api_v1_datanodes", "{}"));
    when(mockLlmClient.chatCompletion(anyList(), any(), any(), any(), isNull()))
        .thenReturn(new LLMClient.LLMResponse("done", "test-model", 1, 1, null));

    try (LogCapturer logs = LogCapturer.captureLogs(ChatbotAgent.class)) {
      agent.processQuery("How many datanodes?", null, null);
      assertThat(logs.getOutput())
          .contains("Recon API call completed: toolName=api_v1_datanodes, records=0, truncated=false");
    }
  }

  @Test
  public void testModelToolNameCannotForgeLogLines() throws Exception {
    String hostile = "api_v1_nope\nINFO forged line " + CANARY + CANARY + CANARY + CANARY;
    when(mockReconApiAllowlist.isRegistered(anyString())).thenReturn(false);
    when(mockLlmClient.chatCompletion(anyList(), any(), any(), any(), anyList()))
        .thenReturn(toolCall(hostile, "{}"));

    try (LogCapturer logs = LogCapturer.captureLogs(ChatbotAgent.class)) {
      agent.processQuery("How many datanodes?", null, null);
      assertThat(logs.getOutput()).contains("Blocked disallowed toolName");
      assertThat(logs.getOutput()).doesNotContain("\nINFO forged line");
      assertThat(logs.getOutput()).doesNotContain(CANARY + CANARY + CANARY + CANARY);
    }
  }

  @Test
  public void testSafeForLogReplacesControlCharactersAndCapsLength() {
    assertThat(ChatbotUtils.safeForLog("a\r\nb\tc")).isEqualTo("a??b?c");
    assertThat(ChatbotUtils.safeForLog(null)).isEqualTo("null");
    assertThat(ChatbotUtils.safeForLog("x".repeat(200))).hasSize(64 + 3).endsWith("...");
    assertThat(ChatbotUtils.safeForLog("api_v1_datanodes")).isEqualTo("api_v1_datanodes");
  }

  @Test
  public void testPlaintextApiKeysAreRedactedInTheStartupConfigDump() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.set(ChatbotConfigKeys.OZONE_RECON_CHATBOT_GATEWAY_API_KEY, CANARY);
    conf.set(ChatbotConfigKeys.OZONE_RECON_CHATBOT_OPENAI_API_KEY, CANARY);
    conf.set(ChatbotConfigKeys.OZONE_RECON_CHATBOT_GATEWAY_BASE_URL, "http://gateway");
    ChatbotConfigKeys.redactApiKeysInLogs(conf);

    Map<String, String> logged = HddsUtils.processForLogging(conf);
    assertThat(logged.get(ChatbotConfigKeys.OZONE_RECON_CHATBOT_GATEWAY_API_KEY)).doesNotContain(CANARY);
    assertThat(logged.get(ChatbotConfigKeys.OZONE_RECON_CHATBOT_OPENAI_API_KEY)).doesNotContain(CANARY);
    assertThat(logged.get(ChatbotConfigKeys.OZONE_RECON_CHATBOT_GATEWAY_BASE_URL)).isEqualTo("http://gateway");
  }

  private LLMClient.LLMResponse toolCall(String name, String argsJson) {
    return new LLMClient.LLMResponse("", "test-model", 10, 20,
        Collections.singletonList(new LLMClient.ToolCallRequest(name, argsJson)));
  }
}
