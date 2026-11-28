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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.recon.chatbot.ChatbotConfigKeys;
import org.apache.hadoop.ozone.recon.chatbot.ChatbotException;
import org.apache.hadoop.ozone.recon.chatbot.llm.LLMClient;
import org.apache.hadoop.ozone.recon.chatbot.recon.QueryPolicy;
import org.apache.hadoop.ozone.recon.chatbot.recon.ReconApiAllowlist;
import org.apache.hadoop.ozone.recon.chatbot.recon.ReconQueryExecutor;
import org.apache.hadoop.ozone.recon.chatbot.recon.ReconQueryResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/**
 * Tests the Code Mode methods of {@link ChatbotAgent}: program generation and parsing, the
 * single-repair prompt, the guarded tool call, and the summary of a computed value.
 */
@ExtendWith(MockitoExtension.class)
public class TestChatbotAgentCodeMode {

  private static final String EXPORT = "api_v1_containers_unhealthy_export";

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
  public void setUp() {
    OzoneConfiguration conf = new OzoneConfiguration();
    conf.setBoolean(ChatbotConfigKeys.OZONE_RECON_CHATBOT_ENABLED, true);
    conf.setBoolean(ChatbotConfigKeys.OZONE_RECON_CHATBOT_EXEC_REQUIRE_SAFE_SCOPE, true);
    lenient().when(mockReconApiAllowlist.isRegistered(anyString()))
        .thenAnswer(invocation -> !"api_v1_unknown".equals(invocation.getArgument(0)));
    lenient().when(mockLlmToolSpecFactory.getToolSpecs()).thenReturn(Arrays.asList(
        new LLMClient.ToolSpec("api_v1_datanodes", "Lists datanodes.",
            Collections.singletonMap("limit", "integer")),
        new LLMClient.ToolSpec(EXPORT, "Exports unhealthy containers.", Collections.emptyMap())));
    agent = new ChatbotAgent(mockLlmClient, mockReconQueryExecutor, mockReconApiAllowlist,
        mockLlmToolSpecFactory, conf);
  }

  @Test
  public void testExecuteCodeToolCallBecomesProgram() throws Exception {
    when(mockLlmClient.chatCompletion(anyList(), any(), any(), any(), anyList()))
        .thenReturn(executeCode("{\"code\":\"return 1;\"}"));

    ChatbotAgent.CodeGeneration generated = agent.generateCode("how many?", null, null, null, null, null);

    assertTrue(generated.isCode());
    assertEquals("return 1;", generated.getCode());
  }

  @Test
  public void testPromptListsToolsWithoutExportAndOffersOnlyExecuteCode() throws Exception {
    when(mockLlmClient.chatCompletion(anyList(), any(), any(), any(), anyList()))
        .thenReturn(executeCode("{\"code\":\"return 1;\"}"));

    agent.generateCode("how many?", null, null, null, null, null);

    List<LLMClient.ChatMessage> messages = captureMessages(true);
    String system = messages.get(0).getContent();
    assertTrue(system.contains("recon.paginate"));
    assertTrue(system.contains("api_v1_datanodes(limit?: integer)"));
    assertFalse(system.contains("- " + EXPORT + "("));
    assertTrue(system.contains("not available in Code Mode"));
    assertTrue(messages.get(1).getContent().contains("how many?"));
  }

  @Test
  public void testPromptHasResponseTypesAndOnlyTheCodeModeGuideSections() throws Exception {
    when(mockLlmClient.chatCompletion(anyList(), any(), any(), any(), anyList()))
        .thenReturn(executeCode("{\"code\":\"return 1;\"}"));

    agent.generateCode("how many?", null, null, null, null, null);

    String system = captureMessages(true).get(0).getContent();
    assertTrue(system.contains("## Response types"));
    assertTrue(system.contains("operationalState"));
    assertTrue(system.contains("datanodeStorageReport"));
    // Logical and replicated sizes, and every bucket layout, are declared.
    assertTrue(system.contains("sizeWithReplica"));
    for (String layout : new String[] {"FILE_SYSTEM_OPTIMIZED", "OBJECT_STORE", "LEGACY"}) {
      assertTrue(system.contains(layout), layout);
    }
    assertFalse(system.contains(EXPORT + ":"));
    for (String kept : new String[] {"## 1. Global decision framework", "## 4. Global parameter",
        "## 5. High-risk", "## 9. Unsupported"}) {
      assertTrue(system.contains(kept), kept);
    }
    for (String dropped : new String[] {"## Changes made", "## 2. Global behavior", "## 3. Tool index",
        "## 6. Tools", "## 7. Multi-tool", "## 8. Answer-behavior", "## 10. Regression"}) {
      assertFalse(system.contains(dropped), dropped);
    }
    // The whole guide alone is 55,000 characters, so this fails if the prompt grows back to it.
    assertTrue(system.length() < 40_000, "code prompt is " + system.length() + " characters");
  }

  @Test
  public void testGuideSectionsKeepsOnlyRequestedSectionsAndSkipsMissingOnes() {
    String guide = "# Title\n\nintro\n\n## 1. One\nalpha\n### sub\nbeta\n\n## 2. Two\ngamma\n\n## 3. Three\ndelta\n";

    String picked = ChatbotAgent.guideSections(guide, "## 3. ", "## 1. ", "## 9. ");

    assertEquals("## 3. Three\ndelta\n\n## 1. One\nalpha\n### sub\nbeta", picked);
    assertEquals("", ChatbotAgent.guideSections("", "## 1. "));
    assertEquals("## 1. One\nalpha", ChatbotAgent.guideSections("## 1. One\nalpha", "## 1. "));
  }

  @Test
  public void testFencedAsyncWrapperIsStripped() throws Exception {
    when(mockLlmClient.chatCompletion(anyList(), any(), any(), any(), anyList()))
        .thenReturn(text("```js\nasync () => {\n  return await recon.call('api_v1_datanodes', {});\n}\n```"));

    ChatbotAgent.CodeGeneration generated = agent.generateCode("q", null, null, null, null, null);

    assertTrue(generated.isCode());
    assertEquals("return await recon.call('api_v1_datanodes', {});", generated.getCode());
  }

  @Test
  public void testUnwrapCodeHandlesInvokedWrapperAndPlainBody() {
    assertEquals("return 1;", ChatbotAgent.unwrapCode("(async () => { return 1; })();"));
    assertEquals("return 1;", ChatbotAgent.unwrapCode("return 1;"));
  }

  @Test
  public void testPlainTextIsAnAnswer() throws Exception {
    when(mockLlmClient.chatCompletion(anyList(), any(), any(), any(), anyList()))
        .thenReturn(text("Ozone is a distributed object store."));

    ChatbotAgent.CodeGeneration generated = agent.generateCode("What is Ozone?", null, null, null, null, null);

    assertFalse(generated.isCode());
    assertEquals("Ozone is a distributed object store.", generated.getAnswer());
  }

  @Test
  public void testNoSuitableEndpointUsesFallback() throws Exception {
    when(mockLlmClient.chatCompletion(anyList(), any(), any(), any(), anyList()))
        .thenReturn(text("NO_SUITABLE_ENDPOINT"));
    when(mockLlmClient.chatCompletion(anyList(), any(), any(), any(), isNull()))
        .thenReturn(text("I only know Ozone."));

    ChatbotAgent.CodeGeneration generated = agent.generateCode("weather?", null, null, null, null, null);

    assertFalse(generated.isCode());
    assertEquals("I only know Ozone.", generated.getAnswer());
  }

  @Test
  public void testWrongOrMultipleToolCallsAreRejected() throws Exception {
    when(mockLlmClient.chatCompletion(anyList(), any(), any(), any(), anyList()))
        .thenReturn(new LLMClient.LLMResponse("", "m", 1, 1,
            Collections.singletonList(new LLMClient.ToolCallRequest("api_v1_datanodes", "{}"))))
        .thenReturn(new LLMClient.LLMResponse("", "m", 1, 1, Arrays.asList(
            new LLMClient.ToolCallRequest("execute_code", "{\"code\":\"a\"}"),
            new LLMClient.ToolCallRequest("execute_code", "{\"code\":\"b\"}"))));

    assertThrows(ChatbotException.class, () -> agent.generateCode("q", null, null, null, null, null));
    assertThrows(ChatbotException.class, () -> agent.generateCode("q", null, null, null, null, null));
  }

  @Test
  public void testOversizedProgramIsRejected() throws Exception {
    String code = new String(new char[16 * 1024 + 1]).replace('\0', 'x');
    when(mockLlmClient.chatCompletion(anyList(), any(), any(), any(), anyList()))
        .thenReturn(executeCode("{\"code\":\"" + code + "\"}"));

    assertThrows(ChatbotException.class, () -> agent.generateCode("q", null, null, null, null, null));
  }

  @Test
  public void testRepairPromptCarriesCappedPreviousAttempt() throws Exception {
    when(mockLlmClient.chatCompletion(anyList(), any(), any(), any(), anyList()))
        .thenReturn(executeCode("{\"code\":\"return 2;\"}"));
    String hugeError = new String(new char[20_000]).replace('\0', 'e');

    agent.generateCode("q", null, null, null, "return 1;", hugeError);

    String user = captureMessages(true).get(1).getContent();
    assertTrue(user.contains("PREVIOUS ATTEMPT FAILED"));
    assertTrue(user.contains("return 1;"));
    assertTrue(user.length() < 6_000);
  }

  @Test
  public void testRunCodeToolUsesCodePolicy() throws Exception {
    Map<String, String> params = new HashMap<>();
    params.put("limit", "10");
    ReconQueryResult expected = new ReconQueryResult(JsonNodeFactory.instance.objectNode(), 0, false, 10);
    when(mockReconQueryExecutor.execute("api_v1_datanodes", params, QueryPolicy.CODE)).thenReturn(expected);

    assertEquals(expected, agent.runCodeTool("api_v1_datanodes", params));
  }

  @Test
  public void testRunCodeToolBlocksExportUnknownAndUnscopedListKeys() throws Exception {
    assertThrows(IllegalArgumentException.class, () -> agent.runCodeTool(EXPORT, new HashMap<>()));
    assertThrows(IllegalArgumentException.class, () -> agent.runCodeTool("api_v1_unknown", new HashMap<>()));
    assertThrows(IllegalArgumentException.class, () -> agent.runCodeTool(" ", new HashMap<>()));
    Map<String, String> unscoped = new HashMap<>();
    unscoped.put("startPrefix", "/vol1");
    assertThrows(IllegalArgumentException.class, () -> agent.runCodeTool("api_v1_keys_listKeys", unscoped));
    verify(mockReconQueryExecutor, never()).execute(anyString(), anyMap(), any(QueryPolicy.class));
  }

  @Test
  public void testRunCodeToolNeedsAPositiveContainerIdForContainerKeys() throws Exception {
    assertThrows(IllegalArgumentException.class, () -> agent.runCodeTool("api_v1_containers_keys", new HashMap<>()));
    Map<String, String> zero = new HashMap<>();
    zero.put("containerId", "0");
    assertThrows(IllegalArgumentException.class, () -> agent.runCodeTool("api_v1_containers_keys", zero));
    verify(mockReconQueryExecutor, never()).execute(anyString(), anyMap(), any(QueryPolicy.class));

    Map<String, String> valid = new HashMap<>();
    valid.put("containerId", "5");
    agent.runCodeTool("api_v1_containers_keys", valid);
    verify(mockReconQueryExecutor).execute("api_v1_containers_keys", valid, QueryPolicy.CODE);
  }

  @Test
  public void testSummaryPromptHoldsComputedValueAndNoSampleClaim() throws Exception {
    when(mockLlmClient.chatCompletion(anyList(), any(), any(), any(), isNull())).thenReturn(text("Three."));
    JsonNode value = JsonNodeFactory.instance.objectNode().put("total", 3);

    String summary = agent.summarizeCodeResult("how many?", value, false, false, null, null);

    assertEquals("Three.", summary);
    String user = captureMessages(false).get(1).getContent();
    assertTrue(user.contains("code_result"));
    assertTrue(user.contains("\"total\":3"));
    assertTrue(user.contains("computedByProgram"));
    assertFalse(user.contains("truncationNote"));
  }

  @Test
  public void testPartialSummaryTellsModelTheAnswerIsPartial() throws Exception {
    when(mockLlmClient.chatCompletion(anyList(), any(), any(), any(), isNull())).thenReturn(text("Partly."));

    agent.summarizeCodeResult("how many?", JsonNodeFactory.instance.numberNode(1), true, false, null, null);

    String user = captureMessages(false).get(1).getContent();
    assertTrue(user.contains("truncationNote"));
    assertTrue(user.contains("\"truncated\":true"));
  }

  @Test
  public void testUnreadPagesSummaryTellsModelCountsAreLowerBounds() throws Exception {
    when(mockLlmClient.chatCompletion(anyList(), any(), any(), any(), isNull())).thenReturn(text("At least."));

    agent.summarizeCodeResult("how many?", JsonNodeFactory.instance.numberNode(1), false, true, null, null);

    String user = captureMessages(false).get(1).getContent();
    assertTrue(user.contains("unreadPagesNote"));
    assertTrue(user.contains("lower bound"));
    assertFalse(user.contains("truncationNote"));
  }

  // ── helpers ────────────────────────────────────────────────────────────────

  private List<LLMClient.ChatMessage> captureMessages(boolean withTools) throws Exception {
    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<LLMClient.ChatMessage>> captor = ArgumentCaptor.forClass(List.class);
    verify(mockLlmClient).chatCompletion(captor.capture(), any(), any(), any(),
        withTools ? anyList() : isNull());
    return new ArrayList<>(captor.getValue());
  }

  private static LLMClient.LLMResponse text(String content) {
    return new LLMClient.LLMResponse(content, "test-model", 10, 20, null);
  }

  private static LLMClient.LLMResponse executeCode(String argsJson) {
    return new LLMClient.LLMResponse("", "test-model", 10, 20,
        Collections.singletonList(new LLMClient.ToolCallRequest("execute_code", argsJson)));
  }
}
