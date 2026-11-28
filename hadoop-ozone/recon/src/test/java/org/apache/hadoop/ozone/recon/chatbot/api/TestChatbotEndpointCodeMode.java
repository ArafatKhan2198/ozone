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

package org.apache.hadoop.ozone.recon.chatbot.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.security.Principal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.core.Response;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.recon.chatbot.ChatbotConfigKeys;
import org.apache.hadoop.ozone.recon.chatbot.agent.ChatbotAgent;
import org.apache.hadoop.ozone.recon.chatbot.agent.ChatbotAgent.CodeGeneration;
import org.apache.hadoop.ozone.recon.chatbot.llm.LLMClient;
import org.apache.hadoop.ozone.recon.chatbot.recon.ReconQueryResult;
import org.apache.hadoop.ozone.recon.metrics.ChatbotMetrics;
import org.apache.hadoop.ozone.recon.metrics.ChatbotMetrics.Counter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/**
 * Tests the Code Mode routes of {@link ChatbotEndpoint}: the feature flag, execution ids bound to
 * the caller, per-execution budgets, size limits and the single repair.
 */
@ExtendWith(MockitoExtension.class)
public class TestChatbotEndpointCodeMode {

  @Mock
  private ChatbotAgent mockAgent;

  @Mock
  private LLMClient mockLlmClient;

  @Mock
  private HttpServletRequest alice;

  @Mock
  private HttpServletRequest bob;

  private ChatbotEndpoint endpoint;
  private OzoneConfiguration conf;

  @BeforeEach
  public void setUp() {
    conf = new OzoneConfiguration();
    conf.setBoolean(ChatbotConfigKeys.OZONE_RECON_CHATBOT_ENABLED, true);
    conf.setBoolean(ChatbotConfigKeys.OZONE_RECON_CHATBOT_CODE_MODE_ENABLED, true);
    conf.setInt(ChatbotConfigKeys.OZONE_RECON_CHATBOT_THREAD_POOL_SIZE, 2);
    conf.setInt(ChatbotConfigKeys.OZONE_RECON_CHATBOT_MAX_QUEUE_SIZE, 4);
    conf.setLong(ChatbotConfigKeys.OZONE_RECON_CHATBOT_REQUEST_TIMEOUT_MS, 30_000L);
    endpoint = new ChatbotEndpoint(mockAgent, mockLlmClient, conf);
  }

  @AfterEach
  public void tearDown() {
    endpoint.shutdown();
  }

  @Test
  public void testRoutesReturnNotFoundWhenFlagOff() {
    conf.setBoolean(ChatbotConfigKeys.OZONE_RECON_CHATBOT_CODE_MODE_ENABLED, false);

    assertEquals(404, endpoint.codeGenerate(generateRequest("q"), null).getStatus());
    assertEquals(404, endpoint.codeTool(toolRequest("id", "api_v1_datanodes"), null).getStatus());
    assertEquals(404, endpoint.codeSummarize(summarizeRequest("id", number(1)), null).getStatus());
    assertEquals(false, healthBody().get("codeModeEnabled"));
  }

  @Test
  public void testHealthReportsCodeModeEnabled() {
    assertEquals(true, healthBody().get("codeModeEnabled"));
  }

  @Test
  public void testGenerateRejectsBlankQuery() {
    assertEquals(400, endpoint.codeGenerate(generateRequest(" "), null).getStatus());
  }

  @Test
  public void testGenerateReturnsProgramAndExecutionId() throws Exception {
    when(mockAgent.generateCode(eq("how many?"), isNull(), isNull(), any(), isNull(), isNull()))
        .thenReturn(CodeGeneration.ofCode("return 1;"));

    Response response = endpoint.codeGenerate(generateRequest("how many?"), null);

    Map<String, Object> body = body(response);
    assertEquals(200, response.getStatus());
    assertEquals("code", body.get("kind"));
    assertEquals("return 1;", body.get("code"));
    assertTrue(((String) body.get("executionId")).matches("[0-9a-f]{32}"));
  }

  @Test
  public void testGenerateReturnsAnswerWithoutExecutionId() throws Exception {
    when(mockAgent.generateCode(anyString(), any(), any(), any(), any(), any()))
        .thenReturn(CodeGeneration.ofAnswer("Ozone is storage."));

    Map<String, Object> body = body(endpoint.codeGenerate(generateRequest("What is Ozone?"), null));

    assertEquals("answer", body.get("kind"));
    assertEquals("Ozone is storage.", body.get("response"));
    assertFalse(body.containsKey("executionId"));
  }

  @Test
  public void testToolRejectsUnknownExecution() {
    assertEquals(404, endpoint.codeTool(toolRequest("nope", "api_v1_datanodes"), null).getStatus());
  }

  @Test
  public void testToolRejectsOtherUsersExecution() throws Exception {
    when(alice.getUserPrincipal()).thenReturn(principal("alice"));
    when(bob.getUserPrincipal()).thenReturn(principal("bob"));
    String id = issue(alice);

    assertEquals(403, endpoint.codeTool(toolRequest(id, "api_v1_datanodes"), bob).getStatus());
    verify(mockAgent, never()).runCodeTool(anyString(), anyMap());
  }

  @Test
  public void testToolRejectsNestedArgs() throws Exception {
    String id = issue(null);
    CodeToolArgs nested = new CodeToolArgs(id, "api_v1_datanodes");
    nested.args.put("filter", Collections.singletonMap("a", "b"));

    assertEquals(400, endpoint.codeTool(nested.toRequest(), null).getStatus());
    verify(mockAgent, never()).runCodeTool(anyString(), anyMap());
  }

  @Test
  public void testToolReturnsDataNextAndCounts() throws Exception {
    String id = issue(null);
    ObjectNode next = JsonNodeFactory.instance.objectNode().put("param", "prevKey").put("value", 5);
    when(mockAgent.runCodeTool(eq("api_v1_containers"), anyMap()))
        .thenReturn(new ReconQueryResult(JsonNodeFactory.instance.objectNode().put("x", 1), 2, true, 2, next));

    Response response = endpoint.codeTool(toolRequest(id, "api_v1_containers"), null);

    Map<String, Object> body = body(response);
    assertEquals(200, response.getStatus());
    assertEquals(next, body.get("next"));
    assertEquals(true, body.get("truncated"));
    assertEquals(2, body.get("recordsProcessed"));
  }

  @Test
  public void testToolMapsInvalidCallToBadRequest() throws Exception {
    String id = issue(null);
    when(mockAgent.runCodeTool(anyString(), anyMap())).thenThrow(new IllegalArgumentException("not allowed"));

    Response response = endpoint.codeTool(toolRequest(id, "api_v1_other"), null);

    assertEquals(400, response.getStatus());
    assertEquals("not allowed", body(response).get("error"));
  }

  @Test
  public void testToolReturns413ForOversizedData() throws Exception {
    String id = issue(null);
    ObjectNode big = JsonNodeFactory.instance.objectNode();
    big.put("blob", new String(new char[16 * 1024 * 1024 + 1]).replace('\0', 'x'));
    when(mockAgent.runCodeTool(anyString(), anyMap())).thenReturn(new ReconQueryResult(big, 1, false, 1000));

    assertEquals(413, endpoint.codeTool(toolRequest(id, "api_v1_datanodes"), null).getStatus());
  }

  @Test
  public void testToolReturns429WhenCallBudgetIsSpent() throws Exception {
    String id = issue(null);
    when(mockAgent.runCodeTool(anyString(), anyMap())).thenReturn(emptyResult());
    for (int i = 0; i < CodeModeLedger.MAX_CALLS; i++) {
      assertEquals(200, endpoint.codeTool(toolRequest(id, "api_v1_datanodes"), null).getStatus());
    }

    Response response = endpoint.codeTool(toolRequest(id, "api_v1_datanodes"), null);

    assertEquals(429, response.getStatus());
    assertEquals(true, body(response).get("truncated"));
  }

  @Test
  public void testSummarizeUsesStoredQueryAndNotPartialByDefault() throws Exception {
    String id = issue(null);
    JsonNode value = JsonNodeFactory.instance.objectNode().put("total", 3);
    when(mockAgent.summarizeCodeResult("how many?", value, false, false, null, null)).thenReturn("Three.");

    Response response = endpoint.codeSummarize(summarizeRequest(id, value), null);

    assertEquals(200, response.getStatus());
    assertEquals("Three.", ((ChatbotEndpoint.ChatResponse) response.getEntity()).getResponse());
    assertEquals(false, ((ChatbotEndpoint.ChatResponse) response.getEntity()).getPartial());
  }

  @Test
  public void testSummarizeIsPartialAfterBudgetHit() throws Exception {
    String id = issue(null);
    when(mockAgent.runCodeTool(anyString(), anyMap())).thenReturn(emptyResult());
    for (int i = 0; i <= CodeModeLedger.MAX_CALLS; i++) {
      endpoint.codeTool(toolRequest(id, "api_v1_datanodes"), null);
    }
    JsonNode value = number(1);
    when(mockAgent.summarizeCodeResult("how many?", value, true, false, null, null)).thenReturn("Partial.");

    Response response = endpoint.codeSummarize(summarizeRequest(id, value), null);
    assertEquals(200, response.getStatus());
    assertEquals(true, ((ChatbotEndpoint.ChatResponse) response.getEntity()).getPartial());
  }

  @Test
  public void testSummarizeIsPartialWhenAFullPageIsNeverFollowed() throws Exception {
    String id = issue(null);
    ObjectNode next = JsonNodeFactory.instance.objectNode().put("param", "prevKey").put("value", "b999");
    when(mockAgent.runCodeTool(eq("api_v1_buckets"), anyMap()))
        .thenReturn(new ReconQueryResult(JsonNodeFactory.instance.objectNode(), 1000, true, 1000, next));
    CodeToolArgs call = new CodeToolArgs(id, "api_v1_buckets");
    call.args.put("volume", "mvol");
    endpoint.codeTool(call.toRequest(), null);
    JsonNode value = number(1);
    when(mockAgent.summarizeCodeResult("how many?", value, false, true, null, null)).thenReturn("At least 1000.");

    Response response = endpoint.codeSummarize(summarizeRequest(id, value), null);

    assertEquals(true, ((ChatbotEndpoint.ChatResponse) response.getEntity()).getPartial());
    verify(mockAgent).summarizeCodeResult("how many?", value, false, true, null, null);
  }

  @Test
  public void testSummarizeIsNotPartialWhenEveryPageIsFollowedToTheEnd() throws Exception {
    String id = issue(null);
    ObjectNode next = JsonNodeFactory.instance.objectNode().put("param", "prevKey").put("value", "b999");
    when(mockAgent.runCodeTool(eq("api_v1_buckets"), anyMap()))
        .thenReturn(new ReconQueryResult(JsonNodeFactory.instance.objectNode(), 1000, true, 1000, next))
        .thenReturn(new ReconQueryResult(JsonNodeFactory.instance.objectNode(), 200, false, 1000));
    CodeToolArgs first = new CodeToolArgs(id, "api_v1_buckets");
    first.args.put("volume", "mvol");
    endpoint.codeTool(first.toRequest(), null);
    CodeToolArgs second = new CodeToolArgs(id, "api_v1_buckets");
    second.args.put("volume", "mvol");
    second.args.put("prevKey", "b999");
    endpoint.codeTool(second.toRequest(), null);
    JsonNode value = number(1);
    when(mockAgent.summarizeCodeResult("how many?", value, false, false, null, null)).thenReturn("1200.");

    Response response = endpoint.codeSummarize(summarizeRequest(id, value), null);

    assertEquals(false, ((ChatbotEndpoint.ChatResponse) response.getEntity()).getPartial());
  }

  @Test
  public void testSummarizeRejectsOversizedResultAndOtherUsers() throws Exception {
    when(alice.getUserPrincipal()).thenReturn(principal("alice"));
    when(bob.getUserPrincipal()).thenReturn(principal("bob"));
    String id = issue(alice);
    JsonNode big = JsonNodeFactory.instance.textNode(new String(new char[64 * 1024 + 1]).replace('\0', 'x'));

    assertEquals(413, endpoint.codeSummarize(summarizeRequest(id, big), alice).getStatus());
    assertEquals(403, endpoint.codeSummarize(summarizeRequest(id, number(1)), bob).getStatus());
    assertEquals(404, endpoint.codeSummarize(summarizeRequest("nope", number(1)), alice).getStatus());
    verify(mockAgent, never()).summarizeCodeResult(anyString(), any(), anyBoolean(), anyBoolean(), any(), any());
  }

  @Test
  public void testRepairIsAllowedOnceAndOnlyForTheOwner() throws Exception {
    when(alice.getUserPrincipal()).thenReturn(principal("alice"));
    when(bob.getUserPrincipal()).thenReturn(principal("bob"));
    String id = issue(alice);
    when(mockAgent.generateCode(eq("how many?"), any(), any(), any(), eq("return 1;"), eq("boom")))
        .thenReturn(CodeGeneration.ofCode("return 2;"));

    ChatbotEndpoint.CodeGenerateRequest repair = generateRequest("how many?");
    repair.setPreviousExecutionId(id);
    repair.setPreviousError("boom");

    assertEquals(403, endpoint.codeGenerate(repair, bob).getStatus());
    Map<String, Object> body = body(endpoint.codeGenerate(repair, alice));
    assertEquals("return 2;", body.get("code"));
    assertEquals(400, endpoint.codeGenerate(repair, alice).getStatus());
  }

  @Test
  public void testRepairOfUnknownExecutionIsNotFound() {
    ChatbotEndpoint.CodeGenerateRequest repair = generateRequest("q");
    repair.setPreviousExecutionId("nope");
    assertEquals(404, endpoint.codeGenerate(repair, null).getStatus());
  }

  @Test
  public void testMetricsCountTheRunAndTheRejections() throws Exception {
    String id = issue(null);
    when(mockAgent.runCodeTool(anyString(), anyMap())).thenReturn(emptyResult());
    for (int i = 0; i <= CodeModeLedger.MAX_CALLS; i++) {
      endpoint.codeTool(toolRequest(id, "api_v1_datanodes"), null);
    }
    endpoint.codeTool(toolRequest(id, ""), null);
    when(mockAgent.summarizeCodeResult(anyString(), any(), anyBoolean(), anyBoolean(), any(), any()))
        .thenReturn("ok");
    endpoint.codeSummarize(summarizeRequest(id, number(1)), null);

    ChatbotMetrics metrics = endpoint.getMetrics();
    assertEquals(1, metrics.get(Counter.CODE_GENERATE_REQUESTS));
    assertEquals(1, metrics.get(Counter.CODE_PROGRAMS_ISSUED));
    assertEquals(CodeModeLedger.MAX_CALLS, metrics.get(Counter.CODE_TOOL_CALLS));
    assertEquals(1, metrics.get(Counter.CODE_REJECTED_BUDGET));
    assertEquals(1, metrics.get(Counter.CODE_REJECTED_INVALID));
    assertEquals(1, metrics.get(Counter.CODE_SUMMARIZE_REQUESTS));
    assertEquals(1, metrics.get(Counter.CODE_SUMMARIZE_PARTIAL));
  }

  @Test
  public void testGenerateIsLimitedPerUserButNotForOthers() throws Exception {
    when(alice.getUserPrincipal()).thenReturn(principal("alice"));
    when(bob.getUserPrincipal()).thenReturn(principal("bob"));
    when(mockAgent.generateCode(anyString(), any(), any(), any(), any(), any()))
        .thenReturn(CodeGeneration.ofCode("return 1;"));
    for (int i = 0; i < CodeModeLedger.MAX_LIVE_PER_PRINCIPAL; i++) {
      assertEquals(200, endpoint.codeGenerate(generateRequest("q"), alice).getStatus());
    }

    assertEquals(429, endpoint.codeGenerate(generateRequest("q"), alice).getStatus());
    assertEquals(200, endpoint.codeGenerate(generateRequest("q"), bob).getStatus());
    verify(mockAgent, times(CodeModeLedger.MAX_LIVE_PER_PRINCIPAL + 1))
        .generateCode(anyString(), any(), any(), any(), any(), any());
  }

  @Test
  public void testSummarizeAndRepairFreeUpTheUsersRunSlots() throws Exception {
    when(alice.getUserPrincipal()).thenReturn(principal("alice"));
    when(mockAgent.generateCode(anyString(), any(), any(), any(), any(), any()))
        .thenReturn(CodeGeneration.ofCode("return 1;"));
    when(mockAgent.summarizeCodeResult(anyString(), any(), anyBoolean(), anyBoolean(), any(), any()))
        .thenReturn("ok");
    String first = (String) body(endpoint.codeGenerate(generateRequest("q"), alice)).get("executionId");
    for (int i = 1; i < CodeModeLedger.MAX_LIVE_PER_PRINCIPAL; i++) {
      endpoint.codeGenerate(generateRequest("q"), alice);
    }
    assertEquals(429, endpoint.codeGenerate(generateRequest("q"), alice).getStatus());

    assertEquals(200, endpoint.codeSummarize(summarizeRequest(first, number(1)), alice).getStatus());
    assertEquals(200, endpoint.codeGenerate(generateRequest("q"), alice).getStatus());
  }

  @Test
  public void testToolCallWaitsForAPermitAndSucceedsAfterARelease() throws Exception {
    String id = issue(null);
    CountDownLatch entered = new CountDownLatch(4);
    CountDownLatch release = new CountDownLatch(1);
    when(mockAgent.runCodeTool(anyString(), anyMap())).thenAnswer(invocation -> {
      entered.countDown();
      release.await(10, TimeUnit.SECONDS);
      return emptyResult();
    });
    endpoint.setToolPermitWaitMs(5_000L);
    ExecutorService callers = Executors.newFixedThreadPool(5);
    try {
      List<Future<Response>> held = new ArrayList<>();
      for (int i = 0; i < 4; i++) {
        held.add(callers.submit(() -> endpoint.codeTool(toolRequest(id, "api_v1_datanodes"), null)));
      }
      assertTrue(entered.await(5, TimeUnit.SECONDS));

      Future<Response> waiting = callers.submit(() -> endpoint.codeTool(toolRequest(id, "api_v1_datanodes"), null));
      Thread.sleep(200);
      assertFalse(waiting.isDone());
      release.countDown();

      assertEquals(200, waiting.get(5, TimeUnit.SECONDS).getStatus());
      for (Future<Response> call : held) {
        assertEquals(200, call.get(5, TimeUnit.SECONDS).getStatus());
      }
    } finally {
      release.countDown();
      callers.shutdownNow();
    }
  }

  @Test
  public void testToolCallGets503WhenNoPermitFreesUpInTime() throws Exception {
    String id = issue(null);
    CountDownLatch entered = new CountDownLatch(4);
    CountDownLatch release = new CountDownLatch(1);
    when(mockAgent.runCodeTool(anyString(), anyMap())).thenAnswer(invocation -> {
      entered.countDown();
      release.await(10, TimeUnit.SECONDS);
      return emptyResult();
    });
    endpoint.setToolPermitWaitMs(200L);
    ExecutorService callers = Executors.newFixedThreadPool(4);
    try {
      for (int i = 0; i < 4; i++) {
        callers.submit(() -> endpoint.codeTool(toolRequest(id, "api_v1_datanodes"), null));
      }
      assertTrue(entered.await(5, TimeUnit.SECONDS));

      assertEquals(503, endpoint.codeTool(toolRequest(id, "api_v1_datanodes"), null).getStatus());
    } finally {
      release.countDown();
      callers.shutdownNow();
    }
  }

  // ── helpers ────────────────────────────────────────────────────────────────

  /** Issues a program for "how many?" and returns its execution id. */
  private String issue(HttpServletRequest caller) throws Exception {
    when(mockAgent.generateCode(eq("how many?"), isNull(), isNull(), any(), isNull(), isNull()))
        .thenReturn(CodeGeneration.ofCode("return 1;"));
    return (String) body(endpoint.codeGenerate(generateRequest("how many?"), caller)).get("executionId");
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> body(Response response) {
    return (Map<String, Object>) response.getEntity();
  }

  private Map<String, Object> healthBody() {
    return body(endpoint.health());
  }

  private static ReconQueryResult emptyResult() {
    return new ReconQueryResult(JsonNodeFactory.instance.objectNode(), 0, false, 1000);
  }

  private static JsonNode number(int value) {
    return JsonNodeFactory.instance.numberNode(value);
  }

  private static Principal principal(String name) {
    return () -> name;
  }

  private static ChatbotEndpoint.CodeGenerateRequest generateRequest(String query) {
    ChatbotEndpoint.CodeGenerateRequest request = new ChatbotEndpoint.CodeGenerateRequest();
    request.setQuery(query);
    return request;
  }

  private static ChatbotEndpoint.CodeToolRequest toolRequest(String executionId, String tool) {
    return new CodeToolArgs(executionId, tool).toRequest();
  }

  private static ChatbotEndpoint.CodeSummarizeRequest summarizeRequest(String executionId, JsonNode result) {
    ChatbotEndpoint.CodeSummarizeRequest request = new ChatbotEndpoint.CodeSummarizeRequest();
    request.setExecutionId(executionId);
    request.setResult(result);
    return request;
  }

  /** Builds a tool request whose args the test can edit before it is sent. */
  private static final class CodeToolArgs {
    private final String executionId;
    private final String tool;
    private final Map<String, Object> args = new HashMap<>();

    private CodeToolArgs(String executionId, String tool) {
      this.executionId = executionId;
      this.tool = tool;
    }

    private ChatbotEndpoint.CodeToolRequest toRequest() {
      ChatbotEndpoint.CodeToolRequest request = new ChatbotEndpoint.CodeToolRequest();
      request.setExecutionId(executionId);
      request.setTool(tool);
      request.setArgs(args);
      return request;
    }
  }
}
