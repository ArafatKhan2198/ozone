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

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.annotations.VisibleForTesting;
import java.security.Principal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import javax.annotation.PreDestroy;
import javax.inject.Inject;
import javax.inject.Singleton;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.Consumes;
import javax.ws.rs.GET;
import javax.ws.rs.POST;
import javax.ws.rs.Path;
import javax.ws.rs.Produces;
import javax.ws.rs.core.Context;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hdds.conf.OzoneConfiguration;
import org.apache.hadoop.ozone.recon.chatbot.ChatbotConfigKeys;
import org.apache.hadoop.ozone.recon.chatbot.agent.ChatHistoryBuilder;
import org.apache.hadoop.ozone.recon.chatbot.agent.ChatbotAgent;
import org.apache.hadoop.ozone.recon.chatbot.agent.ChatbotAgent.CodeGeneration;
import org.apache.hadoop.ozone.recon.chatbot.agent.ChatbotUtils;
import org.apache.hadoop.ozone.recon.chatbot.llm.LLMClient;
import org.apache.hadoop.ozone.recon.chatbot.recon.ReconQueryResult;
import org.apache.hadoop.ozone.recon.metrics.ChatbotMetrics;
import org.apache.hadoop.ozone.recon.metrics.ChatbotMetrics.Counter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * REST API endpoint for the Recon Chatbot.
 *
 * <p>
 * API keys are managed via JCEKS (admin-configured),
 * so there are no per-user key storage endpoints.
 * </p>
 */
@Singleton
@Path("/chatbot")
@Produces(MediaType.APPLICATION_JSON)
public class ChatbotEndpoint {

  private static final Logger LOG = LoggerFactory.getLogger(ChatbotEndpoint.class);

  private final ChatbotAgent chatbotAgent;
  private final LLMClient llmClient;
  private final OzoneConfiguration configuration;

  /**
   * Dedicated thread pool for chatbot requests.
   *
   * <p>Each chatbot query is offloaded to this pool and the Jetty thread blocks on
   * {@link Future#get} with the configured request timeout. This limits concurrent
   * chatbot occupancy of Jetty threads to {@code poolSize} (default 5) rather than
   * allowing unlimited blocking. Requests beyond {@code poolSize + maxQueueSize}
   * are rejected immediately with HTTP 503.</p>
   *
   * <p>Note: JAX-RS {@code @Suspended AsyncResponse} requires Servlet 3.x async
   * support which is not enabled in this container; the synchronous Future approach
   * is used instead.</p>
   *
   * <p>Pool size: {@link ChatbotConfigKeys#OZONE_RECON_CHATBOT_THREAD_POOL_SIZE}<br>
   * Max queue depth: {@link ChatbotConfigKeys#OZONE_RECON_CHATBOT_MAX_QUEUE_SIZE}</p>
   */
  private final ExecutorService chatbotExecutor;

  // Code Mode: per-execution state and a cap on tool calls running at once.
  private static final int MAX_CONCURRENT_CODE_TOOLS = 4;
  // A tool call waits this long for a free permit before it gets a 503, so a short burst is absorbed.
  private static final long TOOL_PERMIT_WAIT_MS = 10_000L;
  private static final int MAX_TOOL_DATA_CHARS = 16 * 1024 * 1024;
  private static final int MAX_SUMMARIZE_RESULT_CHARS = 64 * 1024;
  private final CodeModeLedger codeLedger = new CodeModeLedger();
  private final Semaphore codeToolPermits = new Semaphore(MAX_CONCURRENT_CODE_TOOLS);
  private long toolPermitWaitMs = TOOL_PERMIT_WAIT_MS;
  private final ChatbotMetrics metrics = new ChatbotMetrics();

  @Inject
  public ChatbotEndpoint(ChatbotAgent chatbotAgent,
                         LLMClient llmClient,
                         OzoneConfiguration configuration) {
    this.chatbotAgent = chatbotAgent;
    this.llmClient = llmClient;
    this.configuration = configuration;

    int poolSize = configuration.getInt(
        ChatbotConfigKeys.OZONE_RECON_CHATBOT_THREAD_POOL_SIZE,
        ChatbotConfigKeys.OZONE_RECON_CHATBOT_THREAD_POOL_SIZE_DEFAULT);
    int maxQueueSize = configuration.getInt(
        ChatbotConfigKeys.OZONE_RECON_CHATBOT_MAX_QUEUE_SIZE,
        ChatbotConfigKeys.OZONE_RECON_CHATBOT_MAX_QUEUE_SIZE_DEFAULT);

    // AbortPolicy (the default) throws RejectedExecutionException when the queue
    // is full, which we catch in chat() and convert to a 503 response.
    this.chatbotExecutor = new ThreadPoolExecutor(
        poolSize, poolSize,
        0L, TimeUnit.MILLISECONDS,
        new ArrayBlockingQueue<>(maxQueueSize));

    metrics.register();
    LOG.info("ChatbotEndpoint initialized: threadPoolSize={}, maxQueueSize={}",
        poolSize, maxQueueSize);
  }

  /**
   * Shuts down the chatbot thread pool gracefully on Recon process stop.
   * Waits up to 30 seconds for in-flight queries to complete before forcing shutdown.
   */
  @PreDestroy
  public void shutdown() {
    LOG.info("Shutting down chatbot executor");
    metrics.unregister();
    chatbotExecutor.shutdown();
    try {
      if (!chatbotExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
        LOG.warn("Chatbot executor did not terminate within 30s — forcing shutdown");
        chatbotExecutor.shutdownNow();
      }
    } catch (InterruptedException e) {
      chatbotExecutor.shutdownNow();
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Returns whether the chatbot is enabled. Delegates to
   * {@link ChatbotConfigKeys#isChatbotEnabled(OzoneConfiguration)} so the
   * check is consistent with the Guice module installation guard in
   * {@code ReconControllerModule}.
   */
  private boolean isChatbotEnabled() {
    return ChatbotConfigKeys.isChatbotEnabled(configuration);
  }

  @VisibleForTesting
  ChatbotMetrics getMetrics() {
    return metrics;
  }

  @VisibleForTesting
  void setToolPermitWaitMs(long waitMs) {
    this.toolPermitWaitMs = waitMs;
  }

  private boolean isCodeModeEnabled() {
    return ChatbotConfigKeys.isCodeModeEnabled(configuration);
  }

  /**
   * Health check endpoint.
   */
  @GET
  @Path("/health")
  public Response health() {
    Map<String, Object> response = new HashMap<>();
    boolean enabled = isChatbotEnabled();
    response.put("enabled", enabled);
    response.put("codeModeEnabled", isCodeModeEnabled());
    response.put("llmClientAvailable",
        enabled && llmClient != null && llmClient.isAvailable());
    return Response.ok(response).build();
  }

  /**
   * Chat endpoint - processes a user query.
   *
   * <p>The work is submitted to a dedicated bounded thread pool and the Jetty thread
   * blocks on {@link Future#get} with the configured request timeout. This caps
   * concurrent chatbot occupancy of Jetty threads to the pool size (default 5).
   * Requests beyond pool + queue capacity receive HTTP 503 immediately.</p>
   */
  @POST
  @Path("/chat")
  @Consumes(MediaType.APPLICATION_JSON)
  public Response chat(ChatRequest request) {

    if (!isChatbotEnabled()) {
      return Response.status(Response.Status.SERVICE_UNAVAILABLE)
          .entity(Collections.singletonMap("error", "Chatbot service is not enabled"))
          .build();
    }

    if (StringUtils.isBlank(request.getQuery())) {
      return Response.status(Response.Status.BAD_REQUEST)
          .entity(Collections.singletonMap("error", "Query cannot be empty"))
          .build();
    }

    long requestTimeoutMs = configuration.getLong(
        ChatbotConfigKeys.OZONE_RECON_CHATBOT_REQUEST_TIMEOUT_MS,
        ChatbotConfigKeys.OZONE_RECON_CHATBOT_REQUEST_TIMEOUT_MS_DEFAULT);

    LOG.info("Chat request received: userId={}, model={}, provider={}",
        sanitizeUserId(request.getUserId()),
        request.getModel() == null ? "default" : request.getModel(),
        request.getProvider() == null ? "auto" : request.getProvider());

    // Submit chatbot work to the dedicated pool and block the Jetty thread with
    // a hard timeout. At most poolSize Jetty threads are ever blocked on chatbot
    // work; requests beyond pool+queue capacity are rejected immediately.
    // Map the client-supplied (untrusted) history into the agent's turn type once,
    // so the value captured by the executor task is effectively final.
    List<ChatHistoryBuilder.HistoryTurn> history = toHistoryTurns(request.getHistory());

    Future<String> future;
    try {
      future = chatbotExecutor.submit(() ->
          chatbotAgent.processQuery(
              request.getQuery(),
              request.getModel(),
              request.getProvider(),
              history));
    } catch (RejectedExecutionException e) {
      LOG.warn("Chatbot request rejected — thread pool and queue are full");
      return Response.status(Response.Status.SERVICE_UNAVAILABLE)
          .entity(Collections.singletonMap("error",
              "The chatbot is currently handling too many requests. " +
                  "Please try again in a moment."))
          .build();
    }

    try {
      String result = future.get(requestTimeoutMs, TimeUnit.MILLISECONDS);
      ChatResponse chatResponse = new ChatResponse();
      chatResponse.setResponse(result);
      chatResponse.setSuccess(true);
      return Response.ok(chatResponse).build();

    } catch (TimeoutException e) {
      future.cancel(true);
      LOG.warn("Chatbot request timed out after {}ms", requestTimeoutMs);
      return Response.status(Response.Status.GATEWAY_TIMEOUT)
          .entity(Collections.singletonMap("error",
              "The chatbot request timed out. The LLM or Recon API took too long " +
                  "to respond. Please try again or use a different model."))
          .build();

    } catch (ExecutionException e) {
      LOG.error("Chatbot query processing failed", e.getCause());
      return Response.status(Response.Status.INTERNAL_SERVER_ERROR)
          .entity(Collections.singletonMap("error",
              "An error occurred processing your request."))
          .build();

    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return Response.status(Response.Status.SERVICE_UNAVAILABLE)
          .entity(Collections.singletonMap("error",
              "Request was interrupted. Please try again."))
          .build();
    }
  }

  /**
   * Code Mode, step 1: returns a program for the browser to run ({@code kind: "code"}) or a plain
   * answer ({@code kind: "answer"}). With {@code previousExecutionId} it is the one allowed repair
   * of a program that failed in the browser.
   */
  @POST
  @Path("/code/generate")
  @Consumes(MediaType.APPLICATION_JSON)
  public Response codeGenerate(CodeGenerateRequest request, @Context HttpServletRequest httpRequest) {
    if (!isCodeModeEnabled()) {
      return codeModeError(Response.Status.NOT_FOUND, "Code Mode is not enabled");
    }
    if (request == null || StringUtils.isBlank(request.getQuery())) {
      return codeModeError(Response.Status.BAD_REQUEST, "Query cannot be empty");
    }
    metrics.increment(Counter.CODE_GENERATE_REQUESTS);
    Principal principal = httpRequest == null ? null : httpRequest.getUserPrincipal();
    String previousCode = null;
    if (StringUtils.isNotBlank(request.getPreviousExecutionId())) {
      CodeModeLedger.Entry previous = codeLedger.find(request.getPreviousExecutionId());
      if (previous == null) {
        return codeModeError(Response.Status.NOT_FOUND, "Unknown or expired execution");
      }
      if (!previous.isOwnedBy(principal)) {
        return codeModeError(Response.Status.FORBIDDEN, "Execution belongs to another user");
      }
      if (!previous.claimRepair()) {
        return codeModeError(Response.Status.BAD_REQUEST, "The repair for this execution was already used");
      }
      previousCode = previous.getCode();
      metrics.increment(Counter.CODE_REPAIR_REQUESTS);
      // The repair replaces the failed run, so it must not count twice against the user's cap.
      previous.markFinished();
    }
    if (codeLedger.liveCount(principal) >= CodeModeLedger.MAX_LIVE_PER_PRINCIPAL) {
      metrics.increment(Counter.CODE_REJECTED_RUN_LIMIT);
      return Response.status(429)
          .entity(Collections.singletonMap("error", "Too many Code Mode runs in progress")).build();
    }
    List<ChatHistoryBuilder.HistoryTurn> history = toHistoryTurns(request.getHistory());
    String repairCode = previousCode;

    CodeGeneration generated;
    try {
      generated = runOnPool(() -> chatbotAgent.generateCode(request.getQuery(), request.getModel(),
          request.getProvider(), history, repairCode, request.getPreviousError()));
    } catch (PoolFailure failure) {
      return failure.response;
    }

    Map<String, Object> body = new LinkedHashMap<>();
    if (!generated.isCode()) {
      body.put("kind", "answer");
      body.put("response", generated.getAnswer());
      body.put("success", true);
      return Response.ok(body).build();
    }
    CodeModeLedger.Entry entry = codeLedger.create(principal, generated.getCode(), request.getQuery(),
        request.getModel(), request.getProvider());
    metrics.increment(Counter.CODE_PROGRAMS_ISSUED);
    LOG.info("Code Mode program issued: codeSha256={}, codeChars={}, repair={}",
        entry.getCodeSha256(), generated.getCode().length(), repairCode != null);
    body.put("kind", "code");
    body.put("executionId", entry.getId());
    body.put("code", generated.getCode());
    return Response.ok(body).build();
  }

  /**
   * Code Mode, step 2: one read-only tool call for a program running in the browser. The execution
   * id carries the budgets; arguments must be flat scalars.
   */
  @POST
  @Path("/code/tool")
  @Consumes(MediaType.APPLICATION_JSON)
  public Response codeTool(CodeToolRequest request, @Context HttpServletRequest httpRequest) {
    if (!isCodeModeEnabled()) {
      return codeModeError(Response.Status.NOT_FOUND, "Code Mode is not enabled");
    }
    CodeModeLedger.Entry entry = request == null ? null : codeLedger.find(request.getExecutionId());
    if (entry == null || !codeLedger.isToolWindowOpen(entry)) {
      return codeModeError(Response.Status.NOT_FOUND, "Unknown or expired execution");
    }
    if (!entry.isOwnedBy(httpRequest == null ? null : httpRequest.getUserPrincipal())) {
      return codeModeError(Response.Status.FORBIDDEN, "Execution belongs to another user");
    }
    Map<String, String> params = toScalarParams(request.getArgs());
    if (StringUtils.isBlank(request.getTool()) || params == null) {
      metrics.increment(Counter.CODE_REJECTED_INVALID);
      return codeModeError(Response.Status.BAD_REQUEST, "A tool name and flat scalar args are required");
    }
    try {
      if (!codeToolPermits.tryAcquire(toolPermitWaitMs, TimeUnit.MILLISECONDS)) {
        metrics.increment(Counter.CODE_REJECTED_CONCURRENCY);
        return codeModeError(Response.Status.SERVICE_UNAVAILABLE, "Too many tool calls in progress");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return codeModeError(Response.Status.SERVICE_UNAVAILABLE, "Request was interrupted. Please try again.");
    }
    long startedNanos = System.nanoTime();
    try {
      if (!entry.reserveCall()) {
        metrics.increment(Counter.CODE_REJECTED_BUDGET);
        return Response.status(429).entity(budgetBody("Code Mode call or data budget reached")).build();
      }
      ReconQueryResult result = chatbotAgent.runCodeTool(request.getTool(), params);
      metrics.increment(Counter.CODE_TOOL_CALLS);
      JsonNode data = result.getResponseBody();
      int dataChars = data == null ? 0 : data.toString().length();
      entry.addUsage(result.getRecordsProcessed(), dataChars);
      if (dataChars > MAX_TOOL_DATA_CHARS) {
        metrics.increment(Counter.CODE_REJECTED_TOO_LARGE);
        return Response.status(Response.Status.REQUEST_ENTITY_TOO_LARGE)
            .entity(Collections.singletonMap("error",
                "Tool result is too large; use a smaller limit or a narrower prefix")).build();
      }
      entry.recordPage(request.getTool(), params, result.isTruncated(), result.getNext());
      Map<String, Object> body = new LinkedHashMap<>();
      body.put("data", data);
      body.put("next", result.getNext());
      body.put("truncated", result.isTruncated());
      body.put("recordsProcessed", result.getRecordsProcessed());
      return Response.ok(body).build();
    } catch (IllegalArgumentException e) {
      metrics.increment(Counter.CODE_REJECTED_INVALID);
      return codeModeError(Response.Status.BAD_REQUEST, e.getMessage());
    } catch (Exception e) {
      metrics.increment(Counter.CODE_TOOL_CALL_FAILURES);
      LOG.warn("Code Mode tool call failed: tool={}", ChatbotUtils.safeForLog(request.getTool()), e);
      return codeModeError(Response.Status.BAD_GATEWAY, "Recon tool call failed: " + e.getMessage());
    } finally {
      metrics.add(Counter.CODE_TOOL_LATENCY_MS_TOTAL, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos));
      codeToolPermits.release();
    }
  }

  /**
   * Code Mode, step 3: turns the small value the program returned into an answer. The question comes
   * from the execution record, not from the client.
   */
  @POST
  @Path("/code/summarize")
  @Consumes(MediaType.APPLICATION_JSON)
  public Response codeSummarize(CodeSummarizeRequest request, @Context HttpServletRequest httpRequest) {
    if (!isCodeModeEnabled()) {
      return codeModeError(Response.Status.NOT_FOUND, "Code Mode is not enabled");
    }
    CodeModeLedger.Entry entry = request == null ? null : codeLedger.find(request.getExecutionId());
    if (entry == null) {
      return codeModeError(Response.Status.NOT_FOUND, "Unknown or expired execution");
    }
    if (!entry.isOwnedBy(httpRequest == null ? null : httpRequest.getUserPrincipal())) {
      return codeModeError(Response.Status.FORBIDDEN, "Execution belongs to another user");
    }
    JsonNode value = request.getResult();
    if (value == null || value.isMissingNode()) {
      return codeModeError(Response.Status.BAD_REQUEST, "A result is required");
    }
    if (value.toString().length() > MAX_SUMMARIZE_RESULT_CHARS) {
      metrics.increment(Counter.CODE_REJECTED_TOO_LARGE);
      return codeModeError(Response.Status.REQUEST_ENTITY_TOO_LARGE, "The program result is too large");
    }
    boolean budgetHit = entry.isBudgetHit();
    boolean unreadPages = entry.hasUnreadPages();
    boolean partial = budgetHit || unreadPages;
    metrics.increment(Counter.CODE_SUMMARIZE_REQUESTS);
    if (partial) {
      metrics.increment(Counter.CODE_SUMMARIZE_PARTIAL);
    }
    LOG.info("Code Mode summarize: codeSha256={}, calls={}, records={}, bytes={}, partial={}, unreadPages={}",
        entry.getCodeSha256(), entry.getCalls(), entry.getRecords(), entry.getBytes(), partial, unreadPages);
    String summary;
    try {
      summary = runOnPool(() -> chatbotAgent.summarizeCodeResult(entry.getQuery(), value, budgetHit, unreadPages,
          entry.getModel(), entry.getProvider()));
    } catch (PoolFailure failure) {
      return failure.response;
    }
    ChatResponse chatResponse = new ChatResponse();
    chatResponse.setResponse(summary);
    chatResponse.setSuccess(true);
    chatResponse.setPartial(partial);
    entry.markFinished();
    return Response.ok(chatResponse).build();
  }

  private static Response codeModeError(Response.Status status, String message) {
    return Response.status(status).entity(Collections.singletonMap("error", message)).build();
  }

  private static Map<String, Object> budgetBody(String message) {
    Map<String, Object> body = new LinkedHashMap<>();
    body.put("error", message);
    body.put("truncated", true);
    return body;
  }

  /** Flat scalar args as strings, or null when a value is nested. Null values are left out. */
  private static Map<String, String> toScalarParams(Map<String, Object> args) {
    Map<String, String> params = new HashMap<>();
    if (args == null) {
      return params;
    }
    for (Map.Entry<String, Object> arg : args.entrySet()) {
      Object value = arg.getValue();
      if (value == null) {
        continue;
      }
      if (!(value instanceof String || value instanceof Number || value instanceof Boolean)) {
        return null;
      }
      params.put(arg.getKey(), String.valueOf(value));
    }
    return params;
  }

  /**
   * Runs {@code task} on the chatbot pool and waits up to the request timeout, mapping a full pool,
   * a timeout and a failure to the same 503/504/500 responses as {@code /chat}.
   */
  private <T> T runOnPool(Callable<T> task) throws PoolFailure {
    long requestTimeoutMs = configuration.getLong(
        ChatbotConfigKeys.OZONE_RECON_CHATBOT_REQUEST_TIMEOUT_MS,
        ChatbotConfigKeys.OZONE_RECON_CHATBOT_REQUEST_TIMEOUT_MS_DEFAULT);
    Future<T> future;
    try {
      future = chatbotExecutor.submit(task);
    } catch (RejectedExecutionException e) {
      LOG.warn("Chatbot request rejected — thread pool and queue are full");
      throw new PoolFailure(codeModeError(Response.Status.SERVICE_UNAVAILABLE,
          "The chatbot is currently handling too many requests. Please try again in a moment."));
    }
    try {
      return future.get(requestTimeoutMs, TimeUnit.MILLISECONDS);
    } catch (TimeoutException e) {
      future.cancel(true);
      LOG.warn("Chatbot request timed out after {}ms", requestTimeoutMs);
      throw new PoolFailure(codeModeError(Response.Status.GATEWAY_TIMEOUT,
          "The chatbot request timed out. The LLM or Recon API took too long "
              + "to respond. Please try again or use a different model."));
    } catch (ExecutionException e) {
      LOG.error("Chatbot query processing failed", e.getCause());
      throw new PoolFailure(codeModeError(Response.Status.INTERNAL_SERVER_ERROR,
          "An error occurred processing your request."));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new PoolFailure(codeModeError(Response.Status.SERVICE_UNAVAILABLE,
          "Request was interrupted. Please try again."));
    }
  }

  /** Carries the HTTP response for a failure of {@link #runOnPool}. */
  private static final class PoolFailure extends Exception {
    private static final long serialVersionUID = 1L;
    private final transient Response response;

    private PoolFailure(Response response) {
      super(null, null, false, false);
      this.response = response;
    }
  }

  /**
   * List supported models.
   */
  @GET
  @Path("/models")
  public Response getSupportedModels() {
    if (!isChatbotEnabled()) {
      return Response.status(Response.Status.SERVICE_UNAVAILABLE)
          .entity(Collections.singletonMap("error", "Chatbot service is not enabled"))
          .build();
    }

    try {
      List<String> models = llmClient.getSupportedModels();
      return Response.ok(Collections.singletonMap("models", models)).build();
    } catch (Exception e) {
      LOG.error("Error fetching supported models", e);
      return Response.status(Response.Status.INTERNAL_SERVER_ERROR)
          .entity(Collections.singletonMap("error", "Failed to fetch models"))
          .build();
    }
  }

  /**
   * Helper function: Masks user ID for safe logging.
   * E.g., turns "admin@example.com" into "ad***@example.com"
   * This is important so we don't leak user identities in system logs.
   */
  private String sanitizeUserId(String userId) {
    if (userId == null || userId.isEmpty()) {
      return "none";
    }
    int atIndex = userId.indexOf('@');
    // If it's an email address...
    if (atIndex > 0 && atIndex < userId.length() - 1) {
      String local = userId.substring(0, atIndex);
      String domain = userId.substring(atIndex + 1);
      String maskedLocal = local.length() <= 2 ? "**"
          : local.substring(0, 2) + "***";
      return maskedLocal + "@" + domain;
    }

    // If it's just a short username
    if (userId.length() <= 4) {
      return "****";
    }

    // If it's a longer username
    return userId.substring(0, 2) + "***" +
        userId.substring(userId.length() - 2);
  }

  /**
   * Converts the client-supplied conversation history into the agent's turn type.
   * Returns {@code null} when there is no history. Trimming, filtering, and budget
   * enforcement happen later in {@code ChatHistoryBuilder}; this is a pure mapping.
   */
  private List<ChatHistoryBuilder.HistoryTurn> toHistoryTurns(List<ChatTurn> turns) {
    if (turns == null || turns.isEmpty()) {
      return null;
    }
    List<ChatHistoryBuilder.HistoryTurn> mapped = new ArrayList<>(turns.size());
    for (ChatTurn turn : turns) {
      if (turn != null) {
        mapped.add(new ChatHistoryBuilder.HistoryTurn(turn.getRole(), turn.getContent()));
      }
    }
    return mapped;
  }

  // =========================================================================
  // Data Transfer Objects (DTOs)
  // These are simple classes that translate JSON into Java objects and vice versa.
  // =========================================================================

  /**
   * Chat request DTO. (This maps to the JSON we send in our Curl command)
   * The JsonIgnoreProperties annotation tells the JSON parser not to crash
   * if the user sends an extra field we aren't expecting.
   */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class ChatRequest {
    private String query;
    private String model;
    private String provider;
    private String userId;
    private List<ChatTurn> history;

    public String getQuery() {
      return query;
    }

    public void setQuery(String query) {
      this.query = query;
    }

    public String getModel() {
      return model;
    }

    public void setModel(String model) {
      this.model = model;
    }

    public String getProvider() {
      return provider;
    }

    public void setProvider(String provider) {
      this.provider = provider;
    }

    public String getUserId() {
      return userId;
    }

    public void setUserId(String userId) {
      this.userId = userId;
    }

    public List<ChatTurn> getHistory() {
      return history;
    }

    public void setHistory(List<ChatTurn> history) {
      this.history = history;
    }
  }

  /**
   * A single prior conversation turn resent by the client for context (V1 memory).
   * {@code role} is expected to be {@code user} or {@code assistant}; the server
   * treats these as untrusted hints and trims/validates them before use.
   */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class ChatTurn {
    private String role;
    private String content;

    public String getRole() {
      return role;
    }

    public void setRole(String role) {
      this.role = role;
    }

    public String getContent() {
      return content;
    }

    public void setContent(String content) {
      this.content = content;
    }
  }

  /** Code Mode generate request: a chat request plus an optional failed execution to repair. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class CodeGenerateRequest extends ChatRequest {
    private String previousExecutionId;
    private String previousError;

    public String getPreviousExecutionId() {
      return previousExecutionId;
    }

    public void setPreviousExecutionId(String previousExecutionId) {
      this.previousExecutionId = previousExecutionId;
    }

    public String getPreviousError() {
      return previousError;
    }

    public void setPreviousError(String previousError) {
      this.previousError = previousError;
    }
  }

  /** Code Mode tool call: an execution id, a tool name and flat scalar args. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class CodeToolRequest {
    private String executionId;
    private String tool;
    private Map<String, Object> args;

    public String getExecutionId() {
      return executionId;
    }

    public void setExecutionId(String executionId) {
      this.executionId = executionId;
    }

    public String getTool() {
      return tool;
    }

    public void setTool(String tool) {
      this.tool = tool;
    }

    public Map<String, Object> getArgs() {
      return args;
    }

    public void setArgs(Map<String, Object> args) {
      this.args = args;
    }
  }

  /** Code Mode summarize request: an execution id and the value the program returned. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static class CodeSummarizeRequest {
    private String executionId;
    private JsonNode result;

    public String getExecutionId() {
      return executionId;
    }

    public void setExecutionId(String executionId) {
      this.executionId = executionId;
    }

    public JsonNode getResult() {
      return result;
    }

    public void setResult(JsonNode result) {
      this.result = result;
    }
  }

  /**
   * Chat response DTO. (This maps to the JSON we send BACK to the user)
   */
  @JsonIgnoreProperties(ignoreUnknown = true)
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public static class ChatResponse {
    private String response;
    private boolean success;
    /** Code Mode only: true when a budget was hit, so the answer is based on a partial scan. */
    private Boolean partial;

    public String getResponse() {
      return response;
    }

    public void setResponse(String response) {
      this.response = response;
    }

    public boolean isSuccess() {
      return success;
    }

    public void setSuccess(boolean success) {
      this.success = success;
    }

    public Boolean getPartial() {
      return partial;
    }

    public void setPartial(Boolean partial) {
      this.partial = partial;
    }
  }
}
