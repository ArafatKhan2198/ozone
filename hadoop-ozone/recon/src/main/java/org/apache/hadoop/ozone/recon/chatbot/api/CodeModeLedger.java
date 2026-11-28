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

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.Principal;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.LongSupplier;

/**
 * In-memory record of Code Mode executions. Recon issues an execution id when it hands a program to
 * the browser; every later tool call and the summarize call must present that id, so the server can
 * enforce per-execution budgets and tie the id to the user that asked.
 *
 * <p>The id is a 128-bit random value and is bound to the caller's principal (null when security is
 * off). Entries expire after {@link #TTL_MS} and the map is bounded by {@link #MAX_ENTRIES}; the
 * oldest entry goes first. State is per Recon process, so it is not shared between Recon instances.
 */
final class CodeModeLedger {

  static final int MAX_CALLS = 2_000;
  static final int MAX_RECORDS = 2_000_000;
  static final long MAX_BYTES = 1024L * 1024 * 1024;
  static final long TOOL_WINDOW_MS = 15L * 60 * 1000;
  static final long TTL_MS = 30L * 60 * 1000;
  static final int MAX_ENTRIES = 500;
  /** Runs one user may have in flight: tool window open and not yet summarized or repaired. */
  static final int MAX_LIVE_PER_PRINCIPAL = 10;

  private static final char[] HEX = "0123456789abcdef".toCharArray();

  private final SecureRandom random = new SecureRandom();
  private final LongSupplier clock;
  private final Map<String, Entry> entries = new LinkedHashMap<>();

  CodeModeLedger() {
    this(System::currentTimeMillis);
  }

  CodeModeLedger(LongSupplier clock) {
    this.clock = clock;
  }

  /** Records a new execution and returns it; its id is {@link Entry#getId()}. */
  synchronized Entry create(Principal principal, String code, String query, String model,
                            String provider) {
    long now = clock.getAsLong();
    purgeExpired(now);
    while (entries.size() >= MAX_ENTRIES) {
      Iterator<String> oldest = entries.keySet().iterator();
      oldest.next();
      oldest.remove();
    }
    byte[] raw = new byte[16];
    random.nextBytes(raw);
    Entry entry = new Entry(hex(raw), principal == null ? null : principal.getName(), code,
        query, model, provider, now);
    entries.put(entry.getId(), entry);
    return entry;
  }

  /**
   * Number of runs {@code principal} has in flight: the tool window is still open and the run was
   * neither summarized nor replaced by a repair. Abandoned runs stop counting when the window closes.
   */
  synchronized int liveCount(Principal principal) {
    long now = clock.getAsLong();
    String name = principal == null ? null : principal.getName();
    int live = 0;
    for (Entry entry : entries.values()) {
      if (!entry.isFinished() && now - entry.getCreatedAt() <= TOOL_WINDOW_MS
          && Objects.equals(entry.principalName, name)) {
        live++;
      }
    }
    return live;
  }

  /** Returns the live entry for {@code id}, or null when it is unknown or expired. */
  synchronized Entry find(String id) {
    if (id == null) {
      return null;
    }
    Entry entry = entries.get(id);
    if (entry != null && clock.getAsLong() - entry.getCreatedAt() > TTL_MS) {
      entries.remove(id);
      return null;
    }
    return entry;
  }

  /** True while tool calls for {@code entry} are still accepted. */
  boolean isToolWindowOpen(Entry entry) {
    return clock.getAsLong() - entry.getCreatedAt() <= TOOL_WINDOW_MS;
  }

  private void purgeExpired(long now) {
    entries.values().removeIf(e -> now - e.getCreatedAt() > TTL_MS);
  }

  private static String sha256(String text) {
    try {
      return hex(MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  private static String hex(byte[] bytes) {
    char[] out = new char[bytes.length * 2];
    for (int i = 0; i < bytes.length; i++) {
      out[2 * i] = HEX[(bytes[i] >> 4) & 0xF];
      out[2 * i + 1] = HEX[bytes[i] & 0xF];
    }
    return new String(out);
  }

  /** A full page of one scan (same tool and arguments apart from the cursor) whose next page is unread. */
  private static final class PendingPage {
    private final String tool;
    private final Map<String, String> base;
    private final String cursorParam;
    private final String cursorValue;

    private PendingPage(String tool, Map<String, String> base, String cursorParam, String cursorValue) {
      this.tool = tool;
      this.base = base;
      this.cursorParam = cursorParam;
      this.cursorValue = cursorValue;
    }

    /** True when the call asks for exactly the page after this one. */
    private boolean isFollowedBy(String otherTool, Map<String, String> params) {
      if (cursorParam == null || !tool.equals(otherTool) || !cursorValue.equals(params.get(cursorParam))) {
        return false;
      }
      Map<String, String> rest = new HashMap<>(params);
      rest.remove(cursorParam);
      return base.equals(rest);
    }
  }

  /** One execution: who asked, what program, and what it has used so far. */
  static final class Entry {
    private final String id;
    private final String principalName;
    private final String code;
    private final String codeSha256;
    private final String query;
    private final String model;
    private final String provider;
    private final long createdAt;
    private int calls;
    private long records;
    private long bytes;
    private boolean budgetHit;
    private boolean repairUsed;
    private boolean finished;
    private final List<PendingPage> pendingPages = new ArrayList<>();

    private Entry(String id, String principalName, String code, String query, String model,
                  String provider, long createdAt) {
      this.id = id;
      this.principalName = principalName;
      this.code = code;
      this.codeSha256 = sha256(code);
      this.query = query;
      this.model = model;
      this.provider = provider;
      this.createdAt = createdAt;
    }

    String getId() {
      return id;
    }

    String getCode() {
      return code;
    }

    String getCodeSha256() {
      return codeSha256;
    }

    String getQuery() {
      return query;
    }

    String getModel() {
      return model;
    }

    String getProvider() {
      return provider;
    }

    long getCreatedAt() {
      return createdAt;
    }

    /** Same user as the one that created the execution (both null when security is off). */
    boolean isOwnedBy(Principal principal) {
      return Objects.equals(principalName, principal == null ? null : principal.getName());
    }

    /** Counts one tool call, or returns false and flags the budget when a limit is reached. */
    synchronized boolean reserveCall() {
      if (calls >= MAX_CALLS || records >= MAX_RECORDS || bytes >= MAX_BYTES) {
        budgetHit = true;
        return false;
      }
      calls++;
      return true;
    }

    synchronized void addUsage(long addedRecords, long addedBytes) {
      records += addedRecords;
      bytes += addedBytes;
    }

    synchronized int getCalls() {
      return calls;
    }

    synchronized long getRecords() {
      return records;
    }

    synchronized long getBytes() {
      return bytes;
    }

    synchronized boolean isBudgetHit() {
      return budgetHit;
    }

    synchronized boolean isFinished() {
      return finished;
    }

    /**
     * Notes a delivered tool page. A call that carries the cursor of an earlier full page reads that
     * page; a full page whose successor is not read later stays pending, and so does a full page
     * with no cursor. Any count taken from such a listing is a lower bound.
     */
    synchronized void recordPage(String tool, Map<String, String> params, boolean truncated, JsonNode next) {
      pendingPages.removeIf(page -> page.isFollowedBy(tool, params));
      if (!truncated) {
        return;
      }
      boolean hasCursor = next != null && next.hasNonNull("param") && next.hasNonNull("value");
      String cursorParam = hasCursor ? next.get("param").asText() : null;
      String cursorValue = hasCursor ? next.get("value").asText() : null;
      Map<String, String> base = new HashMap<>(params);
      base.remove(cursorParam);
      pendingPages.add(new PendingPage(tool, base, cursorParam, cursorValue));
    }

    /** True when a listing had a further page that the program never read. */
    synchronized boolean hasUnreadPages() {
      return !pendingPages.isEmpty();
    }

    /** The run ended: it was summarized or replaced by a repair. */
    synchronized void markFinished() {
      finished = true;
    }

    /** Marks the single repair as used; false when it was already used. */
    synchronized boolean claimRepair() {
      if (repairUsed) {
        return false;
      }
      repairUsed = true;
      return true;
    }
  }
}
