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

package org.apache.hadoop.ozone.recon.chatbot.recon;

import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_OPEN_KEY_INCLUDE_FSO;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_OPEN_KEY_INCLUDE_NON_FSO;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_QUERY_MAX_CONTAINER_ID;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_QUERY_MIN_CONTAINER_ID;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_QUERY_PREVKEY;
import static org.apache.hadoop.ozone.recon.ReconConstants.RECON_QUERY_VOLUME;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import org.apache.commons.lang3.StringUtils;

/**
 * Which chatbot tools accept a cursor, and the checks that apply only when paging is allowed.
 *
 * <p>{@code nextFrom} names the response field a later page request reads;
 * {@link #next} reads it and builds the cursor Code Mode's {@code recon.paginate} sends back.
 */
final class ReconToolCursors {

  static final class Cursor {
    private final String paramName;
    private final boolean numeric;
    private final String nextFrom;

    private Cursor(String paramName, boolean numeric, String nextFrom) {
      this.paramName = paramName;
      this.numeric = numeric;
      this.nextFrom = nextFrom;
    }

    String paramName() {
      return paramName;
    }

    boolean numeric() {
      return numeric;
    }

    String nextFrom() {
      return nextFrom;
    }
  }

  private static final String OPEN_KEYS = "api_v1_keys_open";
  private static final String BUCKETS = "api_v1_buckets";

  private static final Map<String, Cursor> CURSORS = cursors();

  private ReconToolCursors() {
  }

  static Set<String> toolNames() {
    return CURSORS.keySet();
  }

  static Cursor cursor(String toolName) {
    return CURSORS.get(toolName);
  }

  /**
   * Rejects a cursor that would restart a page loop or repeat the same page.
   * No-op for tools that are not in the table.
   */
  static void validate(String toolName, Map<String, String> params) {
    Cursor cursor = CURSORS.get(toolName);
    if (cursor == null || params == null) {
      return;
    }
    if (cursor.numeric()) {
      requireNonNegativeLong(params, cursor.paramName());
    }
    if (RECON_QUERY_MIN_CONTAINER_ID.equals(cursor.paramName())) {
      requireNonNegativeLong(params, RECON_QUERY_MAX_CONTAINER_ID);
    }
    if (OPEN_KEYS.equals(toolName) && StringUtils.isNotBlank(params.get(RECON_QUERY_PREVKEY))
        && !exactlyOneIncludeFlag(params)) {
      throw new IllegalArgumentException(
          "api_v1_keys_open with prevKey requires exactly one of includeFso or includeNonFso");
    }
    if (BUCKETS.equals(toolName) && StringUtils.isNotBlank(params.get(RECON_QUERY_PREVKEY))
        && StringUtils.isBlank(params.get(RECON_QUERY_VOLUME))) {
      throw new IllegalArgumentException(
          "api_v1_buckets with prevKey requires volume; an empty volume ignores prevKey");
    }
  }

  /**
   * Builds the {@code {param, value}} cursor for the page after {@code body}, or null when the tool
   * has no cursor, the response has no cursor value, or the value would not advance. A numeric
   * cursor must increase and a text cursor must change. Without that rule an empty last page,
   * which reports a default such as 0, would restart the scan.
   */
  static JsonNode next(String toolName, Map<String, String> params, JsonNode body) {
    Cursor cursor = CURSORS.get(toolName);
    if (cursor == null || body == null) {
      return null;
    }
    JsonNode value = read(body, cursor.nextFrom());
    if (value == null) {
      return null;
    }
    String incoming = params == null ? null : params.get(cursor.paramName());
    ObjectNode next = JsonNodeFactory.instance.objectNode();
    next.put("param", cursor.paramName());
    if (cursor.numeric()) {
      if (!value.canConvertToLong()) {
        return null;
      }
      long current = StringUtils.isBlank(incoming) ? 0L : Long.parseLong(incoming.trim());
      if (value.asLong() <= current) {
        return null;
      }
      next.put("value", value.asLong());
    } else {
      String text = value.asText();
      if (StringUtils.isBlank(text) || text.equals(incoming)) {
        return null;
      }
      next.put("value", text);
    }
    return next;
  }

  /** Reads a dotted path where a segment may end in {@code [-1]} (last array element). */
  private static JsonNode read(JsonNode root, String path) {
    JsonNode node = root;
    for (String segment : path.split("\\.")) {
      if (node == null) {
        return null;
      }
      int bracket = segment.indexOf('[');
      String name = bracket < 0 ? segment : segment.substring(0, bracket);
      if (!name.isEmpty()) {
        node = node.get(name);
      }
      if (bracket >= 0 && node != null) {
        node = node.isArray() && node.size() > 0 ? node.get(node.size() - 1) : null;
      }
    }
    return node == null || node.isNull() || node.isMissingNode() ? null : node;
  }

  private static boolean exactlyOneIncludeFlag(Map<String, String> params) {
    boolean fso = Boolean.parseBoolean(params.get(RECON_OPEN_KEY_INCLUDE_FSO));
    boolean nonFso = Boolean.parseBoolean(params.get(RECON_OPEN_KEY_INCLUDE_NON_FSO));
    return fso ^ nonFso;
  }

  private static void requireNonNegativeLong(Map<String, String> params, String name) {
    String value = params.get(name);
    if (StringUtils.isBlank(value)) {
      return;
    }
    try {
      if (Long.parseLong(value.trim()) < 0) {
        throw new IllegalArgumentException(name + " must be a non-negative integer");
      }
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(name + " must be a non-negative integer");
    }
  }

  private static Map<String, Cursor> cursors() {
    Map<String, Cursor> map = new LinkedHashMap<>();
    map.put("api_v1_containers", new Cursor(RECON_QUERY_PREVKEY, true, "data.prevKey"));
    map.put("api_v1_containers_deleted",
        new Cursor(RECON_QUERY_PREVKEY, true, "[-1].containerId"));
    map.put("api_v1_containers_mismatch", new Cursor(RECON_QUERY_PREVKEY, true, "lastKey"));
    map.put("api_v1_containers_mismatch_deleted",
        new Cursor(RECON_QUERY_PREVKEY, true, "lastKey"));
    map.put("api_v1_containers_unhealthy",
        new Cursor(RECON_QUERY_MIN_CONTAINER_ID, true, "lastKey"));
    map.put("api_v1_containers_unhealthy_state",
        new Cursor(RECON_QUERY_MIN_CONTAINER_ID, true, "lastKey"));
    map.put("api_v1_containers_quasiClosed",
        new Cursor(RECON_QUERY_MIN_CONTAINER_ID, true, "lastKey"));
    map.put("api_v1_containers_keys", new Cursor(RECON_QUERY_PREVKEY, false, "lastKey"));
    map.put(OPEN_KEYS, new Cursor(RECON_QUERY_PREVKEY, false, "lastKey"));
    map.put("api_v1_keys_deletePending", new Cursor(RECON_QUERY_PREVKEY, false, "lastKey"));
    map.put("api_v1_keys_deletePending_dirs", new Cursor(RECON_QUERY_PREVKEY, false, "lastKey"));
    map.put("api_v1_keys_listKeys", new Cursor(RECON_QUERY_PREVKEY, false, "lastKey"));
    map.put("api_v1_volumes", new Cursor(RECON_QUERY_PREVKEY, false, "volumes[-1].volume"));
    map.put(BUCKETS, new Cursor(RECON_QUERY_PREVKEY, false, "buckets[-1].name"));
    return Collections.unmodifiableMap(map);
  }
}
