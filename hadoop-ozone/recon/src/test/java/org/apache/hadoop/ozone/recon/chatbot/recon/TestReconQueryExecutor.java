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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import javax.ws.rs.core.Response;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link ReconQueryExecutor}: limit clamping, prevKey stripping, and truncation
 * detection driven by {@link org.apache.hadoop.ozone.recon.chatbot.agent.ChatbotUtils#estimateRecordCount}.
 */
public class TestReconQueryExecutor {

  @Test
  public void testExecute() throws Exception {
    ReconEndpointRouter router = mock(ReconEndpointRouter.class);
    when(router.hasRoute("api_v1_clusterState")).thenReturn(true);
    Response mockResponse = Response.ok(Collections.singletonMap("state", "OK")).build();
    when(router.route(anyString(), any())).thenReturn(mockResponse);

    ReconQueryExecutor handler = new ReconQueryExecutor(router);

    ReconQueryResult outcome = handler.execute("api_v1_clusterState", Collections.emptyMap());
    JsonNode body = outcome.getResponseBody();
    assertEquals("OK", body.get("state").asText());
    assertFalse(outcome.isTruncated());
  }

  @Test
  public void testLimitClampAndPrevKeyStripNonListKeys() throws Exception {
    ReconEndpointRouter router = mock(ReconEndpointRouter.class);
    when(router.hasRoute("api_v1_datanodes")).thenReturn(true);

    Response mockResponse = Response.ok(dataObjectArrayBody(1000)).build();

    when(router.route(anyString(), argThat(p ->
        !p.containsKey("prevKey") && "1000".equals(p.get("limit"))))).thenReturn(mockResponse);

    ReconQueryExecutor handler = new ReconQueryExecutor(router);

    Map<String, String> params = new HashMap<>();
    params.put("limit", "5000");
    params.put("prevKey", "someKey");
    ReconQueryResult outcome = handler.execute("api_v1_datanodes", params);

    verify(router, times(1)).route(anyString(), any());
    assertEquals(1000, outcome.getRecordsProcessed());
    assertTrue(outcome.isTruncated());
  }

  @Test
  public void testTruncationFalseBelowCap() throws Exception {
    ReconEndpointRouter router = mock(ReconEndpointRouter.class);
    when(router.hasRoute("api_v1_datanodes")).thenReturn(true);
    when(router.route(anyString(), any())).thenReturn(Response.ok(dataObjectArrayBody(999)).build());

    ReconQueryExecutor handler = new ReconQueryExecutor(router);
    ReconQueryResult outcome = handler.execute("api_v1_datanodes", Collections.emptyMap());

    assertEquals(999, outcome.getRecordsProcessed());
    assertFalse(outcome.isTruncated());
  }

  @Test
  public void testTruncationTrueForNestedContainersAtCap() throws Exception {
    ReconEndpointRouter router = mock(ReconEndpointRouter.class);
    when(router.hasRoute("api_v1_containers")).thenReturn(true);
    when(router.route(anyString(), any())).thenReturn(
        Response.ok(nestedContainersBody(1000)).build());

    ReconQueryExecutor handler = new ReconQueryExecutor(router);
    ReconQueryResult outcome = handler.execute("api_v1_containers", Collections.emptyMap());

    assertEquals(1000, outcome.getRecordsProcessed());
    assertTrue(outcome.isTruncated());
  }

  @Test
  public void testTruncationTrueAtRequestedLimit() throws Exception {
    ReconEndpointRouter router = mock(ReconEndpointRouter.class);
    when(router.hasRoute("api_v1_datanodes")).thenReturn(true);
    when(router.route(anyString(), any())).thenReturn(Response.ok(dataObjectArrayBody(10)).build());

    ReconQueryExecutor handler = new ReconQueryExecutor(router);

    Map<String, String> params = new HashMap<>();
    params.put("limit", "10");
    ReconQueryResult outcome = handler.execute("api_v1_datanodes", params);

    assertEquals(10, outcome.getRecordsProcessed());
    assertEquals(10, outcome.getMaxRecords());
    assertTrue(outcome.isTruncated());
  }

  @Test
  public void testTruncationFalseBelowRequestedLimit() throws Exception {
    ReconEndpointRouter router = mock(ReconEndpointRouter.class);
    when(router.hasRoute("api_v1_datanodes")).thenReturn(true);
    when(router.route(anyString(), any())).thenReturn(Response.ok(dataObjectArrayBody(9)).build());

    ReconQueryExecutor handler = new ReconQueryExecutor(router);

    Map<String, String> params = new HashMap<>();
    params.put("limit", "10");
    ReconQueryResult outcome = handler.execute("api_v1_datanodes", params);

    assertEquals(9, outcome.getRecordsProcessed());
    assertEquals(10, outcome.getMaxRecords());
    assertFalse(outcome.isTruncated());
  }

  @Test
  public void testCodePolicyKeepsPrevKeyForContainers() throws Exception {
    ReconEndpointRouter router = mock(ReconEndpointRouter.class);
    when(router.route(eq("api_v1_containers"), argThat(p ->
        "42".equals(p.get("prevKey")) && "5000".equals(p.get("limit")))))
        .thenReturn(Response.ok(Collections.emptyMap()).build());

    Map<String, String> params = new HashMap<>();
    params.put("prevKey", "42");
    new ReconQueryExecutor(router).execute("api_v1_containers", params, QueryPolicy.CODE);

    verify(router).route(eq("api_v1_containers"), argThat(p -> "42".equals(p.get("prevKey"))));
  }

  @Test
  public void testCodePolicyPassesALongUnicodePrevKeyThroughUnchanged() throws Exception {
    String longKey = "/vol1/bucket1/" + "dir/".repeat(300) + "\u00e9\u4e2d\u6587-key";
    ReconEndpointRouter router = mock(ReconEndpointRouter.class);
    when(router.route(eq("api_v1_keys_listKeys"), argThat(p -> longKey.equals(p.get("prevKey")))))
        .thenReturn(Response.ok(Collections.emptyMap()).build());

    Map<String, String> params = new HashMap<>();
    params.put("startPrefix", "/vol1/bucket1");
    params.put("prevKey", longKey);
    new ReconQueryExecutor(router).execute("api_v1_keys_listKeys", params, QueryPolicy.CODE);

    verify(router).route(eq("api_v1_keys_listKeys"), argThat(p -> longKey.equals(p.get("prevKey"))));
  }

  @Test
  public void testCodePolicyStripsPrevKeyWhenToolHasNoCursor() throws Exception {
    ReconEndpointRouter router = mock(ReconEndpointRouter.class);
    when(router.route(eq("api_v1_clusterState"), argThat(p -> !p.containsKey("prevKey"))))
        .thenReturn(Response.ok(Collections.emptyMap()).build());

    Map<String, String> params = new HashMap<>();
    params.put("prevKey", "42");
    new ReconQueryExecutor(router).execute("api_v1_clusterState", params, QueryPolicy.CODE);

    verify(router).route(eq("api_v1_clusterState"), argThat(p -> !p.containsKey("prevKey")));
  }

  @Test
  public void testCodePolicyRejectsNonNumericContainerCursor() throws Exception {
    ReconEndpointRouter router = mock(ReconEndpointRouter.class);
    Map<String, String> params = new HashMap<>();
    params.put("prevKey", "abc");
    assertThrows(IllegalArgumentException.class, () ->
        new ReconQueryExecutor(router).execute("api_v1_containers", params, QueryPolicy.CODE));
    verify(router, never()).route(anyString(), any());
  }

  @Test
  public void testCodePolicyRejectsOpenKeysCursorWithBothLayouts() throws Exception {
    ReconEndpointRouter router = mock(ReconEndpointRouter.class);
    Map<String, String> params = new HashMap<>();
    params.put("prevKey", "/vol/bucket/key");
    params.put("includeFso", "true");
    params.put("includeNonFso", "true");
    assertThrows(IllegalArgumentException.class, () ->
        new ReconQueryExecutor(router).execute("api_v1_keys_open", params, QueryPolicy.CODE));
    verify(router, never()).route(anyString(), any());
  }

  @Test
  public void testCodePolicyRejectsBucketCursorWithoutVolume() throws Exception {
    ReconEndpointRouter router = mock(ReconEndpointRouter.class);
    Map<String, String> params = new HashMap<>();
    params.put("prevKey", "bucket1");
    assertThrows(IllegalArgumentException.class, () ->
        new ReconQueryExecutor(router).execute("api_v1_buckets", params, QueryPolicy.CODE));
    verify(router, never()).route(anyString(), any());
  }

  @Test
  public void testCodePolicyRejectsNonPositiveLimit() throws Exception {
    ReconEndpointRouter router = mock(ReconEndpointRouter.class);
    ReconQueryExecutor handler = new ReconQueryExecutor(router);
    Map<String, String> zero = new HashMap<>();
    zero.put("limit", "0");
    assertThrows(IllegalArgumentException.class, () ->
        handler.execute("api_v1_datanodes", zero, QueryPolicy.CODE));
    Map<String, String> unbounded = new HashMap<>();
    unbounded.put("limit", "-1");
    assertThrows(IllegalArgumentException.class, () ->
        handler.execute("api_v1_datanodes", unbounded, QueryPolicy.CODE));
    verify(router, never()).route(anyString(), any());
  }

  @Test
  public void testCodePolicyAllowsLargerPagesThanStandard() throws Exception {
    ReconEndpointRouter router = mock(ReconEndpointRouter.class);
    when(router.route(anyString(), any())).thenReturn(Response.ok(dataObjectArrayBody(1)).build());
    Map<String, String> params = new HashMap<>();
    params.put("limit", "9999");
    ReconQueryExecutor executor = new ReconQueryExecutor(router);

    assertEquals(5000, executor.execute("api_v1_datanodes", params, QueryPolicy.CODE).getMaxRecords());
    assertEquals(1000, executor.execute("api_v1_datanodes", params, QueryPolicy.STANDARD).getMaxRecords());
  }

  @Test
  public void testCodePolicyOffersNextCursorOnFullPage() throws Exception {
    ReconEndpointRouter router = mock(ReconEndpointRouter.class);
    when(router.route(eq("api_v1_containers"), any()))
        .thenReturn(Response.ok(containersPage(2, 77L)).build());

    Map<String, String> params = new HashMap<>();
    params.put("limit", "2");
    ReconQueryResult result = new ReconQueryExecutor(router)
        .execute("api_v1_containers", params, QueryPolicy.CODE);

    assertTrue(result.isTruncated());
    assertEquals("prevKey", result.getNext().get("param").asText());
    assertEquals(77L, result.getNext().get("value").asLong());
  }

  @Test
  public void testCodePolicyHasNoNextCursorOnPartialPage() throws Exception {
    ReconEndpointRouter router = mock(ReconEndpointRouter.class);
    when(router.route(eq("api_v1_containers"), any()))
        .thenReturn(Response.ok(containersPage(2, 77L)).build());

    Map<String, String> params = new HashMap<>();
    params.put("limit", "3");
    ReconQueryResult result = new ReconQueryExecutor(router)
        .execute("api_v1_containers", params, QueryPolicy.CODE);

    assertFalse(result.isTruncated());
    assertNull(result.getNext());
  }

  @Test
  public void testStandardPolicyNeverSetsNextCursor() throws Exception {
    ReconEndpointRouter router = mock(ReconEndpointRouter.class);
    when(router.route(eq("api_v1_containers"), any()))
        .thenReturn(Response.ok(containersPage(2, 77L)).build());

    Map<String, String> params = new HashMap<>();
    params.put("limit", "2");
    ReconQueryResult result = new ReconQueryExecutor(router).execute("api_v1_containers", params);

    assertTrue(result.isTruncated());
    assertNull(result.getNext());
  }

  private static Map<String, Object> containersPage(int count, long prevKey) {
    Map<String, Object> entity = nestedContainersBody(count);
    @SuppressWarnings("unchecked")
    Map<String, Object> data = (Map<String, Object>) entity.get("data");
    data.put("prevKey", prevKey);
    return entity;
  }

  private static Map<String, Object> dataObjectArrayBody(int count) {
    Map<String, Object> entity = new HashMap<>();
    entity.put("data", Collections.nCopies(count, Collections.singletonMap("hostname", "host1")));
    return entity;
  }

  private static Map<String, Object> nestedContainersBody(int count) {
    Map<String, Object> data = new HashMap<>();
    data.put("containers", Collections.nCopies(count, Collections.singletonMap("containerID", 1L)));
    Map<String, Object> entity = new HashMap<>();
    entity.put("data", data);
    return entity;
  }
}
