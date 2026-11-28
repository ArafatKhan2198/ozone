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
import static org.junit.jupiter.api.Assertions.assertNull;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link ReconToolCursors#next}: where each tool's next-page cursor is read from, and
 * the cases where no cursor is offered.
 */
public class TestReconToolCursorsNext {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  @Test
  public void testContainersCursorFromDataPrevKey() throws Exception {
    JsonNode next = ReconToolCursors.next("api_v1_containers", Collections.emptyMap(),
        json("{\"data\":{\"containers\":[{},{}],\"prevKey\":77}}"));
    assertEquals("prevKey", next.get("param").asText());
    assertEquals(77L, next.get("value").asLong());
  }

  @Test
  public void testDeletedContainersCursorFromLastArrayElement() throws Exception {
    JsonNode next = ReconToolCursors.next("api_v1_containers_deleted", Collections.emptyMap(),
        json("[{\"containerId\":5},{\"containerId\":9}]"));
    assertEquals("prevKey", next.get("param").asText());
    assertEquals(9L, next.get("value").asLong());
  }

  @Test
  public void testUnhealthyCursorUsesMinContainerId() throws Exception {
    JsonNode next = ReconToolCursors.next("api_v1_containers_unhealthy", Collections.emptyMap(),
        json("{\"lastKey\":12}"));
    assertEquals("minContainerId", next.get("param").asText());
    assertEquals(12L, next.get("value").asLong());
  }

  @Test
  public void testNumericCursorMustAdvance() throws Exception {
    Map<String, String> params = new HashMap<>();
    params.put("minContainerId", "100");
    // An empty last page reports a default such as 0; following it would restart the scan.
    assertNull(ReconToolCursors.next("api_v1_containers_unhealthy", params, json("{\"lastKey\":0}")));
    assertNull(ReconToolCursors.next("api_v1_containers_unhealthy", params, json("{\"lastKey\":100}")));
  }

  @Test
  public void testTextCursorMustChange() throws Exception {
    Map<String, String> params = new HashMap<>();
    params.put("prevKey", "/vol/b/k1");
    assertNull(ReconToolCursors.next("api_v1_keys_listKeys", params, json("{\"lastKey\":\"/vol/b/k1\"}")));
    assertNull(ReconToolCursors.next("api_v1_keys_listKeys", params, json("{\"lastKey\":\"\"}")));
    JsonNode next = ReconToolCursors.next("api_v1_keys_listKeys", params, json("{\"lastKey\":\"/vol/b/k2\"}"));
    assertEquals("/vol/b/k2", next.get("value").asText());
  }

  @Test
  public void testVolumesAndBucketsReadLastElement() throws Exception {
    JsonNode volumes = ReconToolCursors.next("api_v1_volumes", Collections.emptyMap(),
        json("{\"volumes\":[{\"volume\":\"a\"},{\"volume\":\"b\"}]}"));
    assertEquals("b", volumes.get("value").asText());
    JsonNode buckets = ReconToolCursors.next("api_v1_buckets", Collections.emptyMap(),
        json("{\"buckets\":[{\"name\":\"x\"}]}"));
    assertEquals("x", buckets.get("value").asText());
  }

  @Test
  public void testNoCursorWhenValueMissingOrToolHasNone() throws Exception {
    assertNull(ReconToolCursors.next("api_v1_volumes", Collections.emptyMap(), json("{\"volumes\":[]}")));
    assertNull(ReconToolCursors.next("api_v1_containers_deleted", Collections.emptyMap(), json("[]")));
    assertNull(ReconToolCursors.next("api_v1_clusterState", Collections.emptyMap(), json("{\"lastKey\":5}")));
  }

  private static JsonNode json(String text) throws Exception {
    return MAPPER.readTree(text);
  }
}
