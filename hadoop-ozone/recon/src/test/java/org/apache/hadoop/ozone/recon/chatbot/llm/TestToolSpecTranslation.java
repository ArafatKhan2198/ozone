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

package org.apache.hadoop.ozone.recon.chatbot.llm;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.langchain4j.agent.tool.ToolSpecification;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.ozone.recon.chatbot.llm.LLMClient.ToolSpec;
import org.junit.jupiter.api.Test;

/** Tests that required tool parameters survive translation to LangChain4j. */
public class TestToolSpecTranslation {

  @Test
  public void testRequiredParametersArePassedThrough() {
    Map<String, Object> schema = new HashMap<>();
    schema.put("startPrefix", "string");
    schema.put("limit", "integer");
    ToolSpec spec = new ToolSpec("api_v1_keys_listKeys", "list", schema,
        Collections.singletonList("startPrefix"));

    ToolSpecification translated =
        LangChain4jDispatcher.toLangChain4jToolSpecs(Collections.singletonList(spec)).get(0);

    assertEquals(Collections.singletonList("startPrefix"), translated.parameters().required());
  }

  @Test
  public void testEmptyRequiredListIsOmitted() {
    ToolSpec spec = new ToolSpec("api_v1_clusterState", "state",
        Collections.singletonMap("limit", "integer"));

    ToolSpecification translated =
        LangChain4jDispatcher.toLangChain4jToolSpecs(Collections.singletonList(spec)).get(0);
    List<String> required = translated.parameters().required();

    assertTrue(required == null || required.isEmpty());
  }
}
