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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.security.Principal;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link CodeModeLedger}: id shape, principal binding, expiry, bounds and budgets.
 */
public class TestCodeModeLedger {

  private final AtomicLong now = new AtomicLong(1_000L);
  private CodeModeLedger ledger;

  @BeforeEach
  public void setUp() {
    ledger = new CodeModeLedger(now::get);
  }

  @Test
  public void testIdIs128BitHexAndUnique() {
    CodeModeLedger.Entry a = create(null);
    CodeModeLedger.Entry b = create(null);
    assertEquals(32, a.getId().length());
    assertTrue(a.getId().matches("[0-9a-f]{32}"));
    assertNotEquals(a.getId(), b.getId());
    assertEquals(64, a.getCodeSha256().length());
  }

  @Test
  public void testEntryIsBoundToPrincipal() {
    CodeModeLedger.Entry entry = create(principal("alice"));
    assertTrue(entry.isOwnedBy(principal("alice")));
    assertFalse(entry.isOwnedBy(principal("bob")));
    assertFalse(entry.isOwnedBy(null));
  }

  @Test
  public void testNullPrincipalMatchesNullWhenSecurityIsOff() {
    CodeModeLedger.Entry entry = create(null);
    assertTrue(entry.isOwnedBy(null));
    assertFalse(entry.isOwnedBy(principal("alice")));
  }

  @Test
  public void testEntryExpiresAfterTtl() {
    CodeModeLedger.Entry entry = create(null);
    assertNotNull(ledger.find(entry.getId()));
    now.addAndGet(CodeModeLedger.TTL_MS + 1);
    assertNull(ledger.find(entry.getId()));
  }

  @Test
  public void testToolWindowClosesBeforeTtl() {
    CodeModeLedger.Entry entry = create(null);
    assertTrue(ledger.isToolWindowOpen(entry));
    now.addAndGet(CodeModeLedger.TOOL_WINDOW_MS + 1);
    assertFalse(ledger.isToolWindowOpen(entry));
    assertNotNull(ledger.find(entry.getId()));
  }

  @Test
  public void testOldestEntryIsEvictedAtCapacity() {
    CodeModeLedger.Entry first = create(null);
    for (int i = 0; i < CodeModeLedger.MAX_ENTRIES; i++) {
      create(null);
    }
    assertNull(ledger.find(first.getId()));
  }

  @Test
  public void testCallBudgetFlagsBudgetHit() {
    CodeModeLedger.Entry entry = create(null);
    for (int i = 0; i < CodeModeLedger.MAX_CALLS; i++) {
      assertTrue(entry.reserveCall());
    }
    assertFalse(entry.isBudgetHit());
    assertFalse(entry.reserveCall());
    assertTrue(entry.isBudgetHit());
    assertEquals(CodeModeLedger.MAX_CALLS, entry.getCalls());
  }

  @Test
  public void testRecordAndByteBudgetsBlockTheNextCall() {
    CodeModeLedger.Entry records = create(null);
    assertTrue(records.reserveCall());
    records.addUsage(CodeModeLedger.MAX_RECORDS, 10);
    assertFalse(records.reserveCall());
    assertTrue(records.isBudgetHit());

    CodeModeLedger.Entry bytes = create(null);
    assertTrue(bytes.reserveCall());
    bytes.addUsage(1, CodeModeLedger.MAX_BYTES);
    assertFalse(bytes.reserveCall());
    assertTrue(bytes.isBudgetHit());
  }

  @Test
  public void testRepairCanBeClaimedOnlyOnce() {
    CodeModeLedger.Entry entry = create(null);
    assertTrue(entry.claimRepair());
    assertFalse(entry.claimRepair());
  }

  @Test
  public void testLiveCountIsPerPrincipalAndIgnoresFinishedRuns() {
    CodeModeLedger.Entry first = create(principal("alice"));
    create(principal("alice"));
    create(principal("bob"));
    assertEquals(2, ledger.liveCount(principal("alice")));
    assertEquals(1, ledger.liveCount(principal("bob")));
    assertEquals(0, ledger.liveCount(null));

    first.markFinished();
    assertEquals(1, ledger.liveCount(principal("alice")));
  }

  @Test
  public void testLiveCountDropsAbandonedRunsWhenTheToolWindowCloses() {
    create(principal("alice"));
    now.addAndGet(CodeModeLedger.TOOL_WINDOW_MS + 1);
    assertEquals(0, ledger.liveCount(principal("alice")));
  }

  private CodeModeLedger.Entry create(Principal principal) {
    return ledger.create(principal, "return 1;", "how many?", "model", "provider");
  }

  private static Principal principal(String name) {
    return () -> name;
  }
}
