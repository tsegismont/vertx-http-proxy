/*
 * Copyright (c) 2011-2026 Contributors to the Eclipse Foundation
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License 2.0 which is available at
 * http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
 * which is available at https://www.apache.org/licenses/LICENSE-2.0.
 *
 * SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
 */
package io.vertx.tests.leak;

import io.netty.buffer.ByteBufAllocator;
import io.netty.util.ResourceLeakDetector;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

/**
 * Checks the leak harness itself: a broken harness reports nothing, exactly like a suite that does not leak.
 *
 * <p>Does not extend {@link io.vertx.tests.TestBase} on purpose: this class leaks on purpose, and
 * {@link LeakDetectionExtension} would fail it. It is not annotated with {@link ParanoidLeakDetection} either,
 * because it must prove that the level the suite really runs at does catch leaks.
 */
public class LeakDetectionSelfTest {

  @Test
  public void testDetectorIsInstalled() {
    assumeFalse(LeakDetection.level() == ResourceLeakDetector.Level.DISABLED, "leak detection is off");
    // Use the allocator, so that Netty creates the detector
    ByteBufAllocator.DEFAULT.directBuffer(16).release();
    assertTrue(LeakDetection.isInstalled(), "the custom leak detector was not installed, see "
      + LeakDetectionExtension.class.getSimpleName());
  }

  @Test
  public void testLeakIsReported() {
    assumeFalse(LeakDetection.level() == ResourceLeakDetector.Level.DISABLED, "leak detection is off");
    // Snapshot instead of reset: an earlier test class may have leaked without it being reported yet, and dropping
    // that would hide a real leak
    List<String> before = LeakDetection.collected();
    try {
      leak();
      long deadline = System.currentTimeMillis() + 10_000;
      while (LeakDetection.collected().size() == before.size() && System.currentTimeMillis() < deadline) {
        LeakDetection.flush();
      }
      assertTrue(LeakDetection.collected().size() > before.size(),
        "buffers leaked on purpose were not reported, so the suite is not guarded against leaks");
    } finally {
      // The leak was intentional: do not fail a later test class with it, but keep what was reported earlier
      LeakDetection.restore(before);
    }
  }

  /**
   * Number of buffers to leak.
   *
   * <p>One is enough at {@code PARANOID}, but the suite default only samples about one allocation in 128. Leaking
   * many makes it almost certain that one of them is tracked. This is also why a test hunting a single leak needs
   * {@link ParanoidLeakDetection}.
   */
  private static final int LEAK_COUNT = 2048;

  /**
   * Allocates buffers and drops them without releasing. In its own method so the caller keeps no reference to them,
   * which would stop the garbage collector from reclaiming them.
   */
  private static void leak() {
    for (int i = 0; i < LEAK_COUNT; i++) {
      ByteBufAllocator.DEFAULT.directBuffer(16).writeByte(0);
    }
  }
}
