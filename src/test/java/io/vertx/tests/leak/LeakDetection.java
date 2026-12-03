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

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.util.ResourceLeakDetector;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * The registry of the leaks reported by {@link FailingResourceLeakDetector}.
 *
 * <p>Netty only logs a leak, no build fails on it. This registry collects the reports so
 * {@link LeakDetectionExtension} can turn them into test failures.
 *
 * <p>Detection is best-effort: a leak is seen only after the garbage collector reclaims the leaked buffer, and only
 * reported on a later allocation. A leak can therefore surface in a test class that comes after the one that caused
 * it, or not at all.
 */
public final class LeakDetection {

  private static final List<String> LEAKS = Collections.synchronizedList(new ArrayList<>());

  private static volatile boolean installed;

  private LeakDetection() {
  }

  /**
   * Called by {@link FailingResourceLeakDetector} when Netty creates it. This is the only proof that the custom
   * detector was loaded.
   */
  static void markInstalled() {
    installed = true;
  }

  static void record(String leak) {
    LEAKS.add(leak);
  }

  /**
   * @return whether Netty created {@link FailingResourceLeakDetector}
   */
  public static boolean isInstalled() {
    return installed;
  }

  /**
   * @return the detection level in effect
   */
  public static ResourceLeakDetector.Level level() {
    return ResourceLeakDetector.getLevel();
  }

  /**
   * @return the leaks reported so far
   */
  public static List<String> collected() {
    synchronized (LEAKS) {
      return new ArrayList<>(LEAKS);
    }
  }

  /**
   * Forget the leaks reported so far.
   */
  public static void reset() {
    LEAKS.clear();
  }

  /**
   * Go back to a previous {@link #collected()} snapshot, dropping what was reported since.
   *
   * <p>For a test that leaks on purpose. Unlike {@link #reset()} it keeps the leaks of earlier tests, which are
   * often reported late.
   */
  static void restore(List<String> snapshot) {
    synchronized (LEAKS) {
      LEAKS.clear();
      LEAKS.addAll(snapshot);
    }
  }

  /**
   * Number of probe allocations per flush round.
   *
   * <p>Netty reports pending leaks when it tracks an allocation, and below {@code PARANOID} it only tracks about one
   * allocation in 128. A single probe would usually report nothing, many make it almost certain that one is tracked.
   */
  private static final int PROBES_PER_ROUND = 2048;

  /**
   * Ask the detector to report the leaks it knows about: collect the garbage, then allocate.
   */
  public static void flush() {
    for (int i = 0; i < 3; i++) {
      System.gc();
      try {
        // Give the garbage collector time to clear the leaked buffers
        Thread.sleep(20);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
      for (int j = 0; j < PROBES_PER_ROUND; j++) {
        ByteBuf probe = ByteBufAllocator.DEFAULT.directBuffer(16);
        probe.release();
      }
    }
  }
}
