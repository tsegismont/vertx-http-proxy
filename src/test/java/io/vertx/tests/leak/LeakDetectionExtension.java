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
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

import java.util.List;

/**
 * Fails a test class whose buffers leaked.
 *
 * <p>Checks once per class, not once per test: leaks are reported late, so a finer check would cost a garbage
 * collection per test without being more accurate. The failure names the class where the leak was seen, which is
 * usually, but not always, the one that caused it.
 *
 * <p>The suite runs at {@code SIMPLE}, which only samples allocations and can miss a leak that happens once. To go
 * further, annotate the class with {@link ParanoidLeakDetection}, or run the whole suite with
 * {@code -Dvertx.surefire.netty.leakDetection.level=PARANOID} to also get the stack trace of the leaked allocation.
 *
 * <p>The level {@code DISABLED} turns the checks off. At any other level a missing
 * {@link FailingResourceLeakDetector} fails the class, otherwise a typo in the system property would leave the suite
 * unguarded without anyone noticing.
 */
public class LeakDetectionExtension implements BeforeAllCallback, AfterAllCallback {

  private ResourceLeakDetector.Level restoreLevel;

  @Override
  public void beforeAll(ExtensionContext context) {
    if (disabled()) {
      return;
    }
    if (context.getRequiredTestClass().isAnnotationPresent(ParanoidLeakDetection.class)
      && LeakDetection.level() != ResourceLeakDetector.Level.PARANOID) {
      restoreLevel = LeakDetection.level();
      ResourceLeakDetector.setLevel(ResourceLeakDetector.Level.PARANOID);
    }
    if (!LeakDetection.isInstalled()) {
      // Netty creates the detector when a buffer class is first used, which may not have happened yet. Force it.
      ByteBufAllocator.DEFAULT.directBuffer(16).release();
    }
    if (!LeakDetection.isInstalled()) {
      throw new AssertionError("Netty leak detection is set to " + LeakDetection.level() + " but "
        + FailingResourceLeakDetector.class.getName() + " was not installed, so a leak would only be logged and the"
        + " build would still pass. Netty loads it from the io.netty.customResourceLeakDetector system property,"
        + " set by the surefire configuration in pom.xml: check that the property reaches the forked JVM and that the"
        + " class is loadable by the system class loader.");
    }
  }

  @Override
  public void afterAll(ExtensionContext context) {
    if (disabled()) {
      return;
    }
    try {
      check(context);
    } finally {
      // After the check, so that it still runs at the stricter level
      if (restoreLevel != null) {
        ResourceLeakDetector.setLevel(restoreLevel);
        restoreLevel = null;
      }
    }
  }

  private void check(ExtensionContext context) {
    LeakDetection.flush();
    List<String> leaks = LeakDetection.collected();
    if (leaks.isEmpty()) {
      return;
    }
    // Forget them, so the next test class is not failed by the same leaks
    LeakDetection.reset();
    StringBuilder message = new StringBuilder(leaks.size() + " buffer leak(s) seen while running "
      + context.getDisplayName() + ". Leaks are reported late, so an earlier test class may be the cause.");
    for (String leak : leaks) {
      message.append(System.lineSeparator()).append(System.lineSeparator()).append(leak);
    }
    throw new AssertionError(message.toString());
  }

  private static boolean disabled() {
    return LeakDetection.level() == ResourceLeakDetector.Level.DISABLED;
  }
}
