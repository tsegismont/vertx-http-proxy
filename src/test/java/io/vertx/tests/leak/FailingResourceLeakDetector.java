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

import io.netty.util.ResourceLeakDetector;

/**
 * A {@link ResourceLeakDetector} recording what it detects in {@link LeakDetection}, so a leaked buffer fails the
 * build instead of only being logged.
 *
 * <p>Netty creates this class itself, from the {@code io.netty.customResourceLeakDetector} system property set by
 * surefire in {@code pom.xml}. Installing a factory from the test code instead does not work: the allocator keeps
 * its detector in a {@code static final} field, and no test hook runs before that field is initialized.
 *
 * <p>Netty looks up both constructors by reflection. Only the first one is used, but without the second Netty logs
 * {@code SEVERE: Could not load custom resource leak detector class provided}, which looks like the harness is
 * broken when it is not.
 */
public class FailingResourceLeakDetector<T> extends ResourceLeakDetector<T> {

  public FailingResourceLeakDetector(Class<?> resourceType, int samplingInterval) {
    super(resourceType, samplingInterval);
    LeakDetection.markInstalled();
  }

  @Deprecated
  public FailingResourceLeakDetector(Class<?> resourceType, int samplingInterval, long maxActive) {
    this(resourceType, samplingInterval);
  }

  /**
   * Netty drops a leak report when error logging is off. The build must not depend on the logging configuration.
   */
  @Override
  protected boolean needReport() {
    return true;
  }

  @Override
  protected void reportTracedLeak(String resourceType, String records) {
    LeakDetection.record(resourceType + ".release() was not called before it was garbage collected." + records);
    super.reportTracedLeak(resourceType, records);
  }

  @Override
  protected void reportUntracedLeak(String resourceType) {
    LeakDetection.record(resourceType + ".release() was not called before it was garbage collected, and no allocation"
      + " record was kept. Run with -Dvertx.surefire.netty.leakDetection.level=PARANOID to locate it.");
    super.reportUntracedLeak(resourceType);
  }
}
