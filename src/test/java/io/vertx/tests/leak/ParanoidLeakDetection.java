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

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Runs a test class at the {@code PARANOID} detection level, restoring the previous level afterward.
 *
 * <p>The suite default only samples allocations, so it notices a leak that repeats but misses one that happens
 * once. A test written to catch a single leak needs every allocation tracked, otherwise it passes with or without the bug.
 *
 * <p>Handled by {@link LeakDetectionExtension}, inherited from {@code TestBase}. Does nothing when detection is
 * {@code DISABLED}.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
public @interface ParanoidLeakDetection {
}
