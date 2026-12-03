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
package io.vertx.httpproxy.impl;

import io.netty.buffer.ByteBuf;
import io.vertx.core.Promise;
import io.vertx.core.VertxException;
import io.vertx.core.internal.http.ContentDecoder;
import io.vertx.core.internal.http.ContentEncoder;
import io.vertx.core.internal.http.FlowController;
import io.vertx.core.internal.streams.WriteResult;

/**
 * Relays the content of one HTTP stream to another without copying it.
 *
 * <p>The chunks are the reference counted buffers read from the source connection. They are passed to the encoder,
 * which owns them from then on and releases them. Piping through a {@code Buffer} instead copies every chunk on the
 * heap and loses that ownership.
 *
 * <p>Back-pressure comes from the write itself: when the destination is full, the source is paused until that write
 * drains.
 */
public class ContentRelay implements ContentDecoder<Void> {

  private static final VertxException DESTINATION_CLOSED = VertxException.noStackTrace("Destination stream closed");

  private final ContentEncoder encoder;
  private final Runnable beforeEnd;
  private final Promise<Void> completion;
  private FlowController flowController;
  private boolean stopped;

  /**
   * @param encoder    where the content is written
   * @param beforeEnd  runs before the destination is ended, which is when trailers can be set, may be {@code null}
   * @param completion succeeds when the content has been relayed and the destination ended, fails when either side
   *                   breaks
   */
  public ContentRelay(ContentEncoder encoder, Runnable beforeEnd, Promise<Void> completion) {
    this.encoder = encoder;
    this.beforeEnd = beforeEnd;
    this.completion = completion;
  }

  @Override
  public void init(FlowController flowController) {
    this.flowController = flowController;
  }

  @Override
  public void handle(ByteBuf chunk) {
    if (stopped) {
      // The caller releases the chunk when this method returns
      return;
    }
    // The encoder releases the chunk, whether the write succeeds or not
    WriteResult result = encoder.write(chunk.retain());
    if (result.failed()) {
      stop(result.cause());
    } else if (!result.isWritable()) {
      flowController.pause();
      result.drainHandler(v -> flowController.resume());
      // The destination was closed, this write will never drain
      result.disposeHandler(v -> stop(DESTINATION_CLOSED));
    }
  }

  @Override
  public Void handleEnd() {
    if (!stopped) {
      if (beforeEnd != null) {
        beforeEnd.run();
      }
      encoder.end().onComplete(completion);
    }
    return null;
  }

  @Override
  public void handleClose(Throwable cause) {
    if (cause != null) {
      // The source broke, the destination was not ended
      stopped = true;
      completion.tryFail(cause);
    }
  }

  private void stop(Throwable cause) {
    if (!stopped) {
      stopped = true;
      // Resume the source, otherwise the chunks it already holds are never read and never released
      flowController.resume();
      completion.tryFail(cause);
    }
  }
}
