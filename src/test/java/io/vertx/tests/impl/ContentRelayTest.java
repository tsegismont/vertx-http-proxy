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
package io.vertx.tests.impl;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.vertx.core.Completable;
import io.vertx.core.Expectation;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.internal.http.ContentEncoder;
import io.vertx.core.internal.http.FlowController;
import io.vertx.core.internal.streams.WriteResult;
import io.vertx.httpproxy.impl.ContentRelay;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The relay on its own, against a fake destination.
 *
 * <p>What matters here is the buffer ownership: the relay hands a chunk over to the encoder, which releases it. The
 * fake encoder releases what it is given, like a real stream does, so a chunk that reaches zero at the end of a test
 * proves the relay neither leaked nor over-released it.
 *
 * <p>The end-to-end behaviour is covered by {@code io.vertx.tests.proxy.BodyForwardingTest}.
 */
public class ContentRelayTest {

  private FakeEncoder encoder;
  private FakeFlowController flowController;
  private Promise<Void> completion;
  private List<String> events;

  @BeforeEach
  public void setUp() {
    encoder = new FakeEncoder();
    flowController = new FakeFlowController();
    completion = Promise.promise();
    events = new ArrayList<>();
  }

  private ContentRelay relay(Runnable beforeEnd) {
    ContentRelay relay = new ContentRelay(encoder, beforeEnd, completion);
    relay.init(flowController);
    return relay;
  }

  /**
   * Plays the life of a chunk: the source allocates it, the relay handles it, then the source releases it as the
   * contract says it does once {@code handle} returned.
   */
  private ByteBuf deliver(ContentRelay relay, ByteBuf chunk) {
    relay.handle(chunk);
    chunk.release();
    return chunk;
  }

  @Test
  public void testHandsTheChunkOverToTheEncoder() {
    ContentRelay relay = relay(null);
    ByteBuf chunk = Unpooled.buffer().writeByte(1);
    deliver(relay, chunk);
    assertEquals(1, encoder.written.size());
    assertSame(chunk, encoder.written.get(0));
    assertEquals(0, chunk.refCnt(), "the chunk was retained more than once, or never released");
  }

  @Test
  public void testDropsChunksOnceStopped() {
    ContentRelay relay = relay(null);
    relay.handleClose(new RuntimeException("source broke"));
    ByteBuf chunk = Unpooled.buffer().writeByte(1);
    deliver(relay, chunk);
    assertEquals(0, encoder.written.size(), "a stopped relay must not keep writing");
    assertEquals(0, chunk.refCnt(), "a dropped chunk must not be retained");
  }

  @Test
  public void testPausesTheSourceUntilTheWriteDrains() {
    ContentRelay relay = relay(null);
    FakeWrite write = encoder.nextWriteIsFull();
    deliver(relay, Unpooled.buffer().writeByte(1));
    assertEquals(1, flowController.pauses, "a full destination must pause the source");
    assertEquals(0, flowController.resumes);
    write.drain();
    assertEquals(1, flowController.resumes, "the source must resume once the write drained");
    assertFalse(completion.future().isComplete());
  }

  @Test
  public void testStopsWhenTheWriteIsDisposed() {
    ContentRelay relay = relay(null);
    FakeWrite write = encoder.nextWriteIsFull();
    deliver(relay, Unpooled.buffer().writeByte(1));
    write.dispose();
    assertTrue(completion.future().failed(), "a destination that will never drain must fail the transfer");
    // Nobody reads the source anymore, so it has to be resumed: its chunks are only released when they are read
    assertEquals(1, flowController.resumes, "the source must be resumed so its queued chunks are released");
    ByteBuf chunk = Unpooled.buffer().writeByte(1);
    deliver(relay, chunk);
    assertEquals(0, chunk.refCnt());
  }

  @Test
  public void testStopsWhenTheWriteFails() {
    ContentRelay relay = relay(null);
    RuntimeException cause = new RuntimeException("destination broke");
    encoder.nextWriteFailsWith(cause);
    deliver(relay, Unpooled.buffer().writeByte(1));
    assertSame(cause, completion.future().cause());
    assertEquals(1, flowController.resumes);
  }

  @Test
  public void testEndsTheDestinationAfterTheHook() {
    ContentRelay relay = relay(() -> events.add("beforeEnd"));
    assertNull(relay.handleEnd());
    assertEquals(List.of("beforeEnd", "end"), events, "trailers must be set before the destination is ended");
    assertFalse(completion.future().isComplete(), "the transfer ends when the last write does");
    encoder.endWrite.promise.complete(null);
    assertTrue(completion.future().succeeded());
  }

  @Test
  public void testDoesNotEndTheDestinationOnceStopped() {
    ContentRelay relay = relay(() -> events.add("beforeEnd"));
    relay.handleClose(new RuntimeException("source broke"));
    relay.handleEnd();
    assertEquals(List.of(), events, "a broken transfer must not end the destination");
  }

  @Test
  public void testFailsWhenTheSourceBreaks() {
    ContentRelay relay = relay(null);
    RuntimeException cause = new RuntimeException("source broke");
    relay.handleClose(cause);
    assertSame(cause, completion.future().cause());
  }

  @Test
  public void testIgnoresTheCleanCloseOfTheSource() {
    ContentRelay relay = relay(null);
    relay.handleEnd();
    encoder.endWrite.promise.complete(null);
    relay.handleClose(null);
    assertTrue(completion.future().succeeded());
  }

  /**
   * Records what it is written and releases it, as the contract says a stream does.
   */
  private class FakeEncoder implements ContentEncoder {

    private final List<ByteBuf> written = new ArrayList<>();
    private FakeWrite nextWrite;
    private FakeWrite endWrite;

    FakeWrite nextWriteIsFull() {
      nextWrite = new FakeWrite(false);
      return nextWrite;
    }

    void nextWriteFailsWith(Throwable cause) {
      nextWrite = new FakeWrite(false);
      nextWrite.promise.fail(cause);
    }

    @Override
    public WriteResult write(ByteBuf chunk) {
      written.add(chunk);
      chunk.release();
      FakeWrite write = nextWrite != null ? nextWrite : new FakeWrite(true);
      nextWrite = null;
      return write;
    }

    @Override
    public WriteResult end(ByteBuf chunk) {
      write(chunk);
      return end();
    }

    @Override
    public WriteResult end() {
      events.add("end");
      endWrite = new FakeWrite(true);
      return endWrite;
    }
  }

  private static class FakeFlowController implements FlowController {

    private int pauses;
    private int resumes;

    @Override
    public FlowController pause() {
      pauses++;
      return this;
    }

    @Override
    public FlowController fetch(long amount) {
      resumes++;
      return this;
    }
  }

  /**
   * A write whose writability and outcome the test decides. Everything a {@link Future} does is delegated to a
   * promise, so only the signalling is faked.
   */
  private static class FakeWrite implements WriteResult {

    private final Promise<Void> promise = Promise.promise();
    private final Future<Void> future = promise.future();
    private final boolean writable;
    private Handler<Void> drainHandler;
    private Handler<Void> disposeHandler;

    FakeWrite(boolean writable) {
      this.writable = writable;
    }

    void drain() {
      Handler<Void> handler = drainHandler;
      drainHandler = null;
      disposeHandler = null;
      handler.handle(null);
    }

    void dispose() {
      Handler<Void> handler = disposeHandler;
      drainHandler = null;
      disposeHandler = null;
      handler.handle(null);
    }

    @Override
    public boolean isWritable() {
      return writable;
    }

    @Override
    public WriteResult drainHandler(Handler<Void> handler) {
      drainHandler = handler;
      return this;
    }

    @Override
    public WriteResult disposeHandler(Handler<Void> handler) {
      disposeHandler = handler;
      return this;
    }

    @Override
    public boolean isComplete() {
      return future.isComplete();
    }

    @Override
    public Future<Void> onComplete(Completable<? super Void> handler) {
      return future.onComplete(handler);
    }

    @Override
    public Void result() {
      return future.result();
    }

    @Override
    public Throwable cause() {
      return future.cause();
    }

    @Override
    public boolean succeeded() {
      return future.succeeded();
    }

    @Override
    public boolean failed() {
      return future.failed();
    }

    @Override
    public <U> Future<U> compose(Function<? super Void, Future<U>> successMapper,
                                 Function<Throwable, Future<U>> failureMapper) {
      return future.compose(successMapper, failureMapper);
    }

    @Override
    public <U> Future<U> transform(Function<io.vertx.core.AsyncResult<Void>, Future<U>> mapper) {
      return future.transform(mapper);
    }

    @Override
    public <U> Future<Void> eventually(Supplier<Future<U>> mapper) {
      return future.eventually(mapper);
    }

    @Override
    public <U> Future<U> map(Function<? super Void, U> mapper) {
      return future.map(mapper);
    }

    @Override
    public <V> Future<V> map(V value) {
      return future.map(value);
    }

    @Override
    public Future<Void> otherwise(Function<Throwable, Void> mapper) {
      return future.otherwise(mapper);
    }

    @Override
    public Future<Void> otherwise(Void value) {
      return future.otherwise(value);
    }

    @Override
    public Future<Void> expecting(Expectation<? super Void> expectation) {
      return future.expecting(expectation);
    }

    @Override
    public Future<Void> timeout(long delay, TimeUnit unit) {
      return future.timeout(delay, unit);
    }
  }
}
