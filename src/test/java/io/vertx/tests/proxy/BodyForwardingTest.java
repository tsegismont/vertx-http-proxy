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
package io.vertx.tests.proxy;

import io.vertx.core.Promise;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.HttpClientResponse;
import io.vertx.core.http.HttpServerResponse;
import io.vertx.core.net.SocketAddress;
import io.vertx.httpproxy.BodyTransformers;
import io.vertx.httpproxy.ProxyInterceptor;
import io.vertx.httpproxy.ProxyInterceptorBuilder;
import io.vertx.tests.TestBase;
import io.vertx.tests.leak.ParanoidLeakDetection;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import static io.vertx.core.http.HttpHeaders.CONTENT_TYPE;
import static io.vertx.core.http.HttpMethod.POST;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Bodies cross the proxy unchanged, and the slowest of the three parties sets the pace.
 *
 * <p>The proxy forwards the chunks it reads without copying them when it can, and copies them when an interceptor
 * replaced the body. Both produce the same bytes, which is what these tests check; the relay itself is covered by
 * {@code io.vertx.tests.impl.ContentRelayTest}.
 *
 * <p>{@link ParanoidLeakDetection} because the forwarded chunks are reference counted buffers: losing one is a
 * leak, and the suite default would not see it in a single exchange.
 */
@ParanoidLeakDetection
public class BodyForwardingTest extends TestBase {

  private static final Buffer BODY = Buffer.buffer("0123456789".repeat(25 * 1024));
  private static final String TEXT = "text/plain";
  private static final int CHUNK_SIZE = 64 * 1024;
  private static final int CHUNKS = 256;

  // Field, not a local: a client that becomes unreachable can be closed by the cleaner mid-test
  private HttpClient client;

  /**
   * Starts a backend echoing the body it receives, and a proxy in front of it.
   */
  private void startEcho(Consumer<ProxyInterceptorBuilder> interceptor) {
    SocketAddress backend = startHttpBackend(8081, req -> req.body()
      .onSuccess(body -> req.response().putHeader(CONTENT_TYPE, TEXT).end(body)));
    if (interceptor == null) {
      startProxy(backend);
    } else {
      ProxyInterceptorBuilder builder = ProxyInterceptor.builder();
      interceptor.accept(builder);
      startProxy(proxy -> proxy.origin(backend).addInterceptor(builder.build()));
    }
    client = vertx.createHttpClient();
  }

  private Buffer send(Buffer body) {
    return client.request(POST, 8080, "localhost", "/somepath")
      .compose(req -> req.putHeader(CONTENT_TYPE, TEXT).send(body).compose(HttpClientResponse::body))
      .await();
  }

  @Test
  public void testForwardsBothBodies() {
    startEcho(null);
    assertEquals(BODY, send(BODY));
  }

  @Test
  public void testForwardsBodyWhenRequestHeadersAreRewritten() {
    SocketAddress backend = startHttpBackend(8081, req -> {
      assertEquals("yes", req.getHeader("x-rewritten"));
      req.body().onSuccess(body -> req.response().end(body));
    });
    startProxy(proxy -> proxy.origin(backend).addInterceptor(ProxyInterceptor.builder()
      .transformingRequestHeaders(headers -> headers.set("x-rewritten", "yes"))
      .build()));
    client = vertx.createHttpClient();
    assertEquals(BODY, send(BODY));
  }

  @Test
  public void testForwardsBodyWhenResponseHeadersAreRewritten() {
    startEcho(builder -> builder.transformingResponseHeaders(headers -> headers.set("x-rewritten", "yes")));
    Buffer received = client.request(POST, 8080, "localhost", "/somepath")
      .compose(req -> req.putHeader(CONTENT_TYPE, TEXT).send(BODY).compose(resp -> {
        assertEquals("yes", resp.getHeader("x-rewritten"));
        return resp.body();
      }))
      .await();
    assertEquals(BODY, received);
  }

  @Test
  public void testForwardsBodyWhenPathIsRewritten() {
    SocketAddress backend = startHttpBackend(8081, req -> {
      assertEquals("/prefix/somepath", req.path());
      req.body().onSuccess(body -> req.response().end(body));
    });
    startProxy(proxy -> proxy.origin(backend).addInterceptor(ProxyInterceptor.builder()
      .addingPathPrefix("/prefix")
      .build()));
    client = vertx.createHttpClient();
    assertEquals(BODY, send(BODY));
  }

  @Test
  public void testForwardsChunkedRequestBody() {
    startEcho(null);
    Buffer received = client.request(POST, 8080, "localhost", "/somepath")
      .compose(req -> {
        req.setChunked(true);
        for (int i = 0; i < 16; i++) {
          req.write(BODY);
        }
        return req.end().compose(v -> req.response()).compose(HttpClientResponse::body);
      })
      .await();
    assertEquals(16 * BODY.length(), received.length());
  }

  @Test
  public void testTransformsRequestBody() {
    startEcho(builder -> builder.transformingRequestBody(BodyTransformers.text(String::toUpperCase, "UTF-8")));
    assertEquals("HELLO", send(Buffer.buffer("Hello")).toString());
  }

  @Test
  public void testTransformsResponseBody() {
    startEcho(builder -> builder.transformingResponseBody(BodyTransformers.text(String::toLowerCase, "UTF-8")));
    assertEquals("hello", send(Buffer.buffer("Hello")).toString());
  }

  @Test
  public void testTransformsBothBodies() {
    startEcho(builder -> builder
      .transformingRequestBody(BodyTransformers.text(String::toUpperCase, "UTF-8"))
      .transformingResponseBody(BodyTransformers.text(String::toLowerCase, "UTF-8")));
    assertEquals("hello", send(Buffer.buffer("Hello")).toString());
  }

  /**
   * A client that reads slowly must slow the backend down, instead of the proxy piling the response up in memory.
   */
  @Test
  public void testSlowsTheBackendDownWhenTheClientIsSlow() {
    AtomicBoolean backendWasStalled = new AtomicBoolean();
    SocketAddress backend = startHttpBackend(8081, req -> {
      HttpServerResponse response = req.response().setChunked(true);
      writeChunk(response, 0, backendWasStalled);
    });
    startProxy(backend);
    client = vertx.createHttpClient();
    Buffer received = client.request(POST, 8080, "localhost", "/somepath")
      .compose(req -> req.send(Buffer.buffer()).compose(resp -> {
        resp.pause();
        vertx.setTimer(250, id -> resp.resume());
        return resp.body();
      }))
      .await();
    assertEquals(CHUNKS * CHUNK_SIZE, received.length());
    assertTrue(backendWasStalled.get(), "the backend was never asked to slow down, the proxy buffered the response");
  }

  private void writeChunk(HttpServerResponse response, int index, AtomicBoolean stalled) {
    if (index == CHUNKS) {
      response.end();
      return;
    }
    response.write(Buffer.buffer(new byte[CHUNK_SIZE]));
    if (response.writeQueueFull()) {
      stalled.set(true);
      response.drainHandler(v -> writeChunk(response, index + 1, stalled));
    } else {
      writeChunk(response, index + 1, stalled);
    }
  }

  /**
   * A client that gives up in the middle of a download leaves chunks queued in the proxy, which must still be
   * released. The leak is reported by the extension inherited from {@link TestBase}.
   */
  @Test
  @Disabled("Leaks until the vertx-core fix releasing cancelled HTTP/1 server writes reaches a published snapshot")
  public void testDoesNotLeakWhenTheClientGivesUp() {
    SocketAddress backend = startHttpBackend(8081, req -> {
      HttpServerResponse response = req.response().setChunked(true);
      writeChunk(response, 0, new AtomicBoolean());
    });
    startProxy(backend);
    client = vertx.createHttpClient();
    client.request(POST, 8080, "localhost", "/somepath")
      .compose(req -> req.send(Buffer.buffer()).compose(resp -> {
        // Read nothing, so that the proxy fills up with chunks it cannot pass on, then give up
        resp.pause();
        Promise<Void> aborted = Promise.promise();
        vertx.setTimer(500, id -> resp.request().connection().close().onComplete(aborted));
        return aborted.future();
      }))
      .await();
  }
}
