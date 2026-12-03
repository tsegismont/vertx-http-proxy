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

import io.vertx.core.Future;
import io.vertx.core.http.HttpClient;
import io.vertx.core.net.SocketAddress;
import io.vertx.httpproxy.ProxyContext;
import io.vertx.httpproxy.ProxyInterceptor;
import io.vertx.httpproxy.ProxyResponse;
import io.vertx.junit5.Checkpoint;
import io.vertx.junit5.VertxTestContext;
import io.vertx.tests.TestBase;
import io.vertx.tests.leak.LeakDetectionExtension;
import io.vertx.tests.leak.ParanoidLeakDetection;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static io.vertx.core.http.HttpMethod.POST;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A body the proxy does not forward must still be read, otherwise its chunks are never released.
 *
 * <p>The proxy pauses the client request when the {@code ProxyRequest} is created, and the backend response when it
 * arrives. The HTTP server and client queue the chunks as reference counted buffers, so a paused stream that nobody
 * reads leaks them.
 *
 * <p>{@link ParanoidLeakDetection} because each exchange leaks only once: at the suite default the detector samples
 * allocations and would miss it.
 *
 * <p>The leak itself is reported by {@link LeakDetectionExtension}, inherited from {@link TestBase}.
 */
@ParanoidLeakDetection
public class DiscardedBodyTest extends TestBase {

  private static final String BODY = "0123456789".repeat(256);

  // Field, not a local: a client that becomes unreachable can be closed by the cleaner mid-test, which shows up as a
  // spurious "Pool closed" failure. Do not apply the "field can be converted to a local variable" hint here.
  private HttpClient client;

  /**
   * An interceptor drops the request body, then the response body, with {@code setBody(null)}.
   */
  @Test
  public void testBodyDroppedByInterceptor(VertxTestContext ctx) {
    Checkpoint latch = ctx.checkpoint();
    SocketAddress backend = startHttpBackend(8081, req -> req.response().end(BODY));
    startProxy(proxy -> proxy.origin(backend).addInterceptor(new ProxyInterceptor() {
      @Override
      public Future<ProxyResponse> handleProxyRequest(ProxyContext context) {
        context.request().setBody(null);
        return context.sendRequest();
      }

      @Override
      public Future<Void> handleProxyResponse(ProxyContext context) {
        context.response().setBody(null);
        return context.sendResponse();
      }
    }));
    client = vertx.createHttpClient();
    client.request(POST, 8080, "localhost", "/somepath")
      .compose(req -> req.send(BODY).compose(resp -> {
        assertEquals(200, resp.statusCode());
        return resp.body();
      }))
      .onComplete(ctx.succeeding(body -> {
        assertEquals("", body.toString());
        latch.flag();
      }));
    latch.await(Duration.ofSeconds(10));
  }
}
