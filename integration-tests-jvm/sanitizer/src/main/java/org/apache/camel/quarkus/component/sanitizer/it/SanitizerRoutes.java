/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.camel.quarkus.component.sanitizer.it;

import jakarta.enterprise.context.ApplicationScoped;
import org.apache.camel.AsyncCallback;
import org.apache.camel.AsyncProcessor;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.support.AsyncProcessorSupport;

/**
 * Two routes: one whose step keeps the {@link AsyncProcessor} contract, and one whose step throws from
 * {@code process(exchange, callback)} without calling the callback, which the sanitizer reports.
 */
@ApplicationScoped
public class SanitizerRoutes extends RouteBuilder {

    public static final String CONTRACT_KEPT = "contract-kept";
    public static final String THROWS_BEFORE_CALLBACK = "throws-before-callback";

    @Override
    public void configure() {
        from("direct:" + CONTRACT_KEPT).routeId(CONTRACT_KEPT)
                .process(new CallbackOnceProcessor()).id("callback-once-step");

        from("direct:" + THROWS_BEFORE_CALLBACK).routeId(THROWS_BEFORE_CALLBACK)
                .process(new ThrowsBeforeCallbackProcessor()).id("throwing-step");
    }

    /** Calls its callback exactly once: keeps the contract. */
    public static class CallbackOnceProcessor extends AsyncProcessorSupport {
        @Override
        public boolean process(Exchange exchange, AsyncCallback callback) {
            exchange.getMessage().setBody("Hello " + exchange.getMessage().getBody(String.class));
            callback.done(true);
            return true;
        }
    }

    /** Throws instead of calling its callback: breaks the contract (THREW_BEFORE_CALLBACK). */
    public static class ThrowsBeforeCallbackProcessor extends AsyncProcessorSupport {
        @Override
        public boolean process(Exchange exchange, AsyncCallback callback) {
            throw new IllegalStateException("Forced failure before the callback");
        }
    }
}
