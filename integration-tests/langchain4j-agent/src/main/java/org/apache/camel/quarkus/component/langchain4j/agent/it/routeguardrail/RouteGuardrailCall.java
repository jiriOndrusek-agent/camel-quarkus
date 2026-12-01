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
package org.apache.camel.quarkus.component.langchain4j.agent.it.routeguardrail;

import java.util.Locale;
import java.util.Map;

import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;

/**
 * Calls a guardrail route and reads its outcome. The contract: body = text to check, exchange properties = context,
 * header {@code CamelAiGuardrailOutcome} = {@code success|rewrite|failure|fatal} (absent = success, case-insensitive).
 * The body is the new text only with {@code rewrite}, which needs a body. A route exception or an unknown outcome is
 * fatal (fail closed), also an exception the route handles itself (handled, continued, doCatch) or recovers by a
 * redelivery when it sets no outcome: a recovered redelivery cannot be told apart from a handled failure, so a route
 * that retries ends with {@code success}. An explicit outcome wins over everything but rollback-only. A blank or null
 * outcome (an unset variable) and a rollback-only exchange (whatever the outcome) are fatal too.
 * <p>
 * The strict per type tag check of {@code camel-ai-guardrail} does not apply: this helper calls one given route. It
 * deliberately skips the circuit breaker signal check of {@code camel-ai-guardrail}, as Camel Quarkus is on Camel 4.23.
 */
final class RouteGuardrailCall {
    static final String OUTCOME = "CamelAiGuardrailOutcome";
    static final String MESSAGE = "CamelAiGuardrailMessage";
    static final String TYPE = "CamelAiGuardrailType";
    static final String USER_MESSAGE = "CamelAiGuardrailUserMessage";

    enum Kind {
        SUCCESS,
        REWRITE,
        FAILURE,
        FATAL
    }

    record Result(Kind kind, String text, Throwable cause) {
    }

    private RouteGuardrailCall() {
    }

    static Result call(ProducerTemplate template, String uri, String text, Map<String, Object> properties) {
        Exchange answer = template.request(uri, exchange -> {
            exchange.getMessage().setBody(text);
            properties.forEach(exchange::setProperty);
        });
        if (answer.getException() != null) {
            return new Result(Kind.FATAL, "Guardrail route " + uri + " failed", answer.getException());
        }
        if (answer.isRollbackOnly() || answer.isRollbackOnlyLast()) {
            return new Result(Kind.FATAL, "Guardrail route " + uri + " was marked rollback only", null);
        }
        String outcome = answer.getMessage().getHeader(OUTCOME, String.class);
        String message = answer.getMessage().getHeader(MESSAGE, "Guardrail route " + uri + " rejected the text",
                String.class);
        if (outcome == null ? answer.getMessage().getHeaders().containsKey(OUTCOME) : outcome.isBlank()) {
            // set to null or blank, such as by an unset variable: never a silent pass
            return new Result(Kind.FATAL, "Guardrail route " + uri + " returned a blank outcome", null);
        }
        if (outcome == null) {
            // a route that handles its own exception (or recovers it by a redelivery) and sets no outcome fails closed
            Throwable caught = answer.getProperty(Exchange.EXCEPTION_CAUGHT, Throwable.class);
            if (caught != null || answer.getExchangeExtension().isFailureHandled()) {
                return new Result(Kind.FATAL, "Guardrail route " + uri + " failed", caught);
            }
            return new Result(Kind.SUCCESS, null, null);
        }
        return switch (outcome.trim().toLowerCase(Locale.ROOT)) {
        case "success" -> new Result(Kind.SUCCESS, null, null);
        case "rewrite" -> {
            String body = answer.getMessage().getBody(String.class);
            yield body != null
                    ? new Result(Kind.REWRITE, body, null)
                    : new Result(Kind.FATAL, "Guardrail route " + uri + " returned rewrite without a body", null);
        }
        case "failure" -> new Result(Kind.FAILURE, message, null);
        case "fatal" -> new Result(Kind.FATAL, message, null);
        default -> new Result(Kind.FATAL, "Unknown guardrail outcome '" + outcome + "' from " + uri, null);
        };
    }
}
