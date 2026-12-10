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

import jakarta.enterprise.context.ApplicationScoped;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;

import static org.apache.camel.quarkus.component.langchain4j.agent.it.routeguardrail.RouteGuardrailCall.MESSAGE;
import static org.apache.camel.quarkus.component.langchain4j.agent.it.routeguardrail.RouteGuardrailCall.OUTCOME;
import static org.apache.camel.quarkus.component.langchain4j.agent.it.routeguardrail.RouteGuardrailCall.USER_MESSAGE;

@ApplicationScoped
public class RouteGuardrailRoutes extends RouteBuilder {
    @Override
    public void configure() {
        from("direct:route-guardrail-agent")
                .to("langchain4j-agent:route-guardrails?agent=#agentWithRouteGuardrails");

        // the guardrail routes: what the user text contains selects the outcome
        from("direct:route-guardrail-input")
                // the route handles this exception itself and sets no outcome: still fatal
                .onException(IllegalArgumentException.class).handled(true).end()
                .choice()
                .when(body().contains("123-45-6789"))
                .setHeader(OUTCOME, constant("failure"))
                .setHeader(MESSAGE, constant("SSN is not allowed"))
                .when(body().contains("password"))
                .setHeader(OUTCOME, constant("rewrite"))
                .transform(body().regexReplaceAll("password", "[removed]"))
                .when(body().contains("fatal-input"))
                .setHeader(OUTCOME, constant("fatal"))
                .setHeader(MESSAGE, constant("Input is fatal"))
                .when(body().contains("route-error"))
                .throwException(new IllegalStateException("guardrail backend down"))
                .when(body().contains("handled-error"))
                .throwException(new IllegalArgumentException("guardrail backend down"))
                .when(body().contains("http-like"))
                // a step that replaces the body (an HTTP call, say) without an outcome must not rewrite the prompt
                .setBody(constant("{\"status\":200}"))
                .when(body().contains("bogus-outcome"))
                .setHeader(OUTCOME, constant("allow"))
                .when(body().contains("mixed-case-rewrite"))
                .setHeader(OUTCOME, constant(" Rewrite "))
                .transform(body().append("!"))
                .when(body().contains("null-rewrite"))
                .setHeader(OUTCOME, constant("rewrite"))
                .setBody(constant((Object) null))
                .when(body().contains("blank-outcome"))
                // such as an unset variable: set to null, never a silent pass
                .setHeader(OUTCOME, simple("${variable.decision}"))
                .when(body().contains("rollback-only"))
                .markRollbackOnly()
                .when(body().contains("continued-error"))
                .to("direct:route-guardrail-continued")
                .when(body().contains("flaky-no-outcome"))
                .to("direct:route-guardrail-flaky")
                .when(body().contains("flaky-success"))
                .to("direct:route-guardrail-flaky")
                .setHeader(OUTCOME, constant("success"))
                .end();

        // the route continues after this exception and sets no outcome: still fatal
        from("direct:route-guardrail-continued")
                .onException(IllegalStateException.class).continued(true).end()
                .throwException(new IllegalStateException("guardrail backend down"));

        // the first attempt fails, the redelivery succeeds: without an explicit outcome this is still fatal
        from("direct:route-guardrail-flaky")
                .errorHandler(defaultErrorHandler().maximumRedeliveries(2).redeliveryDelay(0))
                .process(exchange -> {
                    // fails the first attempt of each exchange only
                    if (exchange.getMessage().getHeader(Exchange.REDELIVERY_COUNTER, 0, Integer.class) == 0) {
                        throw new IllegalStateException("flaky guardrail backend");
                    }
                });

        from("direct:route-guardrail-output")
                .choice()
                .when(exchangeProperty(USER_MESSAGE).contains("redact-answer"))
                .setHeader(OUTCOME, constant("rewrite"))
                .setBody(constant("[answer redacted]"))
                .when(exchangeProperty(USER_MESSAGE).contains("reject-answer"))
                .setHeader(OUTCOME, constant("failure"))
                .setHeader(MESSAGE, constant("Answer rejected"))
                .when(exchangeProperty(USER_MESSAGE).contains("fatal-answer"))
                .setHeader(OUTCOME, constant("fatal"))
                .setHeader(MESSAGE, constant("Answer is fatal"))
                .when(exchangeProperty(USER_MESSAGE).contains("error-answer"))
                .throwException(new IllegalStateException("guardrail backend down"))
                .end();
    }
}
