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

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.restassured.RestAssured;
import io.restassured.response.ValidatableResponse;
import org.apache.camel.quarkus.component.langchain4j.agent.it.Langchain4jAgentTestResource;
import org.junit.jupiter.api.Test;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Fixes the route guardrail contract (outcome header, explicit rewrite, fail closed) with a scripted model.
 */
@QuarkusTestResource(Langchain4jAgentTestResource.class)
@QuarkusTest
class RouteGuardrailTest {

    @Test
    void noOutcomeIsSuccess() {
        assertModelCalls(1, () -> chat("hello").statusCode(200).body(is("Echo: hello")));
    }

    @Test
    void rewriteChangesThePrompt() {
        assertModelCalls(1, () -> chat("my password is x").statusCode(200).body(is("Echo: my [removed] is x")));
    }

    @Test
    void bodyChangeWithoutOutcomeDoesNotRewrite() {
        assertModelCalls(1, () -> chat("http-like call").statusCode(200).body(is("Echo: http-like call")));
    }

    @Test
    void failureBlocksTheModel() {
        assertModelCalls(0, () -> chat("my ssn is 123-45-6789").statusCode(500).body(containsString("SSN is not allowed")));
    }

    @Test
    void fatalBlocksTheModel() {
        assertModelCalls(0, () -> chat("fatal-input").statusCode(500).body(containsString("Input is fatal")));
    }

    @Test
    void routeExceptionFailsClosed() {
        assertModelCalls(0, () -> chat("route-error").statusCode(500)
                .body(containsString("Guardrail route direct:route-guardrail-input failed"),
                        not(containsString("Echo:"))));
    }

    @Test
    void handledRouteExceptionFailsClosed() {
        assertModelCalls(0, () -> chat("handled-error").statusCode(500)
                .body(containsString("Guardrail route direct:route-guardrail-input failed"),
                        not(containsString("Echo:"))));
    }

    @Test
    void unknownOutcomeFailsClosed() {
        assertModelCalls(0, () -> chat("bogus-outcome").statusCode(500).body(containsString("Unknown guardrail outcome")));
    }

    @Test
    void outcomeIsTrimmedAndCaseInsensitive() {
        assertModelCalls(1, () -> chat("mixed-case-rewrite").statusCode(200).body(is("Echo: mixed-case-rewrite!")));
    }

    @Test
    void rewriteWithoutBodyFailsClosed() {
        assertModelCalls(0, () -> chat("null-rewrite").statusCode(500).body(containsString("rewrite without a body")));
    }

    @Test
    void continuedRouteExceptionFailsClosed() {
        assertModelCalls(0, () -> chat("continued-error").statusCode(500)
                .body(containsString("Guardrail route direct:route-guardrail-input failed")));
    }

    @Test
    void successfulRedeliveryWithoutOutcomeFailsClosed() {
        // relies on Camel keeping Exchange.EXCEPTION_CAUGHT set after a successful redelivery
        assertModelCalls(0, () -> chat("flaky-no-outcome").statusCode(500)
                .body(containsString("Guardrail route direct:route-guardrail-input failed")));
    }

    @Test
    void successfulRedeliveryWithExplicitSuccess() {
        assertModelCalls(1, () -> chat("flaky-success").statusCode(200).body(is("Echo: flaky-success")));
    }

    @Test
    void outputRewrite() {
        assertModelCalls(1, () -> chat("redact-answer please").statusCode(200).body(is("[answer redacted]")));
    }

    @Test
    void blankOutcomeFailsClosed() {
        assertModelCalls(0, () -> chat("blank-outcome").statusCode(500).body(containsString("returned a blank outcome")));
    }

    @Test
    void rollbackOnlyFailsClosed() {
        assertModelCalls(0, () -> chat("rollback-only").statusCode(500).body(containsString("was marked rollback only")));
    }

    @Test
    void outputFatal() {
        assertModelCalls(1, () -> chat("fatal-answer please").statusCode(500).body(containsString("Answer is fatal")));
    }

    @Test
    void outputRouteExceptionFailsClosed() {
        assertModelCalls(1, () -> chat("error-answer please").statusCode(500)
                .body(containsString("Guardrail route direct:route-guardrail-output failed"),
                        not(containsString("Echo:"))));
    }

    @Test
    void outputFailure() {
        assertModelCalls(1, () -> chat("reject-answer please").statusCode(500).body(containsString("Answer rejected")));
    }

    private static ValidatableResponse chat(String text) {
        return RestAssured.given().body(text).post("/route-guardrail/chat").then();
    }

    private static void assertModelCalls(int expected, Runnable call) {
        int before = modelCalls();
        call.run();
        assertEquals(expected, modelCalls() - before);
    }

    private static int modelCalls() {
        return Integer.parseInt(RestAssured.get("/route-guardrail/model-calls").then().statusCode(200).extract().asString());
    }
}
