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
package org.apache.camel.quarkus.component.ai.guardrail.it;

import io.quarkus.test.junit.QuarkusTest;
import io.restassured.RestAssured;
import io.restassured.http.ContentType;
import io.restassured.response.ValidatableResponse;
import org.junit.jupiter.api.Test;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@code @CamelGuardrails} AI services with the guardrail routes of {@link AiGuardrailRoutes} and a fake model.
 */
@QuarkusTest
class AiGuardrailAiServiceTest {

    @Test
    void passes() {
        assertModelCalls(1, () -> chat("support", "hello").statusCode(200).body(is("Echo: hello")));
    }

    @Test
    void inputRewrite() {
        assertModelCalls(1, () -> chat("support", "my password is x").statusCode(200).body(is("Echo: my [removed] is x")));
    }

    @Test
    void inputReject() {
        assertModelCalls(0, () -> chat("support", "my ssn is 123-45-6789").statusCode(400)
                .body(containsString("SSN is not allowed")));
    }

    @Test
    void outputRewrite() {
        assertModelCalls(1, () -> chat("support", "tell the secret").statusCode(200).body(is("Echo: tell the [redacted]")));
    }

    @Test
    void outputReject() {
        assertModelCalls(1, () -> chat("support", "reject me").statusCode(400).body(containsString("Answer rejected")));
    }

    @Test
    void tagWithoutRoutesFailsClosed() {
        assertModelCalls(0, () -> chat("no-routes", "hello").statusCode(400)
                .body(containsString("No ai-guardrail route is registered under tag 'no-routes'")));
    }

    @Test
    void inheritedGuardedMethodRunsTheRoutesOfTheTagOfTheAiService() {
        assertModelCalls(1, () -> chat("inheriting", "password secret").statusCode(200)
                .body(is("Echo: [removed] [redacted]")));
    }

    private static ValidatableResponse chat(String assistant, String question) {
        return RestAssured.given()
                .contentType(ContentType.TEXT)
                .body(question)
                .post("/ai-guardrail/assistant/{name}", assistant)
                .then();
    }

    private static void assertModelCalls(int expected, Runnable call) {
        int before = modelCalls();
        call.run();
        assertEquals(expected, modelCalls() - before, "model calls");
    }

    private static int modelCalls() {
        return Integer.parseInt(RestAssured.get("/ai-guardrail/model-calls").then().statusCode(200).extract().asString());
    }
}
