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

import static org.hamcrest.Matchers.is;

@QuarkusTest
class AiGuardrailTest {

    @Test
    void inputPasses() {
        check("input", "support", "hello").body(is("success"));
    }

    @Test
    void inputRewrite() {
        check("input", "support", "my password is x").body(is("rewrite:my [removed] is x"));
    }

    @Test
    void inputFailure() {
        check("input", "support", "my ssn is 123-45-6789").body(is("failure:SSN is not allowed"));
    }

    @Test
    void noOutcomeIsFatal() {
        check("input", "support", "no-outcome").body(is("fatal:Guardrail 'no-ssn' returned no outcome"));
    }

    @Test
    void outputRewrite() {
        check("output", "support", "the secret is 42").body(is("rewrite:the [redacted] is 42"));
    }

    @Test
    void outputFailure() {
        check("output", "support", "reject this").body(is("failure:Answer rejected"));
    }

    @Test
    void unknownTagIsFatal() {
        check("input", "unknown", "hello").body(is("fatal:No ai-guardrail route is registered under tag 'unknown'"));
    }

    private static ValidatableResponse check(String type, String tags, String text) {
        return RestAssured.given()
                .contentType(ContentType.TEXT)
                .body(text)
                .post("/ai-guardrail/check/{type}/{tags}", type, tags)
                .then()
                .statusCode(200);
    }
}
