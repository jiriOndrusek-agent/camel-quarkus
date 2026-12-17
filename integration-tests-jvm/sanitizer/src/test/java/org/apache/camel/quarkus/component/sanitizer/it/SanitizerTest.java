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

import io.quarkus.test.junit.QuarkusTest;
import io.restassured.RestAssured;
import org.junit.jupiter.api.Test;

import static org.apache.camel.quarkus.component.sanitizer.it.SanitizerRoutes.CONTRACT_KEPT;
import static org.apache.camel.quarkus.component.sanitizer.it.SanitizerRoutes.THROWS_BEFORE_CALLBACK;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

/**
 * The sanitizer is switched on with {@code camel.sanitizer.enabled=true}: a step that keeps the AsyncProcessor
 * contract is not reported, a step that throws before calling its callback is.
 */
@QuarkusTest
class SanitizerTest {

    @Test
    void stepKeepingTheContractIsNotReported() {
        RestAssured.given().body("World").post("/sanitizer/route/" + CONTRACT_KEPT)
                .then().statusCode(200).body(equalTo("OK"));

        RestAssured.get("/sanitizer/violations")
                .then().statusCode(200).body(not(containsString(CONTRACT_KEPT)), not(equalTo("not installed")));
    }

    @Test
    void stepThrowingBeforeCallbackIsReported() {
        RestAssured.given().body("World").post("/sanitizer/route/" + THROWS_BEFORE_CALLBACK)
                .then().statusCode(200).body(equalTo(IllegalStateException.class.getName()));

        RestAssured.get("/sanitizer/violations")
                .then().statusCode(200)
                .body(containsString("THREW_BEFORE_CALLBACK|" + THROWS_BEFORE_CALLBACK + "|throwing-step|"
                        + SanitizerRoutes.ThrowsBeforeCallbackProcessor.class.getName()));
    }
}
