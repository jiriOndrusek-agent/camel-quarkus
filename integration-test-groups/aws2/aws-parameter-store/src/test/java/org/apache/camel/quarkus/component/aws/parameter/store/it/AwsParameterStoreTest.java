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
package org.apache.camel.quarkus.component.aws.parameter.store.it;

import java.util.Locale;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import org.apache.camel.quarkus.test.support.aws2.Aws2Client;
import org.apache.camel.quarkus.test.support.aws2.Aws2TestResource;
import org.apache.camel.quarkus.test.support.aws2.BaseAWs2TestSupport;
import org.apache.camel.quarkus.test.support.aws2.Service;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.ssm.SsmClient;
import software.amazon.awssdk.services.ssm.model.GetParameterRequest;
import software.amazon.awssdk.services.ssm.model.GetParametersByPathRequest;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.is;

/**
 * Runs the {@code aws-parameter-store} producer and properties function against Floci (or a real AWS account).
 */
@QuarkusTest
@QuarkusTestResource(Aws2TestResource.class)
class AwsParameterStoreTest extends BaseAWs2TestSupport {

    @Aws2Client(Service.SSM)
    SsmClient client;

    AwsParameterStoreTest() {
        super("/aws-parameter-store");
    }

    @Test
    void putOverwriteGetHistoryAndDelete() {
        final String path = randomPath();
        final String name = path + "/greeting";
        try {
            putParameter(name, "hello").body(is("1"));
            putParameter(name, "hello again").body(is("2"));

            given().queryParam("name", name).get("/aws-parameter-store/parameter")
                    .then().statusCode(200).body(is("hello again"));

            given().queryParam("name", name).get("/aws-parameter-store/history")
                    .then().statusCode(200).body("$", contains("hello", "hello again"));

            // cross-check via the AWS SDK
            assertThat(client.getParameter(GetParameterRequest.builder().name(name).build()).parameter().value())
                    .isEqualTo("hello again");
        } finally {
            given().queryParam("name", name).delete("/aws-parameter-store/parameter");
        }
        assertThat(client.getParametersByPath(GetParametersByPathRequest.builder().path(path).build()).parameters())
                .isEmpty();
    }

    @Test
    void getParametersByPath() {
        final String path = randomPath();
        try {
            putParameter(path + "/a", "1");
            putParameter(path + "/nested/b", "2");

            given().queryParam("path", path).get("/aws-parameter-store/parameters-by-path")
                    .then().statusCode(200).body("$", containsInAnyOrder(path + "/a", path + "/nested/b"));
        } finally {
            given().queryParam("name", path + "/a").delete("/aws-parameter-store/parameter");
            given().queryParam("name", path + "/nested/b").delete("/aws-parameter-store/parameter");
        }
    }

    @Test
    void propertiesFunctionResolvesParameter() {
        final String name = randomPath() + "/db-password";
        try {
            putParameter(name, "s3cr3t");

            given().queryParam("name", name).get("/aws-parameter-store/placeholder")
                    .then().statusCode(200).body(is("s3cr3t"));
        } finally {
            given().queryParam("name", name).delete("/aws-parameter-store/parameter");
        }
    }

    @Override
    public void testMethodForDefaultCredentialsProvider() {
        given().queryParam("path", randomPath()).get("/aws-parameter-store/parameters-by-path")
                .then().statusCode(200);
    }

    private static io.restassured.response.ValidatableResponse putParameter(String name, String value) {
        return given().contentType("text/plain").queryParam("name", name).body(value)
                .post("/aws-parameter-store/parameter")
                .then().statusCode(200);
    }

    private static String randomPath() {
        return "/cq-test/" + RandomStringUtils.secure().nextAlphanumeric(16).toLowerCase(Locale.ROOT);
    }
}
