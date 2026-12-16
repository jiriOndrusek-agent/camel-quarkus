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
package org.apache.camel.quarkus.component.azure.iothub.it;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.restassured.http.ContentType;
import io.smallrye.certs.Format;
import io.smallrye.certs.junit5.Certificate;
import org.apache.camel.quarkus.test.support.certificate.TestCertificates;
import org.junit.jupiter.api.Test;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Sends telemetry and twin reported properties to a fake IoT Hub (see {@link AzureIothubTestResource}) over MQTT on
 * secure websockets.
 */
@TestCertificates(certificates = {
        @Certificate(name = AzureIothubTestResource.CERTIFICATE, formats = { Format.PEM,
                Format.PKCS12 }, password = AzureIothubTestResource.TRUST_STORE_PASSWORD)
}, docker = true)
@QuarkusTest
// Mosquitto needs the certificates of @TestCertificates, and the trust store is set JVM-wide, so the resource must start
// only for this class in azure-grouped
@QuarkusTestResource(value = AzureIothubTestResource.class, restrictToAnnotatedClass = true)
class AzureIothubTest {

    @Test
    void telemetryIsSent() {
        String payload = "{\"temperature\":21.5,\"id\":\"" + UUID.randomUUID() + "\"}";

        given().contentType(ContentType.TEXT).body(payload)
                .post("/azure-iothub/telemetry")
                .then().statusCode(204);

        await().atMost(30, TimeUnit.SECONDS).until(
                () -> received("/azure-iothub/received/telemetry"),
                telemetry -> telemetry.contains(payload));
    }

    @Test
    void twinReportedPropertiesAreUpdated() {
        String firmware = "1.0." + UUID.randomUUID();

        given().contentType(ContentType.JSON).body(Map.of("firmware", firmware, "interval", 30))
                .post("/azure-iothub/twin")
                .then().statusCode(204);

        List<String> patches = await().atMost(30, TimeUnit.SECONDS).until(
                () -> received("/azure-iothub/received/twin"),
                received -> received.stream().anyMatch(patch -> patch.contains(firmware)));
        assertThat(patches.stream().filter(patch -> patch.contains(firmware)).findFirst().get())
                .contains("\"interval\":30");
    }

    private static List<String> received(String path) {
        return given().get(path).then().statusCode(200).extract().jsonPath().getList("$", String.class);
    }
}
