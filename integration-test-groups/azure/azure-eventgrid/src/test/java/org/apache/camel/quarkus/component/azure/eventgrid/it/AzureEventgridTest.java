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
package org.apache.camel.quarkus.component.azure.eventgrid.it;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.restassured.http.ContentType;
import org.apache.camel.quarkus.test.EnabledIf;
import org.apache.camel.quarkus.test.mock.backend.MockBackendEnabled;
import org.apache.camel.quarkus.test.support.azure.AzureEventGridTestResource;
import org.junit.jupiter.api.Test;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Publishes events to an Event Grid topic of Floci AZ, which delivers them to the webhook of the application.
 */
@QuarkusTest
// the trust store of Floci AZ is set JVM-wide, so the resource must not be active for the other tests of azure-grouped
@QuarkusTestResource(value = AzureEventGridTestResource.class, restrictToAnnotatedClass = true)
// a remote topic cannot deliver the events to the local webhook
@EnabledIf(MockBackendEnabled.class)
class AzureEventgridTest {

    @Test
    void eventWithHeadersIsDelivered() {
        String subject = "/orders/" + UUID.randomUUID();
        String time = "2026-11-05T10:15:30Z";

        given().contentType(ContentType.JSON)
                .queryParam("type", "Camel.Order.Created")
                .queryParam("subject", subject)
                .queryParam("id", "order-1")
                .queryParam("time", time)
                .body(Map.of("item", "Camel", "quantity", 3))
                .post("/azure-eventgrid/event")
                .then()
                .statusCode(204);

        Map<String, Object> event = receivedEvents(subject, 1).get(0);
        assertThat(event)
                .containsEntry("id", "order-1")
                .containsEntry("type", "Camel.Order.Created")
                .containsEntry("specversion", "1.0")
                .containsEntry("data", Map.of("item", "Camel", "quantity", 3));
        assertThat(OffsetDateTime.parse((String) event.get("time"))).isEqualTo(OffsetDateTime.parse(time));
    }

    @Test
    void listIsDeliveredAsOneEventPerElement() {
        String subject = "/batches/" + UUID.randomUUID();

        given().contentType(ContentType.TEXT)
                .queryParam("subject", subject)
                .body("first\nsecond")
                .post("/azure-eventgrid/events")
                .then()
                .statusCode(204);

        assertThat(receivedEvents(subject, 2))
                .extracting(event -> event.get("data"))
                .containsExactlyInAnyOrder("first", "second");
    }

    private static List<Map<String, Object>> receivedEvents(String subject, int count) {
        return await().atMost(30, TimeUnit.SECONDS).until(
                () -> given().queryParam("subject", subject).get("/azure-eventgrid/received")
                        .then().statusCode(200).extract().jsonPath().<Map<String, Object>> getList("$"),
                events -> events.size() == count);
    }
}
