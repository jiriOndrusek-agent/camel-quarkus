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
package org.apache.camel.quarkus.component.protobuf.schema.it;

import java.util.HexFormat;

import io.quarkus.test.junit.QuarkusTest;
import io.restassured.RestAssured;
import io.restassured.http.ContentType;
import org.junit.jupiter.api.Test;

import static org.hamcrest.Matchers.equalTo;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Marshals and unmarshals an Order with the {@code order.proto} schema from the classpath, which imports the
 * well-known type google/protobuf/timestamp.proto.
 */
@QuarkusTest
class ProtobufSchemaTest {

    private static final String ORDER_JSON = "{\"id\":\"A1\",\"quantity\":3,\"created\":\"2023-11-14T22:13:20Z\"}";
    /** ORDER_JSON in the protobuf wire format: id = 1, quantity = 2, created = 3 (seconds 1700000000). */
    private static final String ORDER_PROTOBUF_HEX = "0a02413110031a060880e2cfaa06";

    @Test
    void jsonOrderIsMarshalledToProtobufWireFormat() {
        byte[] protobuf = RestAssured.given()
                .contentType(ContentType.JSON)
                .body(ORDER_JSON)
                .post("/protobuf-schema/json-to-protobuf")
                .then()
                .statusCode(200)
                .extract().asByteArray();

        assertEquals(ORDER_PROTOBUF_HEX, HexFormat.of().formatHex(protobuf));
    }

    @Test
    void protobufOrderIsUnmarshalledToJson() {
        RestAssured.given()
                .contentType(ContentType.BINARY)
                .body(HexFormat.of().parseHex(ORDER_PROTOBUF_HEX))
                .post("/protobuf-schema/protobuf-to-json")
                .then()
                .statusCode(200)
                .body("id", equalTo("A1"),
                        "quantity", equalTo(3),
                        "created", equalTo("2023-11-14T22:13:20Z"));
    }
}
