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

import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.model.dataformat.ProtobufDataFormat;

/**
 * Reads and writes an Order as a DynamicMessage, with the schema given as {@code classpath:order.proto}.
 */
public class ProtobufSchemaRoutes extends RouteBuilder {

    static final String JSON_TO_PROTOBUF = "direct:jsonToProtobuf";
    static final String PROTOBUF_TO_JSON = "direct:protobufToJson";

    @Override
    public void configure() {
        from(JSON_TO_PROTOBUF)
                .unmarshal(order("json"))
                .marshal(order("native"));

        from(PROTOBUF_TO_JSON)
                .unmarshal(order("native"))
                .marshal(order("json"));
    }

    private static ProtobufDataFormat order(String contentTypeFormat) {
        return new ProtobufDataFormat.Builder()
                .schema("classpath:order.proto")
                .messageName("shop.Order")
                .contentTypeFormat(contentTypeFormat)
                .end();
    }
}
