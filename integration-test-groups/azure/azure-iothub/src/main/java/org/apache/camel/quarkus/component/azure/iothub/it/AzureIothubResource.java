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

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import org.apache.camel.ProducerTemplate;

/**
 * Sends telemetry and twin reported properties with the {@code azure-iothub} producer, and returns what
 * {@link FakeIotHub} received.
 */
@Path("/azure-iothub")
@ApplicationScoped
public class AzureIothubResource {

    static final String DEVICE_URI = "azure-iothub:{{azure.iothub.device.id}}"
            + "?connectionString=RAW({{azure.iothub.connection.string}})&protocol=MQTT_WS";

    @Inject
    ProducerTemplate producerTemplate;

    @Inject
    FakeIotHub fakeIotHub;

    @Path("/telemetry")
    @POST
    @Consumes(MediaType.TEXT_PLAIN)
    public void sendTelemetry(String payload) {
        producerTemplate.sendBody(DEVICE_URI, payload);
    }

    @Path("/twin")
    @POST
    @Consumes(MediaType.APPLICATION_JSON)
    public void updateTwin(Map<String, Object> reportedProperties) {
        producerTemplate.sendBody(DEVICE_URI + "&deliveryMode=TWIN", reportedProperties);
    }

    @Path("/received/telemetry")
    @GET
    @Produces(MediaType.APPLICATION_JSON)
    public List<String> receivedTelemetry() {
        return fakeIotHub.telemetry();
    }

    @Path("/received/twin")
    @GET
    @Produces(MediaType.APPLICATION_JSON)
    public List<String> receivedReportedProperties() {
        return fakeIotHub.reportedPatches();
    }
}
