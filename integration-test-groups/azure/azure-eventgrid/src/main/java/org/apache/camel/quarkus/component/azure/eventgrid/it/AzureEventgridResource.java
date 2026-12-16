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
import java.util.concurrent.CopyOnWriteArrayList;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.HeaderParam;
import jakarta.ws.rs.OPTIONS;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.component.azure.eventgrid.EventGridConstants;

/**
 * Publishes events with the {@code azure-eventgrid} producer, and receives them back as the webhook subscribed to the
 * topic (see {@code AzureEventGridTestResource}).
 */
@Path("/azure-eventgrid")
@ApplicationScoped
public class AzureEventgridResource {

    static final String TOPIC_URI = "azure-eventgrid:{{azure.eventgrid.topic.endpoint}}"
            + "?accessKey=RAW({{azure.eventgrid.access.key}})";

    private final List<Map<String, Object>> receivedEvents = new CopyOnWriteArrayList<>();

    @Inject
    ProducerTemplate producerTemplate;

    /** Publishes the JSON object in the body as the data of one event. */
    @Path("/event")
    @POST
    @Consumes(MediaType.APPLICATION_JSON)
    public void publishEvent(
            Map<String, Object> data,
            @QueryParam("type") String type,
            @QueryParam("subject") String subject,
            @QueryParam("id") String id,
            @QueryParam("time") String time) {
        producerTemplate.requestBodyAndHeaders(TOPIC_URI, data, Map.of(
                EventGridConstants.EVENT_TYPE, type,
                EventGridConstants.SUBJECT, subject,
                EventGridConstants.ID, id,
                EventGridConstants.EVENT_TIME, OffsetDateTime.parse(time)));
    }

    /** Publishes each text line of the body as the data of a separate event, in one batch. */
    @Path("/events")
    @POST
    @Consumes(MediaType.TEXT_PLAIN)
    public void publishEvents(String lines, @QueryParam("subject") String subject) {
        producerTemplate.requestBodyAndHeader(TOPIC_URI, List.of(lines.split("\n")), EventGridConstants.SUBJECT, subject);
    }

    /** The validation handshake of a webhook subscription in the CloudEvents schema. */
    @Path("/webhook")
    @OPTIONS
    public Response validateWebhook(@HeaderParam("WebHook-Request-Origin") String origin) {
        return Response.ok().header("WebHook-Allowed-Origin", origin).build();
    }

    @Path("/webhook")
    @POST
    @Consumes(MediaType.WILDCARD)
    public void receiveEvents(List<Map<String, Object>> events) {
        receivedEvents.addAll(events);
    }

    /** The events received by the webhook with the given subject. */
    @Path("/received")
    @GET
    @Produces(MediaType.APPLICATION_JSON)
    public List<Map<String, Object>> receivedEvents(@QueryParam("subject") String subject) {
        return receivedEvents.stream().filter(event -> subject.equals(event.get("subject"))).toList();
    }
}
