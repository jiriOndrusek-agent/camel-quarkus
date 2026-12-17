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

import java.util.stream.Collectors;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import org.apache.camel.CamelContext;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.sanitizer.Sanitizer;

@Path("/sanitizer")
@ApplicationScoped
public class SanitizerResource {

    @Inject
    CamelContext context;

    @Inject
    ProducerTemplate producerTemplate;

    /** Sends the body to the route and returns the result, or the class of the exception the exchange failed with. */
    @Path("/route/{routeId}")
    @POST
    @Produces(MediaType.TEXT_PLAIN)
    public String send(@PathParam("routeId") String routeId, String body) {
        return producerTemplate.send("direct:" + routeId, e -> e.getMessage().setBody(body))
                .getException() instanceof Exception ex
                        ? ex.getClass().getName()
                        : "OK";
    }

    /** The violations reported so far, one per line: {@code kind|routeId|stepId|processor}. */
    @Path("/violations")
    @GET
    @Produces(MediaType.TEXT_PLAIN)
    public String violations() {
        Sanitizer sanitizer = Sanitizer.get(context);
        if (sanitizer == null) {
            return "not installed";
        }
        return sanitizer.getViolations().stream()
                .map(v -> v.getKind() + "|" + v.getRouteId() + "|" + v.getStepId() + "|" + v.getProcessor())
                .collect(Collectors.joining("\n"));
    }
}
