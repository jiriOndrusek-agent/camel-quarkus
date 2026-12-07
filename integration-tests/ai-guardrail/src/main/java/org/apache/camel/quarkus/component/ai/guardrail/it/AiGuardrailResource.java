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

import java.util.Arrays;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import org.apache.camel.CamelContext;
import org.apache.camel.component.ai.guardrail.AiGuardrailExecutor;
import org.apache.camel.component.ai.guardrail.AiGuardrailRequest;
import org.apache.camel.component.ai.guardrail.AiGuardrailResult;
import org.apache.camel.component.ai.guardrail.AiGuardrailType;

/**
 * REST endpoints for the tests. {@code /run-routes} runs the guardrail routes directly, without an AI service.
 */
@Path("/ai-guardrail")
@ApplicationScoped
public class AiGuardrailResource {

    @Inject
    CamelContext camelContext;

    /**
     * Runs the guardrail routes of the type ({@code input} or {@code output}) and tags on the text, as an AI framework
     * adapter does. Returns {@code <outcome>} or {@code <outcome>:<rewritten text or message>}.
     */
    @Path("/run-routes/{type}/{tags}")
    @POST
    @Consumes(MediaType.TEXT_PLAIN)
    @Produces(MediaType.TEXT_PLAIN)
    public String runRoutes(@PathParam("type") String type, @PathParam("tags") String tags, String text) {
        AiGuardrailResult result = AiGuardrailExecutor.execute(camelContext, Arrays.asList(tags.split(",")),
                AiGuardrailType.valueOf(type), new AiGuardrailRequest(text, null, null, null));
        return switch (result) {
        case AiGuardrailResult.Success success -> "success";
        case AiGuardrailResult.Rewrite rewrite -> "rewrite:" + rewrite.text();
        case AiGuardrailResult.Failure failure -> "failure:" + failure.message();
        case AiGuardrailResult.Fatal fatal -> "fatal:" + fatal.message();
        };
    }
}
