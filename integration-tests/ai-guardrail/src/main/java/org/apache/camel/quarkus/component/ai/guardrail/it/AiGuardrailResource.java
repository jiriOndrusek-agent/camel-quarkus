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

import dev.langchain4j.guardrail.GuardrailException;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.apache.camel.CamelContext;
import org.apache.camel.component.ai.guardrail.AiGuardrailExecutor;
import org.apache.camel.component.ai.guardrail.AiGuardrailRequest;
import org.apache.camel.component.ai.guardrail.AiGuardrailResult;
import org.apache.camel.component.ai.guardrail.AiGuardrailType;

@Path("/ai-guardrail")
@ApplicationScoped
public class AiGuardrailResource {

    @Inject
    CamelContext camelContext;

    @Inject
    SupportAiService supportAiService;

    @Inject
    NoRoutesAiService noRoutesAiService;

    @Inject
    InheritingMethodGuardedAiService inheritingMethodGuardedAiService;

    @Inject
    OllamaAiService ollamaAiService;

    /**
     * Runs the guardrail routes of the tags, as an AI framework adapter does, and returns the result as
     * {@code <kind>:<text>}.
     */
    @Path("/check/{type}/{tags}")
    @POST
    @Consumes(MediaType.TEXT_PLAIN)
    @Produces(MediaType.TEXT_PLAIN)
    public String check(@PathParam("type") String type, @PathParam("tags") String tags, String text) {
        AiGuardrailResult result = AiGuardrailExecutor.execute(camelContext, Arrays.asList(tags.split(",")),
                AiGuardrailType.valueOf(type), new AiGuardrailRequest(text, null, null, null));
        return switch (result) {
        case AiGuardrailResult.Success success -> "success";
        case AiGuardrailResult.Rewrite rewrite -> "rewrite:" + rewrite.text();
        case AiGuardrailResult.Failure failure -> "failure:" + failure.message();
        case AiGuardrailResult.Fatal fatal -> "fatal:" + fatal.message();
        };
    }

    /**
     * Calls a {@code @CamelGuardrails} AI service. A guardrail rejection is a 400 with its message.
     */
    @Path("/assistant/{name}")
    @POST
    @Consumes(MediaType.TEXT_PLAIN)
    @Produces(MediaType.TEXT_PLAIN)
    public Response assistant(@PathParam("name") String name, String question) {
        try {
            String answer = switch (name) {
            case "no-routes" -> noRoutesAiService.chat(question);
            case "inheriting" -> inheritingMethodGuardedAiService.chat(question);
            case "ollama" -> ollamaAiService.chat(question);
            default -> supportAiService.chat(question);
            };
            return Response.ok(answer).build();
        } catch (GuardrailException e) {
            return Response.status(Response.Status.BAD_REQUEST).entity(e.getMessage()).build();
        }
    }

    @Path("/model-calls")
    @GET
    @Produces(MediaType.TEXT_PLAIN)
    public int modelCalls() {
        return EchoChatModel.CALLS.get();
    }
}
