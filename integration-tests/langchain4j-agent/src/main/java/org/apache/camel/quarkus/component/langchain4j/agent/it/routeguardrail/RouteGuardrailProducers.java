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
package org.apache.camel.quarkus.component.langchain4j.agent.it.routeguardrail;

import io.smallrye.common.annotation.Identifier;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.component.langchain4j.agent.api.Agent;
import org.apache.camel.component.langchain4j.agent.api.AgentConfiguration;
import org.apache.camel.component.langchain4j.agent.api.AgentWithoutMemory;

@ApplicationScoped
public class RouteGuardrailProducers {

    @Produces
    @Singleton
    @Identifier("scriptedChatModel")
    ScriptedChatModel scriptedChatModel() {
        return new ScriptedChatModel();
    }

    @Produces
    @Identifier("agentWithRouteGuardrails")
    Agent agentWithRouteGuardrails(@Identifier("scriptedChatModel") ScriptedChatModel chatModel, ProducerTemplate template) {
        return new AgentWithoutMemory(new AgentConfiguration()
                .withChatModel(chatModel)
                .withAiServicesCustomizer(builder -> builder
                        .inputGuardrails(new RouteInputGuardrail(template, "direct:route-guardrail-input"))
                        .outputGuardrails(new RouteOutputGuardrail(template, "direct:route-guardrail-output"))));
    }
}
