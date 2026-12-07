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
package org.apache.camel.quarkus.component.ai.guardrail.deployment;

import dev.langchain4j.service.guardrail.InputGuardrails;
import dev.langchain4j.service.guardrail.OutputGuardrails;
import io.quarkiverse.langchain4j.RegisterAiService;
import io.quarkus.test.QuarkusExtensionTest;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.quarkus.component.ai.guardrail.CamelGuardrails;
import org.apache.camel.quarkus.component.ai.guardrail.CamelInputGuardrail;
import org.apache.camel.quarkus.component.ai.guardrail.CamelOutputGuardrail;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.apache.camel.component.ai.guardrail.AiGuardrailConstants.OUTCOME;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A valid {@code @CamelGuardrails} tag: the input and output routes of the tag run, those of other tags do not.
 */
class CamelGuardrailsOnAiServiceTest {

    @RegisterExtension
    static final QuarkusExtensionTest TEST = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(Assistant.class, Routes.class, EchoModel.class));

    @Inject
    Assistant assistant;

    @Test
    void runsTheRoutesOfTheTag() {
        assertEquals("Echo: hi [in] [out]", assistant.chat("hi"));
    }

    @ApplicationScoped
    @RegisterAiService(chatLanguageModelSupplier = EchoModel.class, chatMemoryProviderSupplier = RegisterAiService.NoChatMemoryProviderSupplier.class)
    @CamelGuardrails("support")
    @InputGuardrails(CamelInputGuardrail.class)
    @OutputGuardrails(CamelOutputGuardrail.class)
    public interface Assistant {
        String chat(String question);
    }

    public static class Routes extends RouteBuilder {
        @Override
        public void configure() {
            from("ai-guardrail:in?type=input&tags=support")
                    .transform(body().append(" [in]"))
                    .setHeader(OUTCOME, constant("rewrite"));
            from("ai-guardrail:out?type=output&tags=support")
                    .transform(body().append(" [out]"))
                    .setHeader(OUTCOME, constant("rewrite"));
            // another tag: must not run
            from("ai-guardrail:other?type=input&tags=other")
                    .transform(body().append(" [other]"))
                    .setHeader(OUTCOME, constant("rewrite"));
        }
    }
}
