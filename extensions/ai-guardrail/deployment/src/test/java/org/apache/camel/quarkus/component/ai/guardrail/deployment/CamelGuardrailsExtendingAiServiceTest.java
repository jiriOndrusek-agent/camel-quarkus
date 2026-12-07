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
import org.apache.camel.quarkus.component.ai.guardrail.CamelGuardrails;
import org.apache.camel.quarkus.component.ai.guardrail.CamelInputGuardrail;
import org.apache.camel.quarkus.component.ai.guardrail.CamelOutputGuardrail;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * An AI service extending another inherits its guarded methods: they run the routes of the tag of the child.
 */
class CamelGuardrailsExtendingAiServiceTest {

    @RegisterExtension
    static final QuarkusExtensionTest TEST = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(Base.class, Assistant.class, GuardrailRoutes.class,
                    EchoModel.class));

    @Inject
    Assistant assistant;

    @Test
    void runsTheRoutesOfTheTagOfTheChild() {
        assertEquals("Echo: hi [in] [out]", assistant.chat("hi"));
    }

    @RegisterAiService(chatLanguageModelSupplier = EchoModel.class, chatMemoryProviderSupplier = RegisterAiService.NoChatMemoryProviderSupplier.class)
    @CamelGuardrails("no-routes")
    @InputGuardrails(CamelInputGuardrail.class)
    @OutputGuardrails(CamelOutputGuardrail.class)
    public interface Base {
        String chat(String question);
    }

    @ApplicationScoped
    @RegisterAiService(chatLanguageModelSupplier = EchoModel.class, chatMemoryProviderSupplier = RegisterAiService.NoChatMemoryProviderSupplier.class)
    @CamelGuardrails("support")
    public interface Assistant extends Base {
    }
}
