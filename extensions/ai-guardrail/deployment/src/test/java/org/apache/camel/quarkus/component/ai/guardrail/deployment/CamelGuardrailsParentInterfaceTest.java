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
import org.apache.camel.quarkus.component.ai.guardrail.CamelGuardrails;
import org.apache.camel.quarkus.component.ai.guardrail.CamelInputGuardrail;
import org.apache.camel.quarkus.component.ai.guardrail.CamelOutputGuardrail;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.junit.jupiter.api.Assertions.fail;

/**
 * A method of a parent interface without guardrails fails the build: Quarkus LangChain4j would run it without the
 * class-level guardrails of the AI service.
 */
class CamelGuardrailsParentInterfaceTest {

    @RegisterExtension
    static final QuarkusExtensionTest TEST = new QuarkusExtensionTest()
            .withApplicationRoot(jar -> jar.addClasses(Chat.class, Assistant.class, EchoModel.class))
            .assertException(BuildFailure.contains("Method chat of " + Chat.class.getName()
                    + " runs without the @InputGuardrails of the AI service " + Assistant.class.getName()));

    @Test
    void buildFails() {
        fail("The build must fail");
    }

    public interface Chat {
        String chat(String question);
    }

    @RegisterAiService(chatLanguageModelSupplier = EchoModel.class)
    @CamelGuardrails("support")
    @InputGuardrails(CamelInputGuardrail.class)
    @OutputGuardrails(CamelOutputGuardrail.class)
    public interface Assistant extends Chat {
    }
}
