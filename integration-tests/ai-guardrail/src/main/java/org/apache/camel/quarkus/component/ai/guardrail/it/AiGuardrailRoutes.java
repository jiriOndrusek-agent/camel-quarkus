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

import org.apache.camel.builder.RouteBuilder;

import static org.apache.camel.component.ai.guardrail.AiGuardrailConstants.MESSAGE;
import static org.apache.camel.component.ai.guardrail.AiGuardrailConstants.OUTCOME;

public class AiGuardrailRoutes extends RouteBuilder {

    @Override
    public void configure() {
        // input: an SSN is rejected, a password is masked, anything else passes
        from("ai-guardrail:no-ssn?type=input&tags=support")
                .choice()
                .when(body().regex("(?s).*\\b\\d{3}-\\d{2}-\\d{4}\\b.*"))
                .setHeader(OUTCOME, constant("failure"))
                .setHeader(MESSAGE, constant("SSN is not allowed"))
                .when(body().contains("password"))
                .transform(body().regexReplaceAll("password", "[removed]"))
                .setHeader(OUTCOME, constant("rewrite"))
                .when(body().contains("no-outcome"))
                // sets no outcome: fatal, the route has no implicitSuccess
                .log("no outcome")
                .otherwise()
                .setHeader(OUTCOME, constant("success"))
                .end();

        // output: a secret in the answer is redacted, a rejected answer fails
        from("ai-guardrail:redact?type=output&tags=support")
                .choice()
                .when(body().contains("secret"))
                .transform(body().regexReplaceAll("secret", "[redacted]"))
                .setHeader(OUTCOME, constant("rewrite"))
                .when(body().contains("reject"))
                .setHeader(OUTCOME, constant("failure"))
                .setHeader(MESSAGE, constant("Answer rejected"))
                .otherwise()
                .setHeader(OUTCOME, constant("success"))
                .end();

        // for OllamaAiService: a forbidden prompt never reaches the model, the city in the answer is masked
        from("ai-guardrail:ollama-input?type=input&tags=ollama")
                .choice()
                .when(body().contains("forbidden"))
                .setHeader(OUTCOME, constant("failure"))
                .setHeader(MESSAGE, constant("Forbidden prompt"))
                .otherwise()
                .setHeader(OUTCOME, constant("success"))
                .end();

        from("ai-guardrail:ollama-output?type=output&tags=ollama")
                .choice()
                .when(body().regex("(?is).*paris.*"))
                .transform(body().regexReplaceAll("(?i)paris", "[city]"))
                .setHeader(OUTCOME, constant("rewrite"))
                .otherwise()
                .setHeader(OUTCOME, constant("success"))
                .end();
    }
}
