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

import java.util.HashMap;
import java.util.Map;

import dev.langchain4j.data.message.UserMessage;
import dev.langchain4j.guardrail.OutputGuardrail;
import dev.langchain4j.guardrail.OutputGuardrailRequest;
import dev.langchain4j.guardrail.OutputGuardrailResult;
import org.apache.camel.ProducerTemplate;

/**
 * A LangChain4j output guardrail backed by a Camel route.
 */
public class RouteOutputGuardrail implements OutputGuardrail {
    private final ProducerTemplate template;
    private final String uri;

    public RouteOutputGuardrail(ProducerTemplate template, String uri) {
        this.template = template;
        this.uri = uri;
    }

    @Override
    public OutputGuardrailResult validate(OutputGuardrailRequest request) {
        Map<String, Object> properties = new HashMap<>();
        properties.put(RouteGuardrailCall.TYPE, "output");
        request.chatRequest().messages().stream()
                .filter(UserMessage.class::isInstance)
                .reduce((first, second) -> second)
                .ifPresent(m -> properties.put(RouteGuardrailCall.USER_MESSAGE, ((UserMessage) m).singleText()));
        RouteGuardrailCall.Result result = RouteGuardrailCall.call(template, uri,
                request.responseFromLLM().aiMessage().text(), properties);
        return switch (result.kind()) {
        case SUCCESS -> success();
        case REWRITE -> successWith(result.text());
        case FAILURE -> failure(result.text());
        case FATAL -> fatal(result.text(), result.cause());
        };
    }
}
