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

import java.util.Map;

import dev.langchain4j.guardrail.InputGuardrail;
import dev.langchain4j.guardrail.InputGuardrailRequest;
import dev.langchain4j.guardrail.InputGuardrailResult;
import org.apache.camel.ProducerTemplate;

/**
 * A LangChain4j input guardrail backed by a Camel route.
 */
public class RouteInputGuardrail implements InputGuardrail {
    private final ProducerTemplate template;
    private final String uri;

    public RouteInputGuardrail(ProducerTemplate template, String uri) {
        this.template = template;
        this.uri = uri;
    }

    @Override
    public InputGuardrailResult validate(InputGuardrailRequest request) {
        RouteGuardrailCall.Result result = RouteGuardrailCall.call(template, uri, request.userMessage().singleText(),
                Map.of(RouteGuardrailCall.TYPE, "input"));
        return switch (result.kind()) {
        case SUCCESS -> success();
        case REWRITE -> successWith(result.text());
        case FAILURE -> failure(result.text());
        case FATAL -> fatal(result.text(), result.cause());
        };
    }
}
