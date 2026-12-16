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
package org.apache.camel.quarkus.component.aws.parameter.store.it;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.MediaType;
import org.apache.camel.CamelContext;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.component.aws.parameterstore.ParameterStoreConstants;
import org.apache.camel.component.aws.parameterstore.ParameterStoreOperations;
import org.apache.camel.quarkus.test.support.aws2.BaseAws2Resource;
import software.amazon.awssdk.services.ssm.model.GetParameterHistoryResponse;
import software.amazon.awssdk.services.ssm.model.GetParametersByPathResponse;
import software.amazon.awssdk.services.ssm.model.Parameter;
import software.amazon.awssdk.services.ssm.model.ParameterHistory;
import software.amazon.awssdk.services.ssm.model.PutParameterResponse;

/**
 * Calls the {@code aws-parameter-store} producer operations and the {@code aws-parameterstore:} properties function.
 */
@Path("/aws-parameter-store")
@ApplicationScoped
public class AwsParameterStoreResource extends BaseAws2Resource {

    @Inject
    ProducerTemplate producerTemplate;

    @Inject
    CamelContext camelContext;

    public AwsParameterStoreResource() {
        super("ssm", "camel.component.aws-parameter-store");
    }

    /** Puts (or overwrites) a {@code String} parameter and returns its new version. */
    @Path("/parameter")
    @POST
    @Consumes(MediaType.TEXT_PLAIN)
    @Produces(MediaType.TEXT_PLAIN)
    public long putParameter(@QueryParam("name") String name, String value) {
        Map<String, Object> headers = new HashMap<>();
        headers.put(ParameterStoreConstants.PARAMETER_NAME, name);
        headers.put(ParameterStoreConstants.PARAMETER_VALUE, value);
        headers.put(ParameterStoreConstants.PARAMETER_TYPE, "String");
        headers.put(ParameterStoreConstants.OVERWRITE, true);
        return producerTemplate.requestBodyAndHeaders(componentUri(ParameterStoreOperations.putParameter), null, headers,
                PutParameterResponse.class).version();
    }

    @Path("/parameter")
    @GET
    @Produces(MediaType.TEXT_PLAIN)
    public String getParameter(@QueryParam("name") String name) {
        return producerTemplate.requestBodyAndHeader(componentUri(ParameterStoreOperations.getParameter), null,
                ParameterStoreConstants.PARAMETER_NAME, name, String.class);
    }

    @Path("/parameter")
    @DELETE
    public void deleteParameter(@QueryParam("name") String name) {
        producerTemplate.requestBodyAndHeader(componentUri(ParameterStoreOperations.deleteParameter), null,
                ParameterStoreConstants.PARAMETER_NAME, name);
    }

    /** Returns the names of all parameters under the given path. */
    @Path("/parameters-by-path")
    @GET
    @Produces(MediaType.APPLICATION_JSON)
    public List<String> getParametersByPath(@QueryParam("path") String path) {
        Map<String, Object> headers = new HashMap<>();
        headers.put(ParameterStoreConstants.PARAMETER_PATH, path);
        headers.put(ParameterStoreConstants.RECURSIVE, true);
        return producerTemplate.requestBodyAndHeaders(componentUri(ParameterStoreOperations.getParametersByPath), null,
                headers, GetParametersByPathResponse.class)
                .parameters().stream().map(Parameter::name).toList();
    }

    /** Returns all historical values of the given parameter, oldest first. */
    @Path("/history")
    @GET
    @Produces(MediaType.APPLICATION_JSON)
    public List<String> getParameterHistory(@QueryParam("name") String name) {
        return producerTemplate.requestBodyAndHeader(componentUri(ParameterStoreOperations.getParameterHistory), null,
                ParameterStoreConstants.PARAMETER_NAME, name, GetParameterHistoryResponse.class)
                .parameters().stream().map(ParameterHistory::value).toList();
    }

    /** Resolves {@code {{aws-parameterstore:name}}} through the Camel properties function. */
    @Path("/placeholder")
    @GET
    @Produces(MediaType.TEXT_PLAIN)
    public String resolvePlaceholder(@QueryParam("name") String name) {
        return camelContext.resolvePropertyPlaceholders("{{aws-parameterstore:" + name + "}}");
    }

    private String componentUri(ParameterStoreOperations operation) {
        return "aws-parameter-store:cq-test?operation=" + operation.name()
                + "&useDefaultCredentialsProvider=" + isUseDefaultCredentials();
    }
}
