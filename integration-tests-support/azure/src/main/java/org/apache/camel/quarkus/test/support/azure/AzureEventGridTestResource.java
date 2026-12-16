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
package org.apache.camel.quarkus.test.support.azure;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;
import org.apache.camel.quarkus.test.TrustStoreResource;
import org.apache.camel.quarkus.test.mock.backend.MockBackendUtils;
import org.eclipse.microprofile.config.ConfigProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.containers.wait.strategy.Wait;

/**
 * Starts Floci AZ with an Event Grid topic in the CloudEvents 1.0 schema, and subscribes a webhook of the application
 * under test to it. The Event Grid SDK sends the access key only over HTTPS, so Floci AZ serves HTTPS with a
 * certificate signed by its own certificate authority, which is added to a copy of the default JVM trust store set as
 * {@code javax.net.ssl.trustStore}.
 * <p>
 * The webhook is {@code http://host.testcontainers.internal:<quarkus.http.test-port>} + the path in the
 * {@code azure.eventgrid.webhook.path} config property.
 */
public class AzureEventGridTestResource implements QuarkusTestResourceLifecycleManager {
    private static final Logger LOG = LoggerFactory.getLogger(AzureEventGridTestResource.class);
    private static final int PORT = 4577;
    private static final String API_VERSION = "?api-version=2025-02-15";
    private static final String TOPIC_NAME = "cq-topic";
    private static final String TOPIC_ID = "/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/camel-quarkus"
            + "/providers/Microsoft.EventGrid/topics/" + TOPIC_NAME;

    // created before the trust store system properties are set, so it keeps the default trust store
    private final HttpClient client = HttpClient.newHttpClient();
    private final Map<String, String> previousSslProperties = new HashMap<>();
    private GenericContainer<?> container;
    private Path trustStore;

    @Override
    public Map<String, String> start() {
        if (!MockBackendUtils.startMockBackend(false)) {
            MockBackendUtils.logRealBackendUsed();
            return Map.of();
        }
        MockBackendUtils.logMockBackendUsed();

        int webhookPort = ConfigProvider.getConfig().getOptionalValue("quarkus.http.test-port", Integer.class).orElse(8081);
        String webhookPath = ConfigProvider.getConfig().getValue("azure.eventgrid.webhook.path", String.class);
        // the container reaches the host at host.testcontainers.internal only if the port is exposed before it starts
        Testcontainers.exposeHostPorts(webhookPort);

        container = new GenericContainer<>(ConfigProvider.getConfig().getValue("floci-az.container.image", String.class))
                .withExposedPorts(PORT)
                .withEnv("FLOCI_AZ_TLS_ENABLED", "true")
                .withLogConsumer(new Slf4jLogConsumer(LOG))
                .waitingFor(Wait.forHttp("/_floci/health").forPort(PORT));
        container.start();

        String address = "http://%s:%d".formatted(container.getHost(), container.getMappedPort(PORT));
        send("PUT", address + TOPIC_ID + API_VERSION,
                "{\"location\":\"eastus\",\"properties\":{\"inputSchema\":\"CloudEventSchemaV1_0\"}}");
        String keys = send("POST", address + TOPIC_ID + "/listKeys" + API_VERSION, null);
        Matcher key = Pattern.compile("\"key1\"\\s*:\\s*\"([^\"]+)\"").matcher(keys);
        if (!key.find()) {
            throw new IllegalStateException("No key1 in " + keys);
        }
        send("PUT", address + TOPIC_ID + "/providers/Microsoft.EventGrid/eventSubscriptions/cq-webhook" + API_VERSION,
                """
                        {"properties":{"destination":{"endpointType":"WebHook","properties":{"endpointUrl":"%s"}},\
                        "eventDeliverySchema":"CloudEventSchemaV1_0"}}"""
                        .formatted("http://host.testcontainers.internal:" + webhookPort + webhookPath));

        String password = UUID.randomUUID().toString();
        trustStore = createTrustStore(send("GET", address + "/_floci/tls-cert", null), password);

        Map<String, String> result = new LinkedHashMap<>();
        result.put("azure.eventgrid.topic.endpoint", "https://%s:%d/%s-eventgrid/api/events"
                .formatted(container.getHost(), container.getMappedPort(PORT), TOPIC_NAME));
        result.put("azure.eventgrid.access.key", key.group(1));
        result.put("javax.net.ssl.trustStore", trustStore.toString());
        result.put("javax.net.ssl.trustStorePassword", password);
        result.put("javax.net.ssl.trustStoreType", "PKCS12");
        // the application of a @QuarkusTest runs in this JVM, which reads the trust store from system properties
        result.forEach((name, value) -> {
            if (name.startsWith("javax.net.ssl.")) {
                previousSslProperties.put(name, System.setProperty(name, value));
            }
        });
        return result;
    }

    @Override
    public void stop() {
        previousSslProperties.forEach((name, value) -> {
            if (value == null) {
                System.clearProperty(name);
            } else {
                System.setProperty(name, value);
            }
        });
        previousSslProperties.clear();
        if (container != null) {
            container.stop();
        }
        if (trustStore != null) {
            try {
                Files.deleteIfExists(trustStore);
            } catch (IOException e) {
                LOG.warn("Cannot delete {}", trustStore, e);
            }
        }
    }

    private String send(String method, String uri, String body) {
        HttpRequest request = HttpRequest.newBuilder(URI.create(uri))
                .header("Content-Type", "application/json")
                .method(method, body != null ? HttpRequest.BodyPublishers.ofString(body) : HttpRequest.BodyPublishers.noBody())
                .build();
        try {
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() / 100 != 2) {
                throw new IllegalStateException(method + " " + uri + " failed with " + response.statusCode() + ": "
                        + response.body());
            }
            return response.body();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(method + " " + uri + " interrupted", e);
        } catch (IOException e) {
            throw new IllegalStateException(method + " " + uri + " failed", e);
        }
    }

    private static Path createTrustStore(String certificateAuthority, String password) {
        try {
            Certificate certificate = CertificateFactory.getInstance("X.509")
                    .generateCertificate(new ByteArrayInputStream(certificateAuthority.getBytes(StandardCharsets.US_ASCII)));
            // the default trust store keeps the public certificate authorities for the other clients of this JVM
            KeyStore keyStore = KeyStore.getInstance("PKCS12");
            try (InputStream in = Files.newInputStream(TrustStoreResource.getDefaultTrustStorePath())) {
                keyStore.load(in, null);
            }
            keyStore.setCertificateEntry("floci-az", certificate);
            Path file = Files.createTempFile("floci-az-", ".p12");
            try (OutputStream out = Files.newOutputStream(file)) {
                keyStore.store(out, password.toCharArray());
            }
            return file;
        } catch (Exception e) {
            throw new IllegalStateException("Cannot extend the default trust store with the certificate authority of Floci AZ",
                    e);
        }
    }
}
