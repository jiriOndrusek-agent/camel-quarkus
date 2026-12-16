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
package org.apache.camel.quarkus.component.azure.iothub.it;

import java.nio.file.Path;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;

import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;
import org.apache.camel.quarkus.test.support.certificate.CertificatesUtil;
import org.eclipse.microprofile.config.ConfigProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.MountableFile;

/**
 * Starts Mosquitto as a fake IoT Hub. The device client reaches it over MQTT on secure websockets
 * ({@code MQTT_WS}) at the {@code GatewayHostName} of its connection string, as it would reach an IoT Edge gateway.
 */
public class AzureIothubTestResource implements QuarkusTestResourceLifecycleManager {
    static final String CERTIFICATE = "azure-iothub";
    static final String TRUST_STORE_PASSWORD = "changeit";
    private static final Logger LOG = LoggerFactory.getLogger(AzureIothubTestResource.class);
    private static final int MQTT_PORT = 1883;
    private static final int WSS_PORT = 8443;
    private static final String DEVICE_ID = "cq-device";

    private final Map<String, String> previousSslProperties = new LinkedHashMap<>();
    private GenericContainer<?> container;

    @Override
    public Map<String, String> start() {
        container = new GenericContainer<>(
                ConfigProvider.getConfig().getValue("eclipse-mosquitto.container.image", String.class))
                .withExposedPorts(MQTT_PORT, WSS_PORT)
                .withCopyFileToContainer(MountableFile.forClasspathResource("azure-iothub-mosquitto.conf"),
                        "/mosquitto/config/mosquitto.conf")
                .withCopyFileToContainer(MountableFile.forHostPath(CertificatesUtil.crt(CERTIFICATE)),
                        "/mosquitto/certs/azure-iothub.crt")
                .withCopyFileToContainer(MountableFile.forHostPath(CertificatesUtil.key(CERTIFICATE), 0644),
                        "/mosquitto/certs/azure-iothub.key")
                .withLogConsumer(new Slf4jLogConsumer(LOG))
                .waitingFor(Wait.forLogMessage(".* mosquitto version .* running.*", 1));
        container.start();

        String sharedAccessKey = Base64.getEncoder().encodeToString("cq-device-key".getBytes());
        Map<String, String> result = new LinkedHashMap<>();
        result.put("azure.iothub.device.id", DEVICE_ID);
        result.put("azure.iothub.connection.string", "HostName=cq-hub.azure-devices.net;DeviceId=" + DEVICE_ID
                + ";SharedAccessKey=" + sharedAccessKey
                + ";GatewayHostName=" + container.getHost() + ":" + container.getMappedPort(WSS_PORT));
        result.put("azure.iothub.broker.url", "tcp://%s:%d".formatted(container.getHost(), container.getMappedPort(MQTT_PORT)));
        result.put("javax.net.ssl.trustStore",
                Path.of(CertificatesUtil.truststoreFile(CERTIFICATE, "p12")).toAbsolutePath().toString());
        result.put("javax.net.ssl.trustStorePassword", TRUST_STORE_PASSWORD);
        result.put("javax.net.ssl.trustStoreType", "PKCS12");
        // the application of a @QuarkusTest runs in this JVM, which reads the trust store from system properties
        result.forEach((name, value) -> {
            if (name.startsWith("javax.net.ssl.")) {
                previousSslProperties.putIfAbsent(name, System.getProperty(name));
                System.setProperty(name, value);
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
    }
}
