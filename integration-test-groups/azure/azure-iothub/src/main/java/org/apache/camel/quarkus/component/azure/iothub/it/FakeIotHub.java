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

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.quarkus.runtime.ShutdownEvent;
import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;

/**
 * Plays the IoT Hub side of the MQTT protocol of the device client on the plain listener of the Mosquitto broker: it
 * records the telemetry of the devices, answers the twin GET with an empty twin and records the reported properties
 * of the twin PATCH.
 */
@ApplicationScoped
public class FakeIotHub {
    private static final Pattern RID = Pattern.compile("\\$rid=([^&]+)");
    private static final String TWIN_GET = "$iothub/twin/GET/";
    private static final String TWIN_PATCH_REPORTED = "$iothub/twin/PATCH/properties/reported/";

    private final List<String> telemetry = new CopyOnWriteArrayList<>();
    private final Map<String, String> reportedPatches = new ConcurrentHashMap<>();
    private MqttClient client;

    // set only by AzureIothubTestResource, which is not active for the other tests of azure-grouped
    @ConfigProperty(name = "azure.iothub.broker.url")
    Optional<String> brokerUrl;

    void start(@Observes StartupEvent event) throws MqttException {
        if (brokerUrl.isEmpty()) {
            return;
        }
        client = new MqttClient(brokerUrl.get(), "cq-fake-iot-hub", new MemoryPersistence());
        client.connect();
        client.subscribe("devices/+/messages/events/#", 1, (topic, message) -> telemetry.add(payload(message)));
        client.subscribe(TWIN_GET + "#", 1, (topic, message) -> respond(topic, 200, "{\"desired\":{\"$version\":1},"
                + "\"reported\":{\"$version\":1}}"));
        client.subscribe(TWIN_PATCH_REPORTED + "#", 1, (topic, message) -> {
            reportedPatches.put(rid(topic), payload(message));
            respond(topic, 204, "");
        });
    }

    void stop(@Observes ShutdownEvent event) throws MqttException {
        if (client != null && client.isConnected()) {
            client.disconnect();
        }
    }

    /** The payloads of the telemetry messages received from the devices. */
    public List<String> telemetry() {
        return telemetry;
    }

    /** The JSON documents of the reported properties patched by the devices. */
    public List<String> reportedPatches() {
        return List.copyOf(reportedPatches.values());
    }

    private void respond(String requestTopic, int status, String body) throws MqttException {
        client.publish("$iothub/twin/res/" + status + "/?$rid=" + rid(requestTopic) + "&$version=2",
                body.getBytes(StandardCharsets.UTF_8), 1, false);
    }

    private static String rid(String topic) {
        Matcher matcher = RID.matcher(topic);
        if (!matcher.find()) {
            throw new IllegalArgumentException("No $rid in " + topic);
        }
        return matcher.group(1);
    }

    private static String payload(MqttMessage message) {
        return new String(message.getPayload(), StandardCharsets.UTF_8);
    }
}
