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
package org.apache.camel.quarkus.component.azure.iothub.deployment;

import java.util.stream.Stream;

import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.ExtensionSslNativeSupportBuildItem;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.deployment.builditem.nativeimage.NativeImageResourceBuildItem;
import io.quarkus.deployment.builditem.nativeimage.NativeImageResourceBundleBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveClassBuildItem;
import io.quarkus.deployment.builditem.nativeimage.RuntimeInitializedClassBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ServiceProviderBuildItem;

class AzureIothubProcessor {

    private static final String FEATURE = "camel-azure-iothub";

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem(FEATURE);
    }

    @BuildStep
    ExtensionSslNativeSupportBuildItem enableNativeSslSupport() {
        return new ExtensionSslNativeSupportBuildItem(FEATURE);
    }

    // the SDK reads its version for the user agent from this file
    @BuildStep
    NativeImageResourceBuildItem sdkVersionResource() {
        return new NativeImageResourceBuildItem("iothub-device-client.properties");
    }

    // the device twin is read from its JSON with Gson
    @BuildStep
    ReflectiveClassBuildItem twinClasses() {
        return ReflectiveClassBuildItem.builder(
                "com.microsoft.azure.sdk.iot.device.twin.Twin",
                "com.microsoft.azure.sdk.iot.device.twin.TwinProperties",
                "com.microsoft.azure.sdk.iot.device.twin.TwinCollection",
                "com.microsoft.azure.sdk.iot.device.twin.TwinMetadata")
                .fields()
                .build();
    }

    // AMQP: the same proton-j classes as for azure-eventhubs hold a SecureRandom
    @BuildStep
    void runtimeInitializedClasses(BuildProducer<RuntimeInitializedClassBuildItem> runtimeInitializedClasses) {
        Stream.of(
                "com.microsoft.azure.proton.transport.proxy.impl.DigestProxyChallengeProcessorImpl",
                "com.microsoft.azure.proton.transport.ws.impl.Utils")
                .map(RuntimeInitializedClassBuildItem::new)
                .forEach(runtimeInitializedClasses::produce);
    }

    // MQTT: Paho finds the network module of a URI scheme (ssl, wss, ...) with the ServiceLoader
    @BuildStep
    ServiceProviderBuildItem pahoNetworkModules() {
        return ServiceProviderBuildItem.allProvidersFromClassPath("org.eclipse.paho.client.mqttv3.spi.NetworkModuleFactory");
    }

    // MQTT: Paho loads its logger and message catalog by class name
    @BuildStep
    void pahoLogging(BuildProducer<ReflectiveClassBuildItem> reflectiveClasses,
            BuildProducer<NativeImageResourceBundleBuildItem> resourceBundles) {
        reflectiveClasses.produce(ReflectiveClassBuildItem.builder(
                "org.eclipse.paho.client.mqttv3.logging.JSR47Logger",
                "org.eclipse.paho.client.mqttv3.internal.ResourceBundleCatalog").build());
        resourceBundles.produce(new NativeImageResourceBundleBuildItem("org.eclipse.paho.client.mqttv3.internal.nls.logcat"));
        resourceBundles.produce(new NativeImageResourceBundleBuildItem("org.eclipse.paho.client.mqttv3.internal.nls.messages"));
    }
}
