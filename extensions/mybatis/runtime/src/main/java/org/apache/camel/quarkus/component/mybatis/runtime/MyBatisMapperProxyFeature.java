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
package org.apache.camel.quarkus.component.mybatis.runtime;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;

import org.graalvm.nativeimage.hosted.Feature;
import org.graalvm.nativeimage.hosted.RuntimeProxyCreation;
import org.graalvm.nativeimage.hosted.RuntimeReflection;

/**
 * Registers the MyBatis mapper interfaces listed in {@link #MAPPERS_RESOURCE} for proxy creation and registers the
 * mapper interfaces and their proxy classes for reflection. Camel bean binding invokes the methods of the proxy class.
 */
public class MyBatisMapperProxyFeature implements Feature {
    public static final String MAPPERS_RESOURCE = "META-INF/camel-quarkus-mybatis-mappers";

    @Override
    public void beforeAnalysis(BeforeAnalysisAccess access) {
        ClassLoader classLoader = access.getApplicationClassLoader();
        try (InputStream in = classLoader.getResourceAsStream(MAPPERS_RESOURCE)) {
            if (in == null) {
                return;
            }
            BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
            for (String mapper : reader.lines().filter(line -> !line.isBlank()).toList()) {
                Class<?> mapperClass = Class.forName(mapper, false, classLoader);
                RuntimeProxyCreation.register(mapperClass);
                RuntimeReflection.register(mapperClass);
                RuntimeReflection.register(mapperClass.getMethods());

                Class<?> proxyClass = Proxy.getProxyClass(mapperClass.getClassLoader(), mapperClass);
                RuntimeReflection.register(proxyClass);
                RuntimeReflection.register(proxyClass.getMethods());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException(e);
        }
    }
}
