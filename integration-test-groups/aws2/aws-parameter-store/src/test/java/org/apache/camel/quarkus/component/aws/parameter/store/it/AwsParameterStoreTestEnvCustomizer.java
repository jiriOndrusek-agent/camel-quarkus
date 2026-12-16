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

import java.util.Map;

import org.apache.camel.quarkus.test.support.aws2.Aws2TestEnvContext;
import org.apache.camel.quarkus.test.support.aws2.Aws2TestEnvCustomizer;
import org.apache.camel.quarkus.test.support.aws2.Service;

/**
 * Starts SSM in Floci and points the {@code aws-parameterstore:} properties function (via {@code camel.vault.aws.*})
 * to the same backend as the component.
 */
public class AwsParameterStoreTestEnvCustomizer implements Aws2TestEnvCustomizer {

    @Override
    public Service[] awsServices() {
        return new Service[] { Service.SSM };
    }

    @Override
    public void customize(Aws2TestEnvContext envContext) {
        if (envContext.isMockBackend()) {
            Map<String, String> props = envContext.getProperties();
            String prefix = "camel.component.aws-parameter-store.";
            envContext.property("camel.vault.aws.accessKey", props.get(prefix + "access-key"));
            envContext.property("camel.vault.aws.secretKey", props.get(prefix + "secret-key"));
            envContext.property("camel.vault.aws.region", props.get(prefix + "region"));
            envContext.property("camel.vault.aws.override-endpoint", props.get(prefix + "override-endpoint"));
            envContext.property("camel.vault.aws.uri-endpoint-override", props.get(prefix + "uri-endpoint-override"));
        } else {
            if (Boolean.parseBoolean(System.getenv("AWS_USE_DEFAULT_CREDENTIALS_PROVIDER"))) {
                envContext.property("camel.vault.aws.defaultCredentialsProvider", "true");
            } else {
                envContext.property("camel.vault.aws.accessKey", System.getenv("AWS_ACCESS_KEY"));
                envContext.property("camel.vault.aws.secretKey", System.getenv("AWS_SECRET_KEY"));
            }
            envContext.property("camel.vault.aws.region", System.getenv("AWS_REGION"));
        }
    }
}
