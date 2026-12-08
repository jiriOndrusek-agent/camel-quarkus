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
package org.apache.camel.quarkus.component.hashicorp.vault.graal;

import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import com.oracle.svm.core.annotate.Alias;
import com.oracle.svm.core.annotate.Substitute;
import com.oracle.svm.core.annotate.TargetClass;
import org.apache.camel.component.hashicorp.vault.HashicorpVaultClientSettings;
import org.springframework.vault.authentication.AppRoleAuthentication;
import org.springframework.vault.authentication.AppRoleAuthenticationOptions;
import org.springframework.vault.authentication.AzureMsiAuthentication;
import org.springframework.vault.authentication.AzureMsiAuthenticationOptions;
import org.springframework.vault.authentication.ClientAuthentication;
import org.springframework.vault.authentication.ClientCertificateAuthentication;
import org.springframework.vault.authentication.ClientCertificateAuthenticationOptions;
import org.springframework.vault.authentication.GcpComputeAuthentication;
import org.springframework.vault.authentication.GcpComputeAuthenticationOptions;
import org.springframework.vault.authentication.JwtAuthentication;
import org.springframework.vault.authentication.JwtAuthenticationOptions;
import org.springframework.vault.authentication.KubernetesAuthentication;
import org.springframework.vault.authentication.KubernetesAuthenticationOptions;
import org.springframework.vault.authentication.TokenAuthentication;
import org.springframework.vault.client.VaultClient;
import org.springframework.web.client.RestClient;

// TODO: copied from HashicorpVaultClient.createAuthentication, re-check it on each Camel upgrade
/**
 * The gcp-iam login needs the optional Google Cloud IAM Credentials library. Without it, HashicorpVaultGcpIam cannot be
 * loaded, so its call is removed. camel-hashicorp-vault rejects the gcp-iam login without the library before this.
 */
@TargetClass(className = "org.apache.camel.component.hashicorp.vault.HashicorpVaultClient", onlyWith = HashicorpVaultGcpIamSubstitutions.GcpIamCredentialsAbsent.class)
final class HashicorpVaultGcpIamSubstitutions {

    @Substitute
    static ClientAuthentication createAuthentication(
            HashicorpVaultClientSettings settings, VaultClient loginClient, Consumer<AutoCloseable> closeOnStop) {
        String authentication = ((Enum<?>) (Object) HashicorpVaultAuthenticationAlias.of(settings.getAuthentication()))
                .name();
        return switch (authentication) {
        case "TOKEN" -> new TokenAuthentication(settings.getToken());
        case "APPROLE" -> new AppRoleAuthentication(appRoleOptions(settings), loginClient);
        case "KUBERNETES" -> new KubernetesAuthentication(kubernetesOptions(settings), loginClient);
        case "JWT" -> new JwtAuthentication(jwtOptions(settings), loginClient);
        case "CERT" -> new ClientCertificateAuthentication(certOptions(settings), loginClient);
        case "AWS_IAM" -> HashicorpVaultAwsIamAlias.authentication(settings, loginClient, closeOnStop);
        case "AZURE_MSI" -> new AzureMsiAuthentication(azureMsiOptions(settings), loginClient, metadataClient());
        case "GCP_GCE" -> new GcpComputeAuthentication(gcpComputeOptions(settings), loginClient, metadataClient());
        case "GCP_IAM" -> throw new IllegalArgumentException(
                "The gcp-iam login needs the Google Cloud IAM Credentials library:"
                        + " add the com.google.cloud:google-cloud-iamcredentials dependency");
        default -> throw new IllegalArgumentException("Unsupported authentication: " + authentication);
        };
    }

    @Alias
    static AppRoleAuthenticationOptions appRoleOptions(HashicorpVaultClientSettings settings) {
        return null;
    }

    @Alias
    static KubernetesAuthenticationOptions kubernetesOptions(HashicorpVaultClientSettings settings) {
        return null;
    }

    @Alias
    static JwtAuthenticationOptions jwtOptions(HashicorpVaultClientSettings settings) {
        return null;
    }

    @Alias
    static ClientCertificateAuthenticationOptions certOptions(HashicorpVaultClientSettings settings) {
        return null;
    }

    @Alias
    static AzureMsiAuthenticationOptions azureMsiOptions(HashicorpVaultClientSettings settings) {
        return null;
    }

    @Alias
    static GcpComputeAuthenticationOptions gcpComputeOptions(HashicorpVaultClientSettings settings) {
        return null;
    }

    @Alias
    private static RestClient metadataClient() {
        return null;
    }

    static final class GcpIamCredentialsAbsent implements BooleanSupplier {
        @Override
        public boolean getAsBoolean() {
            try {
                Thread.currentThread().getContextClassLoader()
                        .loadClass("com.google.cloud.iam.credentials.v1.IamCredentialsClient");
                return false;
            } catch (ClassNotFoundException e) {
                return true;
            }
        }
    }
}

@TargetClass(className = "org.apache.camel.component.hashicorp.vault.HashicorpVaultAuthentication", onlyWith = HashicorpVaultGcpIamSubstitutions.GcpIamCredentialsAbsent.class)
final class HashicorpVaultAuthenticationAlias {
    @Alias
    static HashicorpVaultAuthenticationAlias of(String authentication) {
        return null;
    }
}

@TargetClass(className = "org.apache.camel.component.hashicorp.vault.HashicorpVaultAwsIam", onlyWith = HashicorpVaultGcpIamSubstitutions.GcpIamCredentialsAbsent.class)
final class HashicorpVaultAwsIamAlias {
    @Alias
    static ClientAuthentication authentication(
            HashicorpVaultClientSettings settings, VaultClient loginClient, Consumer<AutoCloseable> closeOnStop) {
        return null;
    }
}
