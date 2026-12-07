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
package org.apache.camel.quarkus.component.ai.guardrail.deployment;

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;

import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.arc.deployment.ValidationPhaseBuildItem.ValidationErrorBuildItem;
import io.quarkus.bootstrap.classloading.QuarkusClassLoader;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.annotations.ExecutionTime;
import io.quarkus.deployment.annotations.Record;
import io.quarkus.deployment.builditem.AdditionalIndexedClassesBuildItem;
import io.quarkus.deployment.builditem.CombinedIndexBuildItem;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.deployment.builditem.nativeimage.ReflectiveClassBuildItem;
import io.quarkus.runtime.configuration.ConfigurationException;
import org.apache.camel.quarkus.component.ai.guardrail.AiGuardrailRecorder;
import org.apache.camel.quarkus.component.ai.guardrail.CamelGuardrails;
import org.apache.camel.quarkus.component.ai.guardrail.CamelInputGuardrail;
import org.apache.camel.quarkus.component.ai.guardrail.CamelOutputGuardrail;
import org.jboss.jandex.AnnotationInstance;
import org.jboss.jandex.AnnotationTarget;
import org.jboss.jandex.ClassInfo;
import org.jboss.jandex.DotName;
import org.jboss.jandex.IndexView;
import org.jboss.jandex.Type;

class AiGuardrailProcessor {

    private static final String FEATURE = "camel-ai-guardrail";
    private static final DotName CAMEL_GUARDRAILS = DotName.createSimple(CamelGuardrails.class);
    private static final DotName REGISTER_AI_SERVICE = DotName.createSimple("io.quarkiverse.langchain4j.RegisterAiService");
    private static final List<DotName> GUARDRAILS_ANNOTATIONS = List.of(
            DotName.createSimple("dev.langchain4j.service.guardrail.InputGuardrails"),
            DotName.createSimple("dev.langchain4j.service.guardrail.OutputGuardrails"));
    private static final Set<DotName> CAMEL_GUARDRAIL_BEANS = Set.of(
            DotName.createSimple(CamelInputGuardrail.class),
            DotName.createSimple(CamelOutputGuardrail.class));

    @BuildStep
    FeatureBuildItem feature() {
        return new FeatureBuildItem(FEATURE);
    }

    /**
     * Fails the build on a {@code @CamelGuardrails} that would leave an AI service unguarded or that has no effect, and
     * on a Camel guardrail without a tag, which would reject every call. Runs also without Quarkus LangChain4j: then
     * no interface is an AI service and any use of the annotation fails.
     */
    @BuildStep
    void validateCamelGuardrails(CombinedIndexBuildItem combinedIndex, BuildProducer<ValidationErrorBuildItem> errors) {
        IndexView index = combinedIndex.getIndex();
        Set<DotName> usingCamelGuardrails = classesUsingCamelGuardrails(index);

        for (AnnotationInstance annotation : index.getAnnotations(CAMEL_GUARDRAILS)) {
            ClassInfo target = annotation.target().asClass();
            if (annotation.value() == null || annotation.value().asString().isBlank()) {
                errors.produce(error("@CamelGuardrails on " + target.name() + " has no tag. Give it the tag of the "
                        + "ai-guardrail routes to run."));
            } else if (annotation.value().asString().contains(",")) {
                errors.produce(error("@CamelGuardrails on " + target.name() + " has a comma in its tag: give it one "
                        + "tag, as Camel splits the tags of a route on commas."));
            } else if (!target.isInterface() || !target.hasDeclaredAnnotation(REGISTER_AI_SERVICE)) {
                errors.produce(error("@CamelGuardrails on " + target.name() + " has no effect: it only applies to "
                        + "Quarkus LangChain4j @RegisterAiService interfaces."));
            } else if (!usingCamelGuardrails.contains(target.name())) {
                errors.produce(error("@CamelGuardrails on " + target.name() + " has no effect: add "
                        + "@InputGuardrails(CamelInputGuardrail.class) and/or "
                        + "@OutputGuardrails(CamelOutputGuardrail.class) to the AI service."));
            }
        }

        for (DotName name : usingCamelGuardrails) {
            ClassInfo service = index.getClassByName(name);
            if (service == null || !service.hasDeclaredAnnotation(CAMEL_GUARDRAILS)) {
                errors.produce(error("CamelInputGuardrail or CamelOutputGuardrail is used on " + name
                        + " without @CamelGuardrails: add @CamelGuardrails(\"<tag>\") to the AI service."));
            }
        }
    }

    /**
     * Quarkus LangChain4j reads the guardrail classes of an AI service from the combined index.
     */
    @BuildStep(onlyIf = QuarkusLangchain4jPresent.class)
    AdditionalIndexedClassesBuildItem indexCamelGuardrails() {
        return new AdditionalIndexedClassesBuildItem(CamelInputGuardrail.class.getName(),
                CamelOutputGuardrail.class.getName());
    }

    @BuildStep(onlyIf = QuarkusLangchain4jPresent.class)
    AdditionalBeanBuildItem registerCamelGuardrails() {
        return AdditionalBeanBuildItem.builder()
                .addBeanClasses(CamelInputGuardrail.class, CamelOutputGuardrail.class)
                .setUnremovable()
                .build();
    }

    /**
     * Quarkus LangChain4j loads the guardrail classes of an AI service with {@code Class.forName}.
     */
    @BuildStep(onlyIf = QuarkusLangchain4jPresent.class)
    ReflectiveClassBuildItem registerCamelGuardrailsForReflection() {
        return ReflectiveClassBuildItem.builder(CamelInputGuardrail.class, CamelOutputGuardrail.class).build();
    }

    @BuildStep(onlyIf = QuarkusLangchain4jPresent.class)
    @Record(ExecutionTime.STATIC_INIT)
    void recordCamelGuardrailTags(CombinedIndexBuildItem combinedIndex, AiGuardrailRecorder recorder) {
        Map<String, String> tags = new HashMap<>();
        for (AnnotationInstance annotation : combinedIndex.getIndex().getAnnotations(CAMEL_GUARDRAILS)) {
            // a blank tag fails validateCamelGuardrails
            if (annotation.value() != null && !annotation.value().asString().isBlank()) {
                tags.put(annotation.target().asClass().name().toString(), annotation.value().asString().trim());
            }
        }
        if (!tags.isEmpty()) {
            recorder.setCamelGuardrailTags(tags);
        }
    }

    /**
     * The classes whose {@code @InputGuardrails} or {@code @OutputGuardrails}, on the class or on a method, list
     * {@link CamelInputGuardrail} or {@link CamelOutputGuardrail}, directly or inherited from a parent interface.
     */
    private static Set<DotName> classesUsingCamelGuardrails(IndexView index) {
        Set<DotName> result = new HashSet<>();
        for (DotName guardrails : GUARDRAILS_ANNOTATIONS) {
            Collection<AnnotationInstance> annotations = index.getAnnotations(guardrails);
            for (AnnotationInstance annotation : annotations) {
                if (annotation.value() == null) {
                    continue;
                }
                for (Type type : annotation.value().asClassArray()) {
                    if (CAMEL_GUARDRAIL_BEANS.contains(type.name())) {
                        AnnotationTarget target = annotation.target();
                        ClassInfo declaring = target.kind() == AnnotationTarget.Kind.METHOD
                                ? target.asMethod().declaringClass()
                                : target.asClass();
                        result.addAll(guardedAiServices(declaring, index));
                    }
                }
            }
        }
        return result;
    }

    /**
     * The AI services that the guardrails of the class apply to: the class itself, or, for a parent interface, the
     * AI services extending it, as they inherit its methods with their guardrails.
     */
    private static Set<DotName> guardedAiServices(ClassInfo declaring, IndexView index) {
        if (declaring.isInterface() && !declaring.hasDeclaredAnnotation(REGISTER_AI_SERVICE)) {
            Set<DotName> aiServices = new HashSet<>();
            for (ClassInfo sub : index.getAllKnownSubinterfaces(declaring.name())) {
                if (sub.hasDeclaredAnnotation(REGISTER_AI_SERVICE)) {
                    aiServices.add(sub.name());
                }
            }
            if (!aiServices.isEmpty()) {
                return aiServices;
            }
        }
        return Set.of(declaring.name());
    }

    private static ValidationErrorBuildItem error(String message) {
        return new ValidationErrorBuildItem(new ConfigurationException(message));
    }

    static final class QuarkusLangchain4jPresent implements BooleanSupplier {
        @Override
        public boolean getAsBoolean() {
            return QuarkusClassLoader.isClassPresentAtRuntime(REGISTER_AI_SERVICE.toString());
        }
    }
}
