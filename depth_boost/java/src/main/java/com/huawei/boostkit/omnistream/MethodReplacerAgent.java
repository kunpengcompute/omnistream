package com.huawei.boostkit.omnistream;

import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.MemberSubstitution;
import net.bytebuddy.description.NamedElement;
import net.bytebuddy.description.method.MethodDescription;
import net.bytebuddy.matcher.ElementMatcher;
import net.bytebuddy.matcher.ElementMatchers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.instrument.Instrumentation;
import java.util.LinkedHashMap;
import java.util.Map;

public class MethodReplacerAgent {
    private static final Logger LOG = LoggerFactory.getLogger(MethodReplacerAgent.class);

    public static void premain(String args, Instrumentation inst) throws NoSuchMethodException, IOException {
        AgentConfig config = AgentConfig.parse(args);
        if (!config.hasTransformConfig()) {
            LOG.info("MethodReplacerAgent has no configured targets or methods; skip agent transformation.");
            return;
        }
        loadNativeLibrary();
        LOG.info(
                "MethodReplacerAgent config: targets={}, lowerMethods={}, blankMethods={}",
                join(config.targetClasses),
                join(config.lowerMethods),
                join(config.blankMethods));

        MethodDescription lowerMethod =
                new MethodDescription.ForLoadedMethod(
                        LowerCaseHelper.class.getMethod("toLowerCaseFast", String.class)
                );

        new AgentBuilder.Default()
                .type(namedAny(config.targetClasses))
                .transform((builder, typeDescription, classLoader, module, protectionDomain) -> {
                    LOG.info("transform running for {}", typeDescription.getName());
                    return builder.visit(
                            MemberSubstitution.strict()
                                    .method(ElementMatchers.named("toLowerCase")
                                            .and(ElementMatchers.takesArguments(0))
                                            .and(ElementMatchers.isDeclaredBy(String.class)))
                                    .replaceWith(lowerMethod)
                                    .on(namedAny(config.lowerMethods)));
                })
                .installOn(inst);

    }

    private static void loadNativeLibrary() throws IOException {
        String loaded = DepthBoostNativeLoader.ensureLoaded(true);
        LOG.info("Loaded native library {}", loaded);
    }

    private static ElementMatcher.Junction<NamedElement> namedAny(String[] names) {
        ElementMatcher.Junction<NamedElement> matcher = ElementMatchers.none();
        for (String name : names) {
            matcher = matcher.or(ElementMatchers.named(name));
        }
        return matcher;
    }

    private static String[] configuredValues(
            Map<String, String> agentArgs, String agentKey, String systemPropertyKey) {
        String configured = agentArgs.get(agentKey);
        if (configured == null || configured.trim().isEmpty()) {
            configured = System.getProperty(systemPropertyKey);
        }
        return splitCsv(configured);
    }

    private static String[] splitCsv(String value) {
        if (value == null || value.trim().isEmpty()) {
            return new String[0];
        }
        String[] parts = value.split(",");
        int count = 0;
        for (String part : parts) {
            if (!part.trim().isEmpty()) {
                count++;
            }
        }
        String[] values = new String[count];
        int index = 0;
        for (String part : parts) {
            String trimmed = part.trim();
            if (!trimmed.isEmpty()) {
                values[index++] = trimmed;
            }
        }
        return values;
    }

    private static String join(String[] values) {
        if (values.length == 0) {
            return "";
        }
        StringBuilder builder = new StringBuilder(values[0]);
        for (int i = 1; i < values.length; i++) {
            builder.append(",").append(values[i]);
        }
        return builder.toString();
    }

    private static final class AgentConfig {
        private final String[] targetClasses;
        private final String[] lowerMethods;
        private final String[] blankMethods;

        private AgentConfig(
                String[] targetClasses,
                String[] lowerMethods,
                String[] blankMethods) {
            this.targetClasses = targetClasses;
            this.lowerMethods = lowerMethods;
            this.blankMethods = blankMethods;
        }

        private static AgentConfig parse(String args) {
            Map<String, String> agentArgs = parseAgentArgs(args);
            return new AgentConfig(
                    configuredValues(agentArgs, "targets", "agent.targets"),
                    configuredValues(agentArgs, "lowerMethods", "agent.lowerMethods"),
                    configuredValues(agentArgs, "blankMethods", "agent.blankMethods"));
        }

        private boolean hasTransformConfig() {
            // blankMethods is retained for configuration compatibility only.
            return targetClasses.length > 0 && lowerMethods.length > 0;
        }

        private static Map<String, String> parseAgentArgs(String args) {
            Map<String, String> parsed = new LinkedHashMap<>();
            if (args == null || args.trim().isEmpty()) {
                return parsed;
            }
            String[] entries = args.split(";");
            for (String entry : entries) {
                int separator = entry.indexOf('=');
                if (separator <= 0) {
                    continue;
                }
                String key = entry.substring(0, separator).trim();
                String value = entry.substring(separator + 1).trim();
                if (!key.isEmpty()) {
                    parsed.put(key, value);
                }
            }
            return parsed;
        }
    }
}
