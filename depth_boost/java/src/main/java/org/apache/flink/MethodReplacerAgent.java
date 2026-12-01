package org.apache.flink;

import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.MemberSubstitution;
import net.bytebuddy.description.NamedElement;
import net.bytebuddy.description.method.MethodDescription;
import net.bytebuddy.matcher.ElementMatcher;
import net.bytebuddy.matcher.ElementMatchers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.lang.instrument.Instrumentation;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.LinkedHashMap;
import java.util.Map;

public class MethodReplacerAgent {
    private static final Logger LOG = LoggerFactory.getLogger(MethodReplacerAgent.class);
    private static final String NATIVE_RESOURCE = "/META-INF/depth-boost/linux-aarch64/libregex.so";

    public static void premain(String args, Instrumentation inst) throws NoSuchMethodException, IOException {
        AgentConfig config = AgentConfig.parse(args);
        if (!config.hasTransformConfig()) {
            LOG.info("MethodReplacerAgent has no configured targets or methods; skip agent transformation.");
            return;
        }
        loadNativeLibrary();
        LOG.info(
                "MethodReplacerAgent config: targets={}, replaceMethods={}, lowerMethods={}, blankMethods={}",
                join(config.targetClasses),
                join(config.replaceMethods),
                join(config.lowerMethods),
                join(config.blankMethods));

        MethodDescription replaceMethod =
                new MethodDescription.ForLoadedMethod(
                        ReplaceHelper.class.getMethod("replaceAllFast", String.class, String.class, String.class)
                );

        MethodDescription lowerMethod =
                new MethodDescription.ForLoadedMethod(
                        LowerCaseHelper.class.getMethod("toLowerCaseFast", String.class)
                );

        MethodDescription blankMethod =
                new MethodDescription.ForLoadedMethod(
                        IsBlankHelper.class.getMethod("isBlankFast", CharSequence.class)
                );

        // CRC32: in Utils class, replace Crc32.crc32(byte[],int,int) -> Crc32Helper.crc32Fast
        MethodDescription crc32Method =
                new MethodDescription.ForLoadedMethod(
                        Crc32Helper.class.getMethod("crc32Fast", byte[].class, int.class, int.class)
                );

        new AgentBuilder.Default()
                .type(namedAny(config.targetClasses))
                .transform((builder, typeDescription, classLoader, module, protectionDomain) ->
                        builder.visit(
                                MemberSubstitution.strict()
                                        .method(
                                                ElementMatchers.named("crc32")
                                                        .and(ElementMatchers.takesArguments(byte[].class, int.class, int.class))
                                                        .and(ElementMatchers.isStatic())
                                                        .and(ElementMatchers.isDeclaredBy(
                                                                ElementMatchers.named("org.example.Crc32")))
                                        )
                                        .replaceWith(crc32Method)
                                        .on(ElementMatchers.any())
                        )
                )
                .transform((builder, typeDescription, classLoader, module, protectionDomain) -> {
                            LOG.info("transform running for {}", typeDescription.getName());
                            // replaceAll
                            if (config.replaceMethods.length > 0) {
                                builder = builder.visit(
                                        MemberSubstitution.strict()
                                                .method(
                                                        ElementMatchers.named("replaceAll")
                                                                .and(ElementMatchers.takesArguments(String.class, String.class))
                                                                .and(ElementMatchers.isDeclaredBy(String.class))
                                                )
                                                .replaceWith(replaceMethod)
                                                .on(namedAny(config.replaceMethods))
                                );
                            }

                            // toLowerCase
                            if (config.lowerMethods.length > 0) {
                                builder = builder.visit(
                                        MemberSubstitution.strict()
                                                .method(
                                                        ElementMatchers.named("toLowerCase")
                                                                .and(ElementMatchers.takesArguments(0))
                                                                .and(ElementMatchers.isDeclaredBy(String.class))
                                                )
                                                .replaceWith(lowerMethod)
                                                .on(namedAny(config.lowerMethods))
                                );
                            }

                    if (config.blankMethods.length > 0) {
                        builder = builder.visit(
                                MemberSubstitution.strict()
                                        .method(
                                                ElementMatchers.named("isBlank")
                                                        .and(ElementMatchers.takesArguments(CharSequence.class))
                                                        .and(ElementMatchers.isStatic())
                                                        .and(ElementMatchers.isDeclaredBy(
                                                                ElementMatchers.named("org.apache.commons.lang3.StringUtils")))
                                        )
                                        .replaceWith(blankMethod)
                                        .on(namedAny(config.blankMethods))
                        );
                    }

                            return builder;
                        }
                )
                .installOn(inst);

    }

    private static void loadNativeLibrary() throws IOException {
        try (InputStream resource = MethodReplacerAgent.class.getResourceAsStream(NATIVE_RESOURCE)) {
            if (resource == null) {
                System.loadLibrary("regex");
                LOG.info("Loaded native library regex from java.library.path");
                return;
            }

            String tmpDir = System.getProperty("agent.native.tmpdir");
            Path directory = tmpDir == null
                    ? Files.createTempDirectory("depth-boost-")
                    : Files.createTempDirectory(Paths.get(tmpDir), "depth-boost-");
            Path library = directory.resolve("libregex.so").toAbsolutePath();
            try {
                Files.copy(resource, library);
                directory.toFile().deleteOnExit();
                library.toFile().deleteOnExit();
                System.load(library.toString());
            } catch (IOException | RuntimeException | UnsatisfiedLinkError failure) {
                try {
                    Files.deleteIfExists(library);
                    Files.deleteIfExists(directory);
                } catch (IOException cleanupFailure) {
                    failure.addSuppressed(cleanupFailure);
                }
                throw failure;
            }
            LOG.info("Loaded bundled native library {}", library);
        }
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
        private final String[] replaceMethods;
        private final String[] lowerMethods;
        private final String[] blankMethods;

        private AgentConfig(
                String[] targetClasses,
                String[] replaceMethods,
                String[] lowerMethods,
                String[] blankMethods) {
            this.targetClasses = targetClasses;
            this.replaceMethods = replaceMethods;
            this.lowerMethods = lowerMethods;
            this.blankMethods = blankMethods;
        }

        private static AgentConfig parse(String args) {
            Map<String, String> agentArgs = parseAgentArgs(args);
            return new AgentConfig(
                    configuredValues(agentArgs, "targets", "agent.targets"),
                    configuredValues(agentArgs, "replaceMethods", "agent.replaceMethods"),
                    configuredValues(agentArgs, "lowerMethods", "agent.lowerMethods"),
                    configuredValues(agentArgs, "blankMethods", "agent.blankMethods"));
        }

        private boolean hasTransformConfig() {
            return targetClasses.length > 0
                    && (replaceMethods.length > 0 || lowerMethods.length > 0 || blankMethods.length > 0);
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
