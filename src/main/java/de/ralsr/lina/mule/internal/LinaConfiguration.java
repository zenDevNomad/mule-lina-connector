package de.ralsr.lina.mule.internal;

import de.ralsr.lina.Backend;
import de.ralsr.lina.Lina;
import de.ralsr.lina.LinaEngine;
import de.ralsr.lina.LinaLimits;
import de.ralsr.lina.LinaModuleResolver;
import de.ralsr.lina.LinaRunOptions;
import de.ralsr.lina.LinaScript;
import de.ralsr.lina.mule.api.LinaBackendType;
import de.ralsr.lina.mule.api.LinaErrorType;
import de.ralsr.lina.mule.api.LinaLanguageOptions;
import de.ralsr.lina.mule.api.LinaLimitOptions;
import de.ralsr.lina.mule.api.LinaServeOptions;
import de.ralsr.lina.serve.LinaServePool;
import de.ralsr.lina.serve.ServeRunOptions;
import de.ralsr.lina.serve.ServeScript;
import java.io.File;
import java.net.URISyntaxException;
import java.net.URL;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import javax.inject.Inject;
import org.mule.runtime.api.component.ConfigurationProperties;
import org.mule.runtime.api.lifecycle.Disposable;
import org.mule.runtime.api.lifecycle.Initialisable;
import org.mule.runtime.api.lifecycle.InitialisationException;
import org.mule.runtime.extension.api.annotation.Configuration;
import org.mule.runtime.extension.api.annotation.Operations;
import org.mule.runtime.extension.api.annotation.param.Optional;
import org.mule.runtime.extension.api.annotation.param.Parameter;
import org.mule.runtime.extension.api.annotation.param.ParameterGroup;
import org.mule.runtime.extension.api.annotation.param.display.DisplayName;
import org.mule.runtime.extension.api.annotation.param.display.Example;
import org.mule.runtime.extension.api.annotation.param.display.Placement;
import org.mule.runtime.extension.api.annotation.param.display.Summary;
import org.mule.runtime.extension.api.exception.ModuleException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Shared Lina connector configuration ({@code <lina:config>}).
 *
 * <p>Manages the Lina runtime ({@link LinaEngine} on Chicory WASM or
 * {@link LinaServePool} on native {@code lina serve} workers), compiled script
 * LRU cache, classpath module resolution, and Mule {@link ConfigurationProperties}
 * bridging for {@code lina::Runtime::prop(...)}.
 */
@Configuration(name = "config")
@Operations(LinaOperations.class)
public class LinaConfiguration implements Initialisable, Disposable {

    private static final Logger LOG = LoggerFactory.getLogger(LinaConfiguration.class);

    @Inject
    private ConfigurationProperties configurationProperties;

    @Parameter
    @Optional(defaultValue = "WASM")
    @DisplayName("Execution Backend")
    @Summary("WASM runs pure-Java WebAssembly inside the Mule JVM (zero native binaries). SERVE runs a pooled native 'lina serve' worker cluster.")
    @Placement(order = 1)
    private LinaBackendType backend = LinaBackendType.WASM;

    @Parameter
    @Optional
    @DisplayName("Module Classpath Prefixes")
    @Summary("Optional classpath subfolders searched for Lina module imports. Defaults to the classpath root (src/main/resources) first — matching DataWeave — with 'lina/' as fallback.")
    @Example("modules")
    @Placement(order = 2)
    private List<String> modulePaths;

    @Parameter
    @Optional(defaultValue = "true")
    @DisplayName("Resolve Mule Properties")
    @Summary("Allow scripts calling lina::Runtime::prop(name) to resolve Mule application configuration properties.")
    @Placement(order = 3)
    private boolean resolveMuleProperties = true;

    @Parameter
    @Optional
    @DisplayName("Default Script Properties")
    @Summary("Static key/value properties exposed to lina::Runtime::prop(name) and lina::Runtime::props().")
    @Placement(order = 4)
    private Map<String, String> defaultProperties;

    @ParameterGroup(name = LinaLanguageOptions.TAB)
    private LinaLanguageOptions languageOptions = new LinaLanguageOptions();

    @ParameterGroup(name = LinaLimitOptions.TAB)
    private LinaLimitOptions limitOptions = new LinaLimitOptions();

    @ParameterGroup(name = LinaServeOptions.TAB)
    private LinaServeOptions serveOptions = new LinaServeOptions();

    private volatile LinaEngine wasmEngine;
    private volatile LinaServePool servePool;
    private Map<String, LinaScript> wasmCache;
    private Map<String, ServeScript> serveCache;
    private Instant parsedFixedClock;

    @Override
    public void initialise() throws InitialisationException {
        if (languageOptions == null) {
            languageOptions = new LinaLanguageOptions();
        }
        if (limitOptions == null) {
            limitOptions = new LinaLimitOptions();
        }
        if (serveOptions == null) {
            serveOptions = new LinaServeOptions();
        }
        if (backend == null) {
            backend = LinaBackendType.WASM;
        }

        String clockIso = languageOptions.getFixedClockIso();
        if (clockIso != null && !clockIso.isBlank()) {
            try {
                parsedFixedClock = Instant.parse(clockIso.trim());
            } catch (RuntimeException e) {
                throw new InitialisationException(
                        new IllegalArgumentException("Invalid fixedClockIso '" + clockIso + "': " + e.getMessage(), e),
                        this);
            }
        }

        int cacheCapacity = Math.max(1, limitOptions.getScriptCacheSize());
        List<String> prefixes = effectiveModulePrefixes();

        if (backend == LinaBackendType.WASM) {
            wasmCache = createLruCache(cacheCapacity, LinaScript::close);
            LinaEngine.Builder builder = Lina.builder()
                    .backend(Backend.WASM)
                    .moduleResolver(createDynamicClasspathResolver(prefixes));
            wasmEngine = builder.build();
            LOG.info("Initialized Mule Lina connector with pure-Java WASM backend (modulePrefixes={}, cacheSize={})",
                    prefixes, cacheCapacity);
        } else {
            serveCache = createLruCache(cacheCapacity, ServeScript::close);
            servePool = startServePool(prefixes, cacheCapacity);
            LOG.info("Initialized Mule Lina connector with native SERVE backend (binary={}, poolSize={})",
                    serveOptions.getServeBinary(), serveOptions.getServePoolSize());
        }
    }

    private LinaServePool startServePool(List<String> prefixes, int cacheCapacity) throws InitialisationException {
        try {
            LinaServePool.Builder builder = LinaServePool.builder()
                    .binary(serveOptions.getServeBinary() != null && !serveOptions.getServeBinary().isBlank()
                            ? serveOptions.getServeBinary().trim()
                            : "lina")
                    .size(Math.max(1, serveOptions.getServePoolSize()))
                    .requestTimeout(Duration.ofMillis(Math.max(1000L, serveOptions.getServeRequestTimeoutMs())))
                    .borrowTimeout(Duration.ofMillis(Math.max(0L, serveOptions.getServeBorrowTimeoutMs())))
                    .retries(Math.max(0, serveOptions.getServeRetries()))
                    .scriptCacheSize(cacheCapacity);

            List<String> args = new ArrayList<>();
            if (languageOptions.isUntrusted()) {
                args.add("--untrusted");
            }
            if (limitOptions.getMaxMemoryBytes() > 0) {
                args.add("--max-memory");
                args.add(String.valueOf(limitOptions.getMaxMemoryBytes()));
            }
            if (limitOptions.getMaxOutputBytes() > 0) {
                args.add("--max-output-bytes");
                args.add(String.valueOf(limitOptions.getMaxOutputBytes()));
            }
            if (limitOptions.getMaxJsonDepth() > 0) {
                args.add("--max-json-depth");
                args.add(String.valueOf(limitOptions.getMaxJsonDepth()));
            }

            Set<String> dirs = new LinkedHashSet<>();
            if (serveOptions.getServeModuleDirectories() != null) {
                for (String dir : serveOptions.getServeModuleDirectories()) {
                    if (dir != null && !dir.isBlank()) {
                        dirs.add(dir.trim());
                    }
                }
            }
            // Automatically expose local classpath module folders (useful in Studio, ACB, and MUnit/tests)
            for (String prefix : prefixes) {
                for (File dir : resolveClasspathDirs(prefix)) {
                    if (dir.isDirectory()) {
                        dirs.add(dir.getAbsolutePath());
                    }
                }
            }
            for (String dir : dirs) {
                args.add("--path");
                args.add(dir);
            }
            if (!args.isEmpty()) {
                builder.args(args.toArray(new String[0]));
            }
            return builder.build();
        } catch (RuntimeException e) {
            throw new InitialisationException(e, this);
        }
    }

    private static List<File> resolveClasspathDirs(String prefix) {
        String normalized = prefix == null ? "" : prefix.replaceAll("^/+|/+$", "");
        List<File> dirs = new ArrayList<>();
        Set<ClassLoader> loaders = new LinkedHashSet<>();
        ClassLoader tccl = Thread.currentThread().getContextClassLoader();
        if (tccl != null) {
            loaders.add(tccl);
        }
        loaders.add(LinaConfiguration.class.getClassLoader());
        for (ClassLoader loader : loaders) {
            try {
                var urls = loader.getResources(normalized);
                while (urls.hasMoreElements()) {
                    URL url = urls.nextElement();
                    if ("file".equalsIgnoreCase(url.getProtocol())) {
                        try {
                            dirs.add(new File(url.toURI()));
                        } catch (URISyntaxException ignored) {
                            // Ignore malformed URI
                        }
                    }
                }
            } catch (java.io.IOException ignored) {
                // Ignore loader enumeration errors
            }
        }
        return dirs;
    }

    private static LinaModuleResolver createDynamicClasspathResolver(List<String> prefixes) {
        String[] arr = prefixes.toArray(new String[0]);
        return path -> {
            ClassLoader tccl = Thread.currentThread().getContextClassLoader();
            if (tccl != null) {
                var resolved = LinaModuleResolver.classpath(tccl, arr).resolve(path);
                if (resolved != null) {
                    return resolved;
                }
            }
            return LinaModuleResolver.classpath(LinaConfiguration.class.getClassLoader(), arr).resolve(path);
        };
    }

    private List<String> effectiveModulePrefixes() {
        List<String> result = new ArrayList<>();
        if (modulePaths != null && !modulePaths.isEmpty()) {
            for (String p : modulePaths) {
                if (p != null) {
                    result.add(p.trim());
                }
            }
        } else {
            // Default to classpath root (src/main/resources) first — matching DataWeave — with 'lina/' fallback.
            result.add("");
            result.add("lina");
        }
        return result;
    }

    private static <V> Map<String, V> createLruCache(int maxSize, java.util.function.Consumer<V> onEvict) {
        return Collections.synchronizedMap(new LinkedHashMap<>(16, 0.75f, true) {
            private static final long serialVersionUID = 1L;

            @Override
            protected boolean removeEldestEntry(Map.Entry<String, V> eldest) {
                if (size() > maxSize) {
                    try {
                        onEvict.accept(eldest.getValue());
                    } catch (RuntimeException ignored) {
                        // Ignore cleanup errors on evicted script
                    }
                    return true;
                }
                return false;
            }
        });
    }

    @Override
    public void dispose() {
        if (wasmCache != null) {
            synchronized (wasmCache) {
                for (LinaScript script : wasmCache.values()) {
                    try {
                        script.close();
                    } catch (RuntimeException ignored) {
                        // Best-effort cleanup
                    }
                }
                wasmCache.clear();
            }
        }
        if (wasmEngine != null) {
            try {
                wasmEngine.close();
            } catch (RuntimeException ignored) {
                // Best-effort cleanup
            }
            wasmEngine = null;
        }
        if (serveCache != null) {
            synchronized (serveCache) {
                for (ServeScript script : serveCache.values()) {
                    try {
                        script.close();
                    } catch (RuntimeException ignored) {
                        // Best-effort cleanup
                    }
                }
                serveCache.clear();
            }
        }
        if (servePool != null) {
            try {
                servePool.close();
            } catch (RuntimeException ignored) {
                // Best-effort cleanup
            }
            servePool = null;
        }
    }

    LinaScript getOrCompileWasm(LinaScriptPreparer.PreparedScript prepared, Long timeoutOverrideMs, Long maxMemoryOverrideBytes) {
        LinaScript cached = wasmCache.get(prepared.cacheKey());
        if (cached != null) {
            return cached;
        }
        LinaLimits compileLimits = buildLimits(timeoutOverrideMs, maxMemoryOverrideBytes);
        LinaScript compiled = wasmEngine.compile(prepared.source(), prepared.scriptName(), compileLimits);
        synchronized (wasmCache) {
            LinaScript existing = wasmCache.get(prepared.cacheKey());
            if (existing != null) {
                compiled.close();
                return existing;
            }
            wasmCache.put(prepared.cacheKey(), compiled);
            return compiled;
        }
    }

    ServeScript getOrCompileServe(LinaScriptPreparer.PreparedScript prepared) {
        ServeScript cached = serveCache.get(prepared.cacheKey());
        if (cached != null && !cached.isClosed()) {
            return cached;
        }
        ServeScript compiled = servePool.compile(prepared.source(), prepared.scriptName());
        synchronized (serveCache) {
            ServeScript existing = serveCache.get(prepared.cacheKey());
            if (existing != null && !existing.isClosed()) {
                compiled.close();
                return existing;
            }
            serveCache.put(prepared.cacheKey(), compiled);
            return compiled;
        }
    }

    LinaLimits buildLimits(Long timeoutOverrideMs, Long maxMemoryOverrideBytes) {
        long timeout = timeoutOverrideMs != null ? timeoutOverrideMs : limitOptions.getTimeoutMs();
        long maxMemory = maxMemoryOverrideBytes != null ? maxMemoryOverrideBytes : limitOptions.getMaxMemoryBytes();
        LinaLimits.Builder builder = LinaLimits.builder()
                .maxCallDepth(Math.max(0L, limitOptions.getMaxCallDepth()))
                .maxSteps(Math.max(0L, limitOptions.getMaxSteps()))
                .maxStringBytes(Math.max(0L, limitOptions.getMaxStringBytes()))
                .maxCollectionLen(Math.max(0L, limitOptions.getMaxCollectionLen()))
                .maxOutputBytes(Math.max(0L, limitOptions.getMaxOutputBytes()))
                .maxJsonDepth(Math.max(0L, limitOptions.getMaxJsonDepth()))
                .maxMemoryBytes(Math.max(0L, maxMemory));
        if (timeout > 0) {
            builder.timeout(Duration.ofMillis(timeout));
        }
        return builder.build();
    }

    LinaRunOptions buildWasmRunOptions(
            String scriptName,
            Map<String, String> perCallProperties,
            Long timeoutOverrideMs,
            Long maxMemoryOverrideBytes,
            List<String> capturedLogs) {
        LinaRunOptions.Builder builder = LinaRunOptions.builder()
                .limits(buildLimits(timeoutOverrideMs, maxMemoryOverrideBytes))
                .untrusted(languageOptions.isUntrusted())
                .logger(LinaMuleBridge.createLogger(scriptName, capturedLogs));

        if (languageOptions.getDefaultTimeZone() != null && !languageOptions.getDefaultTimeZone().isBlank()) {
            builder.timeZone(languageOptions.getDefaultTimeZone().trim());
        }
        if (parsedFixedClock != null) {
            builder.fixedClock(parsedFixedClock);
        }
        if (languageOptions.getRandomSeed() != null) {
            builder.randomSeed(languageOptions.getRandomSeed());
        }

        Map<String, String> mergedProps = mergeProperties(perCallProperties);
        if (!mergedProps.isEmpty()) {
            builder.properties(mergedProps);
        }

        if (resolveMuleProperties && !languageOptions.isUntrusted()) {
            builder.propertyResolver(createMulePropertyResolver());
        }

        return builder.build();
    }

    ServeRunOptions buildServeRunOptions(
            Map<String, String> perCallProperties,
            Long timeoutOverrideMs) {
        ServeRunOptions.Builder builder = ServeRunOptions.builder();
        long timeout = timeoutOverrideMs != null ? timeoutOverrideMs : limitOptions.getTimeoutMs();
        if (timeout > 0) {
            builder.timeout(Duration.ofMillis(timeout));
        }
        if (limitOptions.getMaxSteps() > 0) {
            builder.maxSteps(limitOptions.getMaxSteps());
        }
        if (limitOptions.getMaxCallDepth() > 0) {
            builder.maxCallDepth(limitOptions.getMaxCallDepth());
        }
        if (limitOptions.getMaxStringBytes() > 0) {
            builder.maxStringBytes(limitOptions.getMaxStringBytes());
        }
        if (limitOptions.getMaxCollectionLen() > 0) {
            builder.maxCollectionLen(limitOptions.getMaxCollectionLen());
        }
        if (languageOptions.getDefaultTimeZone() != null && !languageOptions.getDefaultTimeZone().isBlank()) {
            builder.timeZone(languageOptions.getDefaultTimeZone().trim());
        }
        if (parsedFixedClock != null) {
            builder.fixedClock(parsedFixedClock);
        }
        if (languageOptions.getRandomSeed() != null) {
            builder.randomSeed(languageOptions.getRandomSeed());
        }
        Map<String, String> mergedProps = mergeProperties(perCallProperties);
        mergedProps.forEach(builder::property);
        return builder.build();
    }

    private Map<String, String> mergeProperties(Map<String, String> perCallProperties) {
        Map<String, String> merged = new LinkedHashMap<>();
        if (defaultProperties != null) {
            defaultProperties.forEach((k, v) -> {
                if (k != null && v != null) {
                    merged.put(k, v);
                }
            });
        }
        if (perCallProperties != null) {
            perCallProperties.forEach((k, v) -> {
                if (k != null && v != null) {
                    merged.put(k, v);
                }
            });
        }
        return merged;
    }

    private Function<String, String> createMulePropertyResolver() {
        ConfigurationProperties props = this.configurationProperties;
        return key -> {
            if (props != null) {
                try {
                    java.util.Optional<String> resolved = props.resolveStringProperty(key);
                    if (resolved.isPresent()) {
                        return resolved.get();
                    }
                } catch (RuntimeException ignored) {
                    // Fall through to system property lookup
                }
            }
            return System.getProperty(key);
        };
    }

    void requireWasmForStreaming() {
        if (backend != LinaBackendType.WASM) {
            throw new ModuleException(
                    "Streaming transformations require backend=\"WASM\" (constant-memory streaming is provided by the in-process WebAssembly runtime).",
                    LinaErrorType.BACKEND);
        }
    }

    LinaBackendType getBackend() {
        return backend;
    }

    LinaServePool getServePool() {
        return servePool;
    }

    LinaLanguageOptions getLanguageOptions() {
        return languageOptions;
    }

    LinaLimitOptions getLimitOptions() {
        return limitOptions;
    }

    LinaServeOptions getServeOptions() {
        return serveOptions;
    }

    public List<String> getModulePaths() {
        return modulePaths;
    }

    public boolean isResolveMuleProperties() {
        return resolveMuleProperties;
    }

    public Map<String, String> getDefaultProperties() {
        return defaultProperties;
    }
}
