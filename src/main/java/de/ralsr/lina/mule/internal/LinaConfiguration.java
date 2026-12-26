package de.ralsr.lina.mule.internal;

import de.ralsr.lina.mule.api.LinaLanguageOptions;
import de.ralsr.lina.mule.api.LinaLimitOptions;
import de.ralsr.lina.mule.api.LinaServeOptions;
import de.ralsr.lina.serve.JsonProjectionExecutor.Limits;
import de.ralsr.lina.serve.LinaServePool;
import de.ralsr.lina.serve.ServeRunOptions;
import de.ralsr.lina.serve.ServeScript;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.inject.Inject;
import org.mule.runtime.api.component.ConfigurationProperties;
import org.mule.runtime.api.lifecycle.Disposable;
import org.mule.runtime.api.lifecycle.Initialisable;
import org.mule.runtime.api.lifecycle.InitialisationException;
import org.mule.runtime.api.scheduler.Scheduler;
import org.mule.runtime.api.scheduler.SchedulerService;
import org.mule.runtime.extension.api.annotation.Configuration;
import org.mule.runtime.extension.api.annotation.Operations;
import org.mule.runtime.extension.api.annotation.param.Optional;
import org.mule.runtime.extension.api.annotation.param.Parameter;
import org.mule.runtime.extension.api.annotation.param.ParameterGroup;
import org.mule.runtime.extension.api.annotation.param.display.DisplayName;
import org.mule.runtime.extension.api.annotation.param.display.Example;
import org.mule.runtime.extension.api.annotation.param.display.Placement;
import org.mule.runtime.extension.api.annotation.param.display.Summary;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Shared Lina connector configuration ({@code <lina:config>}).
 *
 * <p>Manages the process-isolated native {@link LinaServePool} worker cluster
 * (using the bundled native {@code lina} binary by default), compiled script
 * LRU cache, classpath module resolution, and Mule {@link ConfigurationProperties}
 * bridging for {@code lina::Runtime::prop(...)}.
 */
@Configuration(name = "config")
@Operations(LinaOperations.class)
public class LinaConfiguration implements Initialisable, Disposable {

    private static final Logger LOG = LoggerFactory.getLogger(LinaConfiguration.class);
    private static final Pattern PROP_CALL_PATTERN = Pattern.compile("\\bprop\\s*\\(\\s*[\"']([^\"']+)[\"']\\s*\\)");

    @Inject
    private ConfigurationProperties configurationProperties;

    @Parameter
    @Optional
    @DisplayName("Module Paths")
    @Summary("Application resource directories searched for module imports. Defaults to the application root, then lina/.")
    @Example("modules")
    @Placement(order = 1)
    private List<String> modulePaths;

    @Parameter
    @Optional(defaultValue = "true")
    @DisplayName("Resolve Mule Properties")
    @Summary("Allow scripts calling lina::Runtime::prop(name) to resolve Mule application configuration properties.")
    @Placement(order = 2)
    private boolean resolveMuleProperties = true;

    @Parameter
    @Optional
    @DisplayName("Default Script Properties")
    @Summary("Static key/value properties exposed to lina::Runtime::prop(name) and lina::Runtime::props().")
    @Placement(order = 3)
    private Map<String, String> defaultProperties;

    @ParameterGroup(name = LinaLanguageOptions.TAB)
    private LinaLanguageOptions languageOptions = new LinaLanguageOptions();

    @ParameterGroup(name = LinaLimitOptions.TAB)
    private LinaLimitOptions limitOptions = new LinaLimitOptions();

    @ParameterGroup(name = LinaServeOptions.TAB)
    private LinaServeOptions serveOptions = new LinaServeOptions();

    @Inject
    SchedulerService schedulerService;

    // Removing a queued operation claims its callback for execution, rejection or disposal.
    private final Map<Runnable, Consumer<Throwable>> pending = Collections.synchronizedMap(new IdentityHashMap<>());
    private Scheduler ioScheduler;
    private Limits projectionLimits;
    private volatile LinaServePool servePool;
    private final Map<LinaScriptPreparer.PreparedScript, CachedScript> scriptCache = new ConcurrentHashMap<>();
    private Instant parsedFixedClock;
    private ServeRunOptions configuredOptions;
    private LinaBinaryResolver worker;

    // The cache and each active event own one reference. Eviction must not
    // release a handle still in use by another Mule event.
    static final class CachedScript implements AutoCloseable {
        final ServeScript script;
        final Set<String> referencedPropertyKeys;
        final Map<String, String> mediaTypes;
        private final AtomicInteger references = new AtomicInteger(1);
        private volatile long lastAccess = System.nanoTime();

        CachedScript(ServeScript script) {
            this.script = script;
            Map<String, String> types = new LinkedHashMap<>();
            for (ServeScript.Input input : script.inputs()) {
                types.put(input.name(), input.mediaType());
            }
            this.mediaTypes = Collections.unmodifiableMap(types);
            this.referencedPropertyKeys = extractReferencedPropertyKeys(script.source());
        }

        // An eviction may race the lookup. Never resurrect a released handle.
        boolean retain() {
            int count;
            do {
                count = references.get();
                if (count == 0) {
                    return false;
                }
            } while (!references.compareAndSet(count, count + 1));
            lastAccess = System.nanoTime();
            return true;
        }

        @Override
        public void close() {
            if (references.decrementAndGet() == 0) {
                script.close();
            }
        }
    }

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

        parsedFixedClock = null;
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

        try {
            // Only reuse these immutable settings for calls with no property
            // resolution or overrides. Rebuild them on reinitialization.
            configuredOptions = options(Set.of(), null, null, null);
            projectionLimits = limits(null, null);
            worker = LinaBinaryResolver.resolve(serveOptions.getServeBinary());
            servePool = startServePool(worker.path().toString());
            synchronized (pending) {
                ioScheduler = schedulerService.ioScheduler();
            }
            LOG.info("Initialized Lina with {} worker processes using {}", servePool.size(), worker.path());
        } catch (IOException | RuntimeException e) {
            dispose();
            throw new InitialisationException(e, this);
        }
    }

    private LinaServePool startServePool(String binaryPath) {
        LinaServePool.Builder builder = LinaServePool.builder()
                .binary(binaryPath)
                .env("LINA_PATH", "") // Use only module roots configured for this application.
                .size(Math.max(1, serveOptions.getServePoolSize()))
                .requestTimeout(Duration.ofMillis(Math.max(1000L, serveOptions.getServeRequestTimeoutMs())))
                .borrowTimeout(Duration.ofMillis(Math.max(0L, serveOptions.getServeBorrowTimeoutMs())))
                .retries(Math.max(0, serveOptions.getServeRetries()));

        List<String> args = new ArrayList<>();
        if (languageOptions.isUntrusted()) {
            args.add("--untrusted");
        }
        if (limitOptions.getMaxMemoryBytes() > 0) {
            args.add("--max-memory");
            args.add(String.valueOf(limitOptions.getMaxMemoryBytes()));
        }
        if (limitOptions.getMaxOutputBytes() > 0) {
            args.add("--max-output-size");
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
        // A packaged Mule app expands src/main/resources directly under app.home.
        // Its plugin classloader may only expose individual files, not directories.
        String home = resolveMuleProperty("app.home");
        if (home != null && !home.isBlank()) {
            Path root = Path.of(home).toAbsolutePath().normalize();
            for (String prefix : effectiveModulePrefixes()) {
                Path directory = root.resolve(prefix).normalize();
                if (!directory.startsWith(root)) {
                    throw new IllegalArgumentException("Module path must be inside the application: " + prefix);
                }
                if (Files.isDirectory(directory)) {
                    dirs.add(directory.toString());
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
    }

    private List<String> effectiveModulePrefixes() {
        return modulePaths == null || modulePaths.isEmpty() ? List.of("", "lina") : modulePaths;
    }

    @Override
    public void dispose() {
        Scheduler scheduler;
        List<Consumer<Throwable>> cancelled;
        synchronized (pending) {
            scheduler = ioScheduler;
            ioScheduler = null;
            cancelled = List.copyOf(pending.values());
            pending.clear();
        }
        for (var reject : cancelled) {
            try {
                reject.accept(new RejectedExecutionException("Lina configuration disposed"));
            } catch (Throwable failure) {
                LOG.warn("Failed to notify a cancelled Lina operation", failure);
            }
        }
        if (scheduler != null) {
            scheduler.stop();
        }
        synchronized (scriptCache) {
            scriptCache.values().forEach(CachedScript::close);
            scriptCache.clear();
        }
        try {
            if (servePool != null) {
                servePool.close();
                servePool = null;
            }
        } finally {
            if (worker != null) {
                worker.close();
                worker = null;
            }
        }
    }

    void executeIo(Runnable task, Consumer<Throwable> reject) {
        Scheduler scheduler;
        synchronized (pending) {
            scheduler = ioScheduler;
            if (scheduler != null) {
                pending.put(task, reject);
            }
        }
        if (scheduler == null) {
            reject.accept(new RejectedExecutionException("Lina configuration disposed"));
            return;
        }
        try {
            scheduler.execute(() -> {
                if (pending.remove(task) != null) {
                    task.run();
                }
            });
        } catch (Throwable failure) {
            // Inline execution may already have completed before execute throws.
            if (pending.remove(task) != null) {
                reject.accept(failure);
            }
        }
    }

    CachedScript getCachedIfPresent(LinaScriptPreparer.PreparedScript prepared) {
        CachedScript entry = scriptCache.get(prepared);
        return entry != null && entry.retain() ? entry : null;
    }

    CachedScript getOrCompile(LinaScriptPreparer.PreparedScript prepared) {
        CachedScript hit = getCachedIfPresent(prepared);
        if (hit != null) {
            return hit;
        }
        // Only misses serialize. Scan for the LRU on eviction so a hit never
        // has to reorder a shared list or wait behind a worker compilation.
        synchronized (scriptCache) {
            hit = getCachedIfPresent(prepared);
            if (hit != null) {
                return hit;
            }
            var entry = new CachedScript(servePool.compile(prepared.source(), prepared.scriptName()));
            if (scriptCache.size() >= Math.max(1, limitOptions.getScriptCacheSize())) {
                var oldest = scriptCache.entrySet().stream()
                        .min(java.util.Comparator.comparingLong(e -> e.getValue().lastAccess)).orElseThrow();
                scriptCache.remove(oldest.getKey()).close();
            }
            entry.retain();
            scriptCache.put(prepared, entry);
            return entry;
        }
    }

    Limits projectionLimits(Long timeoutMs, Long maxMemoryBytes) {
        return timeoutMs == null && maxMemoryBytes == null ? projectionLimits : limits(timeoutMs, maxMemoryBytes);
    }

    private Limits limits(Long timeoutMs, Long maxMemoryBytes) {
        if (parsedFixedClock != null || languageOptions.getRandomSeed() != null || languageOptions.isUntrusted()
                || !"UTC".equals(languageOptions.getDefaultTimeZone())) {
            return null;
        }
        var options = limitOptions;
        long timeout = timeoutMs != null ? timeoutMs : options.getTimeoutMs();
        // A zero per-call override leaves the worker's command-line memory cap in force.
        long memory = maxMemoryBytes != null && maxMemoryBytes > 0 ? maxMemoryBytes : options.getMaxMemoryBytes();
        var defaults = Limits.defaults();
        return new Limits(defaults.maxInlineBytes(),
                (int) Math.min(defaults.maxOutputBytes(), positive(options.getMaxOutputBytes(), defaults.maxOutputBytes())),
                (int) Math.min(Integer.MAX_VALUE, positive(options.getMaxJsonDepth(), defaults.maxJsonDepth())),
                options.getMaxSteps(), options.getMaxCollectionLen(), options.getMaxStringBytes(),
                memory, options.getMaxCallDepth(), timeout);
    }

    private static long positive(long configured, long otherwise) {
        return configured > 0 ? configured : otherwise;
    }

    ServeRunOptions buildRunOptions(
            Set<String> referencedPropertyKeys,
            Map<String, String> perCallProperties,
            Long timeoutOverrideMs,
            Long maxMemoryOverrideBytes) {
        if (configuredOptions != null && timeoutOverrideMs == null && maxMemoryOverrideBytes == null
                && (perCallProperties == null || perCallProperties.isEmpty())
                && (referencedPropertyKeys == null || referencedPropertyKeys.isEmpty())
                && (defaultProperties == null || defaultProperties.isEmpty())) {
            return configuredOptions;
        }
        return options(referencedPropertyKeys, perCallProperties, timeoutOverrideMs, maxMemoryOverrideBytes);
    }

    private ServeRunOptions options(Set<String> referencedPropertyKeys,
            Map<String, String> perCallProperties, Long timeoutOverrideMs, Long maxMemoryOverrideBytes) {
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
        if (limitOptions.getMaxOutputBytes() > 0) {
            builder.maxOutputBytes(limitOptions.getMaxOutputBytes());
        }
        if (limitOptions.getMaxJsonDepth() > 0) {
            builder.maxJsonDepth(limitOptions.getMaxJsonDepth());
        }
        long maxMemory = maxMemoryOverrideBytes != null ? maxMemoryOverrideBytes : limitOptions.getMaxMemoryBytes();
        if (maxMemory > 0) {
            builder.maxMemoryBytes(maxMemory);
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
        Map<String, String> mergedProps = mergeProperties(referencedPropertyKeys, perCallProperties);
        mergedProps.forEach(builder::property);
        return builder.build();
    }

    private Map<String, String> mergeProperties(
            Set<String> referencedPropertyKeys,
            Map<String, String> perCallProperties) {
        Map<String, String> merged = new LinkedHashMap<>();
        if (resolveMuleProperties && !languageOptions.isUntrusted() && referencedPropertyKeys != null) {
            for (String key : referencedPropertyKeys) {
                String val = resolveMuleProperty(key);
                if (val != null) {
                    merged.put(key, val);
                }
            }
        }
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

    private String resolveMuleProperty(String key) {
        ConfigurationProperties props = this.configurationProperties;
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
    }

    private static Set<String> extractReferencedPropertyKeys(String source) {
        if (source == null || !source.contains("prop")) {
            return Set.of();
        }
        Set<String> keys = new LinkedHashSet<>();
        Matcher matcher = PROP_CALL_PATTERN.matcher(source);
        while (matcher.find()) {
            keys.add(matcher.group(1));
        }
        return keys.isEmpty() ? Set.of() : Collections.unmodifiableSet(keys);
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
