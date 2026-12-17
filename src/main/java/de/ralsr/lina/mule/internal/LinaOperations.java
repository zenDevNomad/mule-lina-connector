package de.ralsr.lina.mule.internal;

import static org.mule.runtime.api.meta.ExpressionSupport.NOT_SUPPORTED;
import static org.mule.runtime.extension.api.annotation.param.MediaType.ANY;

import de.ralsr.lina.LinaInput;
import de.ralsr.lina.LinaResult;
import de.ralsr.lina.LinaRunInfo;
import de.ralsr.lina.LinaRunOptions;
import de.ralsr.lina.LinaScript;
import de.ralsr.lina.mule.api.LinaBackendType;
import de.ralsr.lina.mule.api.LinaErrorType;
import de.ralsr.lina.mule.api.LinaMetadata;
import de.ralsr.lina.mule.api.LinaValidationResult;
import de.ralsr.lina.serve.ServeLog;
import de.ralsr.lina.serve.ServeResult;
import de.ralsr.lina.serve.ServeRunOptions;
import de.ralsr.lina.serve.ServeScript;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.mule.runtime.api.meta.model.display.PathModel;
import org.mule.runtime.api.metadata.MediaType;
import org.mule.runtime.api.metadata.TypedValue;
import org.mule.runtime.api.streaming.bytes.CursorStreamProvider;
import org.mule.runtime.extension.api.annotation.Expression;
import org.mule.runtime.extension.api.annotation.error.Throws;
import org.mule.runtime.extension.api.annotation.metadata.OutputResolver;
import org.mule.runtime.extension.api.annotation.param.Config;
import org.mule.runtime.extension.api.annotation.param.Content;
import org.mule.runtime.extension.api.annotation.param.Optional;
import org.mule.runtime.extension.api.annotation.param.display.DisplayName;
import org.mule.runtime.extension.api.annotation.param.display.Example;
import org.mule.runtime.extension.api.annotation.param.display.Path;
import org.mule.runtime.extension.api.annotation.param.display.Placement;
import org.mule.runtime.extension.api.annotation.param.display.Summary;
import org.mule.runtime.extension.api.annotation.param.display.Text;
import org.mule.runtime.extension.api.exception.ModuleException;
import org.mule.runtime.extension.api.runtime.operation.Result;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Operations exposed by the Mule 4 Lina connector:
 *
 * <ul>
 *   <li>{@link #transform} — drop-in transformation component (inline script or classpath {@code .lina} file)</li>
 *   <li>{@link #transformVariables} — multi-target transformation returning a map of named outputs in one step</li>
 *   <li>{@link #streamTransform} — constant-memory streaming {@code InputStream -> InputStream} transformation</li>
 *   <li>{@link #check} — payload validation and static script checking</li>
 * </ul>
 */
public class LinaOperations {

    private static final Logger SCRIPT_LOGGER = LoggerFactory.getLogger("de.ralsr.lina.script");
    private static final int STREAM_SPILL_THRESHOLD_BYTES = 2 * 1024 * 1024; // 2 MiB

    /**
     * Transforms the Mule payload (with optional attributes, flow variables,
     * and additional named inputs) using an inline Lina script or a classpath
     * {@code .lina} file.
     */
    @org.mule.runtime.extension.api.annotation.param.MediaType(value = ANY, strict = false)
    @DisplayName("Transform")
    @Summary("Run a Lina transformation (inline script or .lina classpath file) against the Mule payload, attributes, and variables.")
    @Throws(LinaErrorProvider.class)
    public Result<InputStream, LinaMetadata> transform(
            @Config LinaConfiguration config,

            @Optional
            @Text
            @Expression(NOT_SUPPORTED)
            @DisplayName("Lina Script")
            @Summary("Inline Lina transformation script. If '---' is omitted and auto-header is enabled, '%lina' and 'output' headers are prepended automatically.")
            @Example("%lina 0.1\noutput application/json\n---\n{\n  id: payload.id,\n  total: payload.items reduce ((item, acc = 0) -> acc + item.price)\n}")
            @Placement(order = 1)
            String script,

            @Optional
            @Path(type = PathModel.Type.FILE, location = PathModel.Location.EMBEDDED, acceptedFileExtensions = "lina")
            @DisplayName("Script Resource (.lina)")
            @Summary("Classpath path to a .lina script file (e.g. 'lina/orders.lina'). Ideal in Anypoint Code Builder with the Lina VS Code LSP extension.")
            @Example("lina/orders.lina")
            @Placement(order = 2)
            String scriptResource,

            @Optional(defaultValue = "#[payload]")
            @Content(primary = true)
            @DisplayName("Payload")
            @Summary("Input value bound to 'payload' inside the Lina script (defaults to Mule's current payload, preserving its MIME type).")
            @Placement(tab = "Inputs", order = 1)
            TypedValue<Object> payload,

            @Optional
            @DisplayName("Attributes")
            @Summary("Optional value bound to 'attributes' in the Lina script (e.g. #[attributes]).")
            @Example("#[attributes]")
            @Placement(tab = "Inputs", order = 2)
            TypedValue<Object> attributes,

            @Optional
            @DisplayName("Variables")
            @Summary("Optional map of flow variables bound to 'vars' in the Lina script (e.g. #[vars]).")
            @Example("#[vars]")
            @Placement(tab = "Inputs", order = 3)
            TypedValue<Object> vars,

            @Optional
            @DisplayName("Additional Inputs")
            @Summary("Extra named inputs bound directly by key name in the Lina script (e.g. { customers: vars.customers }).")
            @Placement(tab = "Inputs", order = 4)
            Map<String, Object> extraInputs,

            @Optional
            @DisplayName("Properties")
            @Summary("Per-call properties exposed to lina::Runtime::prop(name), overriding config defaults.")
            @Placement(tab = "Inputs", order = 5)
            Map<String, String> properties,

            @Optional
            @DisplayName("Output Media Type Override")
            @Summary("Optional output media type overriding the script's output directive (e.g. application/csv, application/xml, application/json).")
            @Example("application/json")
            @Placement(tab = Placement.ADVANCED_TAB, order = 1)
            String outputMediaType,

            @Optional
            @DisplayName("Timeout Override (ms)")
            @Summary("Optional per-operation execution timeout in milliseconds.")
            @Placement(tab = Placement.ADVANCED_TAB, order = 2)
            Long timeoutMs,

            @Optional
            @DisplayName("Max Memory Override (bytes)")
            @Summary("Optional per-operation heap memory limit in bytes (WASM backend).")
            @Placement(tab = Placement.ADVANCED_TAB, order = 3)
            Long maxMemoryBytes) {

        long startNanos = System.nanoTime();
        LinaScriptPreparer.PreparedScript prepared = LinaScriptPreparer.prepare(
                script, scriptResource, outputMediaType, config.getLanguageOptions());

        List<String> capturedLogs = config.getLanguageOptions().isCaptureLogsInAttributes()
                ? new ArrayList<>()
                : null;

        try {
            if (config.getBackend() == LinaBackendType.WASM) {
                LinaScript compiled = config.getOrCompileWasm(prepared, timeoutMs, maxMemoryBytes);
                Map<String, LinaInput> inputs = buildInputs(
                        payload, attributes, vars, extraInputs, declaredInputMediaTypes(compiled), true);
                LinaRunOptions runOptions = config.buildWasmRunOptions(
                        prepared.scriptName(), properties, timeoutMs, maxMemoryBytes, capturedLogs);
                LinaResult result = compiled.run(inputs, runOptions);

                byte[] outputBytes = result.bytes();
                String resolvedMime = result.mediaType();
                long elapsedMs = elapsedMs(startNanos);

                LinaMetadata metadata = new LinaMetadata(
                        resolvedMime,
                        elapsedMs,
                        prepared.scriptName(),
                        LinaBackendType.WASM.name(),
                        false,
                        outputBytes.length,
                        capturedLogs);

                return Result.<InputStream, LinaMetadata>builder()
                        .output(new ByteArrayInputStream(outputBytes))
                        .mediaType(LinaMuleBridge.toMuleMediaType(resolvedMime))
                        .length(outputBytes.length)
                        .attributes(metadata)
                        .build();
            } else {
                ServeScript compiled = config.getOrCompileServe(prepared);
                Map<String, LinaInput> inputs = buildInputs(
                        payload, attributes, vars, extraInputs, declaredServeInputMediaTypes(compiled), false);
                ServeRunOptions runOptions = config.buildServeRunOptions(properties, timeoutMs);
                ServeResult result = config.getServePool().run(compiled, inputs, runOptions);

                forwardServeLogs(prepared.scriptName(), result.logs(), capturedLogs);
                byte[] outputBytes = result.bytes();
                String resolvedMime = result.mediaType();
                long elapsedMs = elapsedMs(startNanos);

                LinaMetadata metadata = new LinaMetadata(
                        resolvedMime,
                        elapsedMs,
                        prepared.scriptName(),
                        LinaBackendType.SERVE.name(),
                        false,
                        outputBytes.length,
                        capturedLogs);

                return Result.<InputStream, LinaMetadata>builder()
                        .output(new ByteArrayInputStream(outputBytes))
                        .mediaType(LinaMuleBridge.toMuleMediaType(resolvedMime))
                        .length(outputBytes.length)
                        .attributes(metadata)
                        .build();
            }
        } catch (Throwable error) {
            throw LinaMuleBridge.toModuleException(error);
        }
    }

    /**
     * Multi-target transform: evaluates multiple named Lina scripts against the
     * same Mule inputs in a single operation and returns a map of results.
     */
    @org.mule.runtime.extension.api.annotation.param.MediaType(value = "application/java", strict = false)
    @OutputResolver(output = LinaTargetsOutputResolver.class)
    @DisplayName("Transform Multiple Targets")
    @Summary("Evaluate multiple named Lina scripts (inline or classpath:path.lina) against the same inputs in one step, returning a Map keyed by target name.")
    @Throws(LinaErrorProvider.class)
    public Result<Map<String, Object>, LinaMetadata> transformVariables(
            @Config LinaConfiguration config,

            @DisplayName("Target Scripts")
            @Summary("Map of target name -> inline Lina script or 'classpath:path/to/file.lina'.")
            @Placement(order = 1)
            Map<String, String> targets,

            @Optional(defaultValue = "#[payload]")
            @Content(primary = true)
            @DisplayName("Payload")
            @Summary("Input value bound to 'payload' for every target script.")
            @Placement(tab = "Inputs", order = 1)
            TypedValue<Object> payload,

            @Optional
            @DisplayName("Attributes")
            @Summary("Optional value bound to 'attributes' for every target script.")
            @Placement(tab = "Inputs", order = 2)
            TypedValue<Object> attributes,

            @Optional
            @DisplayName("Variables")
            @Summary("Optional flow variables bound to 'vars' for every target script.")
            @Placement(tab = "Inputs", order = 3)
            TypedValue<Object> vars,

            @Optional
            @DisplayName("Additional Inputs")
            @Summary("Extra named inputs bound directly by key name for every target script.")
            @Placement(tab = "Inputs", order = 4)
            Map<String, Object> extraInputs,

            @Optional
            @DisplayName("Properties")
            @Summary("Per-call properties exposed to lina::Runtime::prop(name).")
            @Placement(tab = "Inputs", order = 5)
            Map<String, String> properties,

            @Optional(defaultValue = "true")
            @DisplayName("Evaluate Targets as Java Values")
            @Summary("When true (WASM backend), each target is returned as native Java Maps/Lists/primitives so downstream expressions can access #[payload.targetName.field] directly. When false, returns formatted text strings.")
            @Placement(tab = Placement.ADVANCED_TAB, order = 1)
            boolean evaluateAsJavaValues,

            @Optional
            @DisplayName("Timeout Override (ms)")
            @Summary("Optional timeout per target script in milliseconds.")
            @Placement(tab = Placement.ADVANCED_TAB, order = 2)
            Long timeoutMs) {

        if (targets == null || targets.isEmpty()) {
            throw new ModuleException("At least one target script must be provided in 'targets'.", LinaErrorType.BACKEND);
        }

        long startNanos = System.nanoTime();
        List<String> capturedLogs = config.getLanguageOptions().isCaptureLogsInAttributes()
                ? new ArrayList<>()
                : null;
        Map<String, Object> outputs = new LinkedHashMap<>(targets.size());
        long totalBytes = 0L;

        try {
            for (Map.Entry<String, String> entry : targets.entrySet()) {
                String targetName = entry.getKey();
                LinaScriptPreparer.PreparedScript prepared = LinaScriptPreparer.prepareTarget(
                        targetName, entry.getValue(), null, config.getLanguageOptions());

                if (config.getBackend() == LinaBackendType.WASM) {
                    LinaScript compiled = config.getOrCompileWasm(prepared, timeoutMs, null);
                    Map<String, LinaInput> inputs = buildInputs(
                            payload, attributes, vars, extraInputs, declaredInputMediaTypes(compiled), true);
                    LinaRunOptions runOptions = config.buildWasmRunOptions(
                            prepared.scriptName(), properties, timeoutMs, null, capturedLogs);

                    if (evaluateAsJavaValues) {
                        Object value = compiled.evaluate(inputs, runOptions);
                        outputs.put(targetName, value);
                    } else {
                        LinaResult result = compiled.run(inputs, runOptions);
                        totalBytes += result.bytes().length;
                        outputs.put(targetName, result.text());
                    }
                } else {
                    ServeScript compiled = config.getOrCompileServe(prepared);
                    Map<String, LinaInput> inputs = buildInputs(
                            payload, attributes, vars, extraInputs, declaredServeInputMediaTypes(compiled), false);
                    ServeRunOptions runOptions = config.buildServeRunOptions(properties, timeoutMs);
                    ServeResult result = config.getServePool().run(compiled, inputs, runOptions);
                    forwardServeLogs(prepared.scriptName(), result.logs(), capturedLogs);
                    totalBytes += result.bytes().length;
                    outputs.put(targetName, result.text());
                }
            }

            LinaMetadata metadata = new LinaMetadata(
                    "application/java",
                    elapsedMs(startNanos),
                    "targets[" + String.join(",", targets.keySet()) + "]",
                    config.getBackend().name(),
                    false,
                    totalBytes,
                    capturedLogs);

            return Result.<Map<String, Object>, LinaMetadata>builder()
                    .output(outputs)
                    .mediaType(MediaType.APPLICATION_JAVA)
                    .attributes(metadata)
                    .build();
        } catch (Throwable error) {
            throw LinaMuleBridge.toModuleException(error);
        }
    }

    /**
     * Constant-memory streaming transformation ({@code InputStream -> InputStream})
     * using Lina's streaming pipeline engine over JSON arrays, NDJSON, CSV, or XML.
     */
    @org.mule.runtime.extension.api.annotation.param.MediaType(value = ANY, strict = false)
    @DisplayName("Stream Transform")
    @Summary("Run a constant-memory streaming Lina transformation over large JSON, NDJSON, CSV, or XML streams (WASM backend).")
    @Throws(LinaErrorProvider.class)
    public Result<InputStream, LinaMetadata> streamTransform(
            @Config LinaConfiguration config,

            @Optional
            @Text
            @Expression(NOT_SUPPORTED)
            @DisplayName("Lina Script")
            @Summary("Inline streaming-capable Lina script (e.g. map/filter/reduce pipeline over payload).")
            @Placement(order = 1)
            String script,

            @Optional
            @Path(type = PathModel.Type.FILE, location = PathModel.Location.EMBEDDED, acceptedFileExtensions = "lina")
            @DisplayName("Script Resource (.lina)")
            @Summary("Classpath path to a streaming .lina script file.")
            @Example("lina/stream-orders.lina")
            @Placement(order = 2)
            String scriptResource,

            @Optional(defaultValue = "#[payload]")
            @Content(primary = true)
            @DisplayName("Payload Stream")
            @Summary("Streaming input payload (InputStream, byte[], or String; defaults to Mule's current payload).")
            @Placement(tab = "Inputs", order = 1)
            TypedValue<Object> payload,

            @Optional
            @DisplayName("Input Media Type Override")
            @Summary("Explicit input media type (e.g. application/json, application/csv, application/x-ndjson) if Mule's payload does not declare one.")
            @Example("application/csv")
            @Placement(tab = "Inputs", order = 2)
            String inputMediaType,

            @Optional
            @DisplayName("Attributes")
            @Summary("Optional value bound to 'attributes' in the Lina script.")
            @Placement(tab = "Inputs", order = 3)
            TypedValue<Object> attributes,

            @Optional
            @DisplayName("Variables")
            @Summary("Optional flow variables bound to 'vars' in the Lina script.")
            @Placement(tab = "Inputs", order = 4)
            TypedValue<Object> vars,

            @Optional
            @DisplayName("Additional Inputs")
            @Summary("Extra named inputs bound directly by key name in the Lina script.")
            @Placement(tab = "Inputs", order = 5)
            Map<String, Object> extraInputs,

            @Optional
            @DisplayName("Properties")
            @Summary("Per-call properties exposed to lina::Runtime::prop(name).")
            @Placement(tab = "Inputs", order = 6)
            Map<String, String> properties,

            @Optional
            @DisplayName("Output Media Type Override")
            @Summary("Optional output media type overriding the script's output directive.")
            @Placement(tab = Placement.ADVANCED_TAB, order = 1)
            String outputMediaType,

            @Optional
            @DisplayName("Timeout Override (ms)")
            @Summary("Optional execution timeout in milliseconds.")
            @Placement(tab = Placement.ADVANCED_TAB, order = 2)
            Long timeoutMs,

            @Optional
            @DisplayName("Max Memory Override (bytes)")
            @Summary("Optional heap memory limit in bytes.")
            @Placement(tab = Placement.ADVANCED_TAB, order = 3)
            Long maxMemoryBytes) {

        config.requireWasmForStreaming();
        long startNanos = System.nanoTime();
        LinaScriptPreparer.PreparedScript prepared = LinaScriptPreparer.prepare(
                script, scriptResource, outputMediaType, config.getLanguageOptions());

        List<String> capturedLogs = config.getLanguageOptions().isCaptureLogsInAttributes()
                ? new ArrayList<>()
                : null;

        LinaMuleBridge.ThresholdOutputStream buffer =
                new LinaMuleBridge.ThresholdOutputStream(STREAM_SPILL_THRESHOLD_BYTES);

        try {
            LinaScript compiled = config.getOrCompileWasm(prepared, timeoutMs, maxMemoryBytes);
            Map<String, String> declared = declaredInputMediaTypes(compiled);

            // Non-payload inputs are passed as regular LinaInputs
            Map<String, LinaInput> otherInputs = new LinkedHashMap<>();
            if (attributes != null && attributes.getValue() != null) {
                otherInputs.put("attributes",
                        LinaMuleBridge.toLinaInput("attributes", attributes, declared.get("attributes"), true));
            }
            if (vars != null && vars.getValue() != null) {
                otherInputs.put("vars",
                        LinaMuleBridge.toLinaInput("vars", vars, declared.get("vars"), true));
            }
            if (extraInputs != null) {
                for (Map.Entry<String, Object> entry : extraInputs.entrySet()) {
                    if ("payload".equals(entry.getKey())) {
                        continue;
                    }
                    otherInputs.put(entry.getKey(),
                            LinaMuleBridge.toLinaInput(entry.getKey(), entry.getValue(), null, declared.get(entry.getKey()), true));
                }
            }

            InputStream payloadStream = toInputStream(payload);

            String effectiveInputMime = (inputMediaType != null && !inputMediaType.isBlank())
                    ? inputMediaType.trim()
                    : LinaMuleBridge.resolveStructuredMediaType(
                            payload != null && payload.getDataType() != null ? payload.getDataType().getMediaType() : null,
                            declared.get("payload"));

            LinaRunOptions runOptions = config.buildWasmRunOptions(
                    prepared.scriptName(), properties, timeoutMs, maxMemoryBytes, capturedLogs);

            LinaRunInfo runInfo = compiled.run(otherInputs, payloadStream, effectiveInputMime, buffer, runOptions);
            InputStream outputStream = buffer.toInputStream();
            long elapsedMs = elapsedMs(startNanos);

            LinaMetadata metadata = new LinaMetadata(
                    runInfo.mediaType(),
                    elapsedMs,
                    prepared.scriptName(),
                    LinaBackendType.WASM.name(),
                    runInfo.streamed(),
                    buffer.totalBytes(),
                    capturedLogs);

            return Result.<InputStream, LinaMetadata>builder()
                    .output(outputStream)
                    .mediaType(LinaMuleBridge.toMuleMediaType(runInfo.mediaType()))
                    .length(buffer.totalBytes())
                    .attributes(metadata)
                    .build();
        } catch (IOException io) {
            buffer.cleanupOnError();
            throw new ModuleException("Streaming Lina I/O failed: " + io.getMessage(), LinaErrorType.BACKEND, io);
        } catch (Throwable error) {
            buffer.cleanupOnError();
            throw LinaMuleBridge.toModuleException(error);
        }
    }

    /**
     * Validates a payload against a Lina script/type contract, or performs
     * static compile-only verification of a script.
     */
    @org.mule.runtime.extension.api.annotation.param.MediaType(value = "application/java", strict = false)
    @DisplayName("Check / Validate")
    @Summary("Validate a payload against a Lina script or type contract, or statically check a script.")
    @Throws(LinaErrorProvider.class)
    public LinaValidationResult check(
            @Config LinaConfiguration config,

            @Optional
            @Text
            @Expression(NOT_SUPPORTED)
            @DisplayName("Lina Script")
            @Summary("Inline Lina validation or contract script.")
            @Placement(order = 1)
            String script,

            @Optional
            @Path(type = PathModel.Type.FILE, location = PathModel.Location.EMBEDDED, acceptedFileExtensions = "lina")
            @DisplayName("Script Resource (.lina)")
            @Summary("Classpath path to a .lina validation script.")
            @Placement(order = 2)
            String scriptResource,

            @Optional(defaultValue = "#[payload]")
            @Content(primary = true)
            @DisplayName("Payload")
            @Summary("Payload to validate (ignored when compileOnly=true).")
            @Placement(tab = "Inputs", order = 1)
            TypedValue<Object> payload,

            @Optional
            @DisplayName("Attributes")
            @Summary("Optional value bound to 'attributes'.")
            @Placement(tab = "Inputs", order = 2)
            TypedValue<Object> attributes,

            @Optional
            @DisplayName("Variables")
            @Summary("Optional flow variables bound to 'vars'.")
            @Placement(tab = "Inputs", order = 3)
            TypedValue<Object> vars,

            @Optional
            @DisplayName("Additional Inputs")
            @Summary("Extra named inputs bound directly by key name.")
            @Placement(tab = "Inputs", order = 4)
            Map<String, Object> extraInputs,

            @Optional
            @DisplayName("Properties")
            @Summary("Per-call properties exposed to lina::Runtime::prop(name).")
            @Placement(tab = "Inputs", order = 5)
            Map<String, String> properties,

            @Optional(defaultValue = "false")
            @DisplayName("Compile Only")
            @Summary("When true, compiles and type-checks the script without executing it against payload.")
            @Placement(tab = Placement.ADVANCED_TAB, order = 1)
            boolean compileOnly,

            @Optional(defaultValue = "true")
            @DisplayName("Fail On Error")
            @Summary("When true (default), raises a typed LINA:* error on failure. When false, returns LinaValidationResult with valid=false.")
            @Placement(tab = Placement.ADVANCED_TAB, order = 2)
            boolean failOnError,

            @Optional
            @DisplayName("Timeout Override (ms)")
            @Summary("Optional timeout in milliseconds.")
            @Placement(tab = Placement.ADVANCED_TAB, order = 3)
            Long timeoutMs) {

        long startNanos = System.nanoTime();
        LinaScriptPreparer.PreparedScript prepared = LinaScriptPreparer.prepare(
                script, scriptResource, null, config.getLanguageOptions());

        try {
            if (config.getBackend() == LinaBackendType.WASM) {
                LinaScript compiled = config.getOrCompileWasm(prepared, timeoutMs, null);
                List<String> inputNames = compiled.inputs().stream().map(LinaScript.Input::name).toList();

                if (!compileOnly) {
                    Map<String, LinaInput> inputs = buildInputs(
                            payload, attributes, vars, extraInputs, declaredInputMediaTypes(compiled), true);
                    LinaRunOptions runOptions = config.buildWasmRunOptions(
                            prepared.scriptName(), properties, timeoutMs, null, null);
                    compiled.run(inputs, runOptions);
                }

                return new LinaValidationResult(
                        true,
                        compiled.outputMediaType(),
                        inputNames,
                        elapsedMs(startNanos),
                        LinaBackendType.WASM.name(),
                        prepared.scriptName(),
                        compileOnly ? "Script compiled successfully." : "Validation passed.");
            } else {
                ServeScript compiled = config.getOrCompileServe(prepared);
                List<String> inputNames = compiled.inputs().stream().map(ServeScript.Input::name).toList();

                if (!compileOnly) {
                    Map<String, LinaInput> inputs = buildInputs(
                            payload, attributes, vars, extraInputs, declaredServeInputMediaTypes(compiled), false);
                    ServeRunOptions runOptions = config.buildServeRunOptions(properties, timeoutMs);
                    config.getServePool().run(compiled, inputs, runOptions);
                }

                return new LinaValidationResult(
                        true,
                        compiled.outputMediaType(),
                        inputNames,
                        elapsedMs(startNanos),
                        LinaBackendType.SERVE.name(),
                        prepared.scriptName(),
                        compileOnly ? "Script compiled successfully." : "Validation passed.");
            }
        } catch (Throwable error) {
            ModuleException mapped = LinaMuleBridge.toModuleException(error);
            if (failOnError) {
                throw mapped;
            }
            return new LinaValidationResult(
                    false,
                    null,
                    List.of(),
                    elapsedMs(startNanos),
                    config.getBackend().name(),
                    prepared.scriptName(),
                    mapped.getMessage());
        }
    }

    private static Map<String, LinaInput> buildInputs(
            TypedValue<Object> payload,
            TypedValue<Object> attributes,
            TypedValue<Object> vars,
            Map<String, Object> extraInputs,
            Map<String, String> declaredMediaTypes,
            boolean allowNativeValues) {
        Map<String, LinaInput> inputs = new LinkedHashMap<>();
        inputs.put("payload",
                LinaMuleBridge.toLinaInput("payload", payload, declaredMediaTypes.get("payload"), allowNativeValues));
        if (attributes != null && attributes.getValue() != null) {
            inputs.put("attributes",
                    LinaMuleBridge.toLinaInput("attributes", attributes, declaredMediaTypes.get("attributes"), allowNativeValues));
        }
        if (vars != null && vars.getValue() != null) {
            inputs.put("vars",
                    LinaMuleBridge.toLinaInput("vars", vars, declaredMediaTypes.get("vars"), allowNativeValues));
        }
        if (extraInputs != null) {
            for (Map.Entry<String, Object> entry : extraInputs.entrySet()) {
                if (entry.getKey() != null) {
                    inputs.put(entry.getKey(), LinaMuleBridge.toLinaInput(
                            entry.getKey(), entry.getValue(), null, declaredMediaTypes.get(entry.getKey()), allowNativeValues));
                }
            }
        }
        return inputs;
    }

    private static Map<String, String> declaredInputMediaTypes(LinaScript script) {
        Map<String, String> map = new LinkedHashMap<>();
        for (LinaScript.Input input : script.inputs()) {
            if (input.mediaType() != null) {
                map.put(input.name(), input.mediaType());
            }
        }
        return map;
    }

    private static Map<String, String> declaredServeInputMediaTypes(ServeScript script) {
        Map<String, String> map = new LinkedHashMap<>();
        for (ServeScript.Input input : script.inputs()) {
            if (input.mediaType() != null) {
                map.put(input.name(), input.mediaType());
            }
        }
        return map;
    }

    private static void forwardServeLogs(String scriptName, List<ServeLog> logs, List<String> capturedLogs) {
        if (logs == null || logs.isEmpty()) {
            return;
        }
        for (ServeLog entry : logs) {
            String formatted = (entry.prefix() == null || entry.prefix().isEmpty())
                    ? entry.text()
                    : entry.prefix() + " - " + entry.text();
            if (capturedLogs != null) {
                capturedLogs.add("[" + entry.level() + "] " + formatted);
            }
            switch (entry.level()) {
                case ERROR -> SCRIPT_LOGGER.error("[{}] {}", scriptName, formatted);
                case WARN -> SCRIPT_LOGGER.warn("[{}] {}", scriptName, formatted);
                case DEBUG -> SCRIPT_LOGGER.debug("[{}] {}", scriptName, formatted);
                default -> SCRIPT_LOGGER.info("[{}] {}", scriptName, formatted);
            }
        }
    }

    private static InputStream toInputStream(TypedValue<Object> payload) {
        if (payload == null || payload.getValue() == null) {
            return new ByteArrayInputStream(new byte[0]);
        }
        Object raw = payload.getValue();
        if (raw instanceof CursorStreamProvider provider) {
            return provider.openCursor();
        }
        if (raw instanceof InputStream stream) {
            return stream;
        }
        if (raw instanceof byte[] bytes) {
            return new ByteArrayInputStream(bytes);
        }
        if (raw instanceof CharSequence chars) {
            return new ByteArrayInputStream(chars.toString().getBytes(StandardCharsets.UTF_8));
        }
        return new ByteArrayInputStream(LinaMuleBridge.toJson(raw).getBytes(StandardCharsets.UTF_8));
    }

    private static long elapsedMs(long startNanos) {
        return Math.max(0L, (System.nanoTime() - startNanos) / 1_000_000L);
    }
}
