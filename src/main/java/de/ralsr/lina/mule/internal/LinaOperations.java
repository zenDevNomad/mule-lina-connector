package de.ralsr.lina.mule.internal;

import static org.mule.runtime.api.meta.ExpressionSupport.NOT_SUPPORTED;
import static org.mule.runtime.extension.api.annotation.param.MediaType.ANY;

import de.ralsr.lina.LinaInput;
import de.ralsr.lina.mule.api.LinaErrorType;
import de.ralsr.lina.mule.api.LinaMetadata;
import de.ralsr.lina.mule.api.LinaValidationResult;
import de.ralsr.lina.serve.ServeLog;
import de.ralsr.lina.serve.ServeResult;
import de.ralsr.lina.serve.ServeRunOptions;
import de.ralsr.lina.serve.ServeScript;
import de.ralsr.lina.serve.ServeStreamResult;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PushbackInputStream;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.mule.runtime.api.meta.model.display.PathModel;
import org.mule.runtime.api.metadata.TypedValue;
import org.mule.runtime.api.streaming.bytes.CursorStreamProvider;
import org.mule.runtime.extension.api.annotation.Expression;
import org.mule.runtime.extension.api.annotation.error.Throws;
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
 *   <li>{@link #transform} — inline script or classpath {@code .lina} file transformation
 *       running on process-isolated native {@code lina serve} workers, with automatic
 *       chunked input and output when the script declares {@code streaming=true}
 *       or {@code deferred=true} (or for large payloads / when {@code streaming="true"} is set)</li>
 *   <li>{@link #check} — payload validation and static script checking</li>
 * </ul>
 *
 * <p>Because Mule 4's Java Extension SDK limits third-party operations to a single
 * return value, storing results into flow variables (without modifying {@code payload})
 * uses Mule's standard {@code target} attribute (Advanced &rarr; Target Variable).
 */
public class LinaOperations {

    private static final Logger SCRIPT_LOGGER = LoggerFactory.getLogger("de.ralsr.lina.script");
    private static final String BACKEND_NAME = "NATIVE";
    private static final int STREAM_SPILL_THRESHOLD_BYTES = 2 * 1024 * 1024; // 2 MiB
    private static final int BINARY_STREAM_THRESHOLD_BYTES = 64 * 1024; // 64 KiB

    /**
     * Transforms the Mule payload (with {@code attributes}, {@code vars}, and
     * Mule configuration properties automatically available) using an inline
     * Lina script or a classpath {@code .lina} file.
     */
    @org.mule.runtime.extension.api.annotation.param.MediaType(value = ANY, strict = false)
    @DisplayName("Transform")
    @Summary("Run a Lina transformation (inline script or .lina file) on process-isolated native workers with payload, attributes, vars, and Mule properties automatically available. Supported plans process records as they arrive. To store the result in a variable without replacing payload, set Mule's Target Variable (Advanced -> Target).")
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
            @DisplayName("Input Media Type Override")
            @Summary("Optional explicit input media type for payload (e.g. application/json, application/csv, application/x-ndjson) when Mule's payload does not declare one.")
            @Example("application/csv")
            @Placement(tab = "Inputs", order = 2)
            String inputMediaType,

            @Optional(defaultValue = "#[attributes]")
            @DisplayName("Attributes")
            @Summary("Value bound to 'attributes' in the Lina script (defaults to Mule's current #[attributes]).")
            @Example("#[attributes]")
            @Placement(tab = "Inputs", order = 3)
            TypedValue<Object> attributes,

            @Optional(defaultValue = "#[vars]")
            @DisplayName("Variables")
            @Summary("Map of flow variables bound to 'vars' in the Lina script (defaults to Mule's current #[vars]). Override with a subset map if you only want to pass specific variables.")
            @Example("#[vars]")
            @Placement(tab = "Inputs", order = 4)
            TypedValue<Object> vars,

            @Optional
            @DisplayName("Properties")
            @Summary("Optional per-call properties exposed to lina::Runtime::prop(name), overriding Mule configuration properties and config defaults.")
            @Placement(tab = "Inputs", order = 5)
            Map<String, String> properties,

            @Optional
            @DisplayName("Output Media Type Override")
            @Summary("Optional output media type overriding the script's output directive (e.g. application/csv, application/xml, application/json).")
            @Example("application/json")
            @Placement(tab = Placement.ADVANCED_TAB, order = 1)
            String outputMediaType,

            @Optional(defaultValue = "false")
            @DisplayName("Streaming")
            @Summary("Send the payload in binary chunks. Supported plans process records as they arrive. The script can also request this with streaming=true or deferred=true.")
            @Placement(tab = Placement.ADVANCED_TAB, order = 2)
            boolean streaming,

            @Optional
            @DisplayName("Timeout Override (ms)")
            @Summary("Optional per-operation execution timeout in milliseconds.")
            @Placement(tab = Placement.ADVANCED_TAB, order = 3)
            Long timeoutMs,

            @Optional
            @DisplayName("Max Memory Override (bytes)")
            @Summary("Optional per-operation heap memory limit in bytes.")
            @Placement(tab = Placement.ADVANCED_TAB, order = 4)
            Long maxMemoryBytes) {

        long startNanos = System.nanoTime();
        LinaScriptPreparer.PreparedScript prepared = LinaScriptPreparer.prepare(
                script, scriptResource, outputMediaType, config.getLanguageOptions());

        List<String> capturedLogs = config.getLanguageOptions().isCaptureLogsInAttributes()
                ? new ArrayList<>()
                : null;

        try (LinaConfiguration.CachedScript cached = config.getOrCompile(prepared)) {
            ServeScript compiled = cached.script;
            Map<String, String> declared = declaredInputMediaTypes(compiled);
            ServeRunOptions runOptions = config.buildRunOptions(
                    cached.referencedPropertyKeys, properties, timeoutMs, maxMemoryBytes);

            Map<String, LinaInput> inputs = buildOtherInputs(attributes, vars, declared);
            Object value = payload != null ? payload.getValue() : null;
            boolean stream = streaming || compiled.requestsStreaming()
                    || value instanceof CursorStreamProvider || value instanceof InputStream
                    || (value instanceof byte[] bytes && bytes.length >= BINARY_STREAM_THRESHOLD_BYTES);
            if (stream) {
                try (var buffer = new LinaMuleBridge.ThresholdOutputStream(STREAM_SPILL_THRESHOLD_BYTES)) {
                    ServeStreamResult result = runStream(config, compiled, inputs, payload, inputMediaType,
                            declared.get("payload"), buffer, runOptions);
                    forwardServeLogs(prepared.scriptName(), result.logs(), capturedLogs);
                    return result(buffer.toInputStream(), buffer.totalBytes(), result.mediaType(),
                            result.streamed(), prepared.scriptName(), capturedLogs, startNanos);
                }
            }

            inputs.put("payload", LinaMuleBridge.toLinaInput(
                    "payload", payload, inputMediaType, declared.get("payload")));
            ServeResult result = config.getServePool().run(compiled, inputs, runOptions);
            forwardServeLogs(prepared.scriptName(), result.logs(), capturedLogs);
            return result(new ByteArrayInputStream(result.bytes()), result.bytes().length, result.mediaType(),
                    false, prepared.scriptName(), capturedLogs, startNanos);
        } catch (IOException | RuntimeException error) {
            throw LinaMuleBridge.toModuleException(error);
        }
    }

    private static Result<InputStream, LinaMetadata> result(
            InputStream output, long length, String mime, boolean streamed,
            String name, List<String> logs, long startNanos) throws IOException {
        try {
            return Result.<InputStream, LinaMetadata>builder()
                    .output(output)
                    .mediaType(LinaMuleBridge.toMuleMediaType(mime))
                    .length(length)
                    .attributes(new LinaMetadata(mime, elapsedMs(startNanos), name, BACKEND_NAME, streamed, length, logs))
                    .build();
        } catch (RuntimeException error) {
            output.close();
            throw error;
        }
    }

    private static ServeStreamResult runStream(
            LinaConfiguration config, ServeScript compiled, Map<String, LinaInput> inputs,
            TypedValue<Object> payload, String override, String declared,
            OutputStream output, ServeRunOptions options) throws IOException {
        Object value = payload != null ? payload.getValue() : null;
        if (!(value instanceof CursorStreamProvider) && !(value instanceof InputStream)) {
            // Use identical null, text, Java bean and media type handling in both transports.
            LinaInput input = LinaMuleBridge.toLinaInput("payload", payload, override, declared);
            return config.getServePool().runStream(compiled, inputs,
                    new ByteArrayInputStream(input.bytes()), input.mediaType(), output, options);
        }

        String mime = resolvePayloadMediaType(payload, override);
        InputStream source = value instanceof CursorStreamProvider provider ? provider.openCursor() : (InputStream) value;
        try (InputStream in = source) {
            if (mime == null && declared == null) {
                PushbackInputStream peek = new PushbackInputStream(in, 4096);
                byte[] prefix = peek.readNBytes(4096);
                peek.unread(prefix);
                mime = LinaMuleBridge.sniffMediaType(prefix);
                return config.getServePool().runStream(compiled, inputs, peek,
                        mime != null ? mime : "application/octet-stream", output, options);
            }
            return config.getServePool().runStream(compiled, inputs, in, mime, output, options);
        }
    }

    /**
     * Validates a payload against a Lina script/type contract, or performs
     * static compile-only verification of a script.
     */
    @org.mule.runtime.extension.api.annotation.param.MediaType(value = "application/java", strict = false)
    @DisplayName("Check / Validate")
    @Summary("Validate a payload against a Lina script or type contract, or statically check a script. Set Target Variable (Advanced -> Target) to keep the original payload.")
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

            @Optional(defaultValue = "#[attributes]")
            @DisplayName("Attributes")
            @Summary("Value bound to 'attributes' (defaults to #[attributes]).")
            @Placement(tab = "Inputs", order = 2)
            TypedValue<Object> attributes,

            @Optional(defaultValue = "#[vars]")
            @DisplayName("Variables")
            @Summary("Flow variables bound to 'vars' (defaults to #[vars]).")
            @Placement(tab = "Inputs", order = 3)
            TypedValue<Object> vars,

            @Optional
            @DisplayName("Properties")
            @Summary("Optional per-call properties exposed to lina::Runtime::prop(name).")
            @Placement(tab = "Inputs", order = 4)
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

        try (LinaConfiguration.CachedScript cached = config.getOrCompile(prepared)) {
            ServeScript compiled = cached.script;
            List<String> inputNames = compiled.inputs().stream().map(ServeScript.Input::name).toList();

            if (!compileOnly) {
                Map<String, String> declared = declaredInputMediaTypes(compiled);
                Map<String, LinaInput> inputs = buildOtherInputs(attributes, vars, declared);
                ServeRunOptions runOptions = config.buildRunOptions(
                        cached.referencedPropertyKeys, properties, timeoutMs, null);
                runStream(config, compiled, inputs, payload, null, declared.get("payload"),
                        OutputStream.nullOutputStream(), runOptions);
            }

            return new LinaValidationResult(
                    true,
                    compiled.outputMediaType(),
                    inputNames,
                    elapsedMs(startNanos),
                    BACKEND_NAME,
                    prepared.scriptName(),
                    compileOnly ? "Script compiled successfully." : "Validation passed.");
        } catch (IOException | RuntimeException error) {
            ModuleException mapped = LinaMuleBridge.toModuleException(error);
            if (failOnError) {
                throw mapped;
            }
            return new LinaValidationResult(
                    false,
                    null,
                    List.of(),
                    elapsedMs(startNanos),
                    BACKEND_NAME,
                    prepared.scriptName(),
                    mapped.getMessage());
        }
    }

    private static String resolvePayloadMediaType(
            TypedValue<Object> payload,
            String inputMediaTypeOverride) {
        if (inputMediaTypeOverride != null && !inputMediaTypeOverride.isBlank()) {
            return inputMediaTypeOverride.trim();
        }
        return LinaMuleBridge.resolveStructuredMediaType(
                payload != null && payload.getDataType() != null ? payload.getDataType().getMediaType() : null);
    }

    private static Map<String, LinaInput> buildOtherInputs(
            TypedValue<Object> attributes,
            TypedValue<Object> vars,
            Map<String, String> declaredMediaTypes) {
        Map<String, LinaInput> inputs = new LinkedHashMap<>();
        if (declaredMediaTypes.containsKey("attributes")) {
            inputs.put("attributes",
                    LinaMuleBridge.toLinaInput("attributes", attributes, declaredMediaTypes.get("attributes")));
        }
        if (declaredMediaTypes.containsKey("vars")) {
            inputs.put("vars",
                    LinaMuleBridge.toLinaInput("vars", vars, declaredMediaTypes.get("vars")));
        }
        return inputs;
    }

    private static Map<String, String> declaredInputMediaTypes(ServeScript script) {
        Map<String, String> map = new LinkedHashMap<>();
        for (ServeScript.Input input : script.inputs()) {
            map.put(input.name(), input.mediaType());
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

    private static long elapsedMs(long startNanos) {
        return Math.max(0L, (System.nanoTime() - startNanos) / 1_000_000L);
    }
}
