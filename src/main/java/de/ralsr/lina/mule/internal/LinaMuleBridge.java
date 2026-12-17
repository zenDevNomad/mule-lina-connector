package de.ralsr.lina.mule.internal;

import de.ralsr.lina.LinaException;
import de.ralsr.lina.LinaInput;
import de.ralsr.lina.LinaLogLevel;
import de.ralsr.lina.LinaLogger;
import de.ralsr.lina.mule.api.LinaErrorType;
import de.ralsr.lina.serve.Json;
import de.ralsr.lina.serve.LinaServeWorkerException;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Array;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.temporal.TemporalAccessor;
import java.time.temporal.TemporalAmount;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Date;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.TimeZone;
import org.mule.runtime.api.metadata.DataType;
import org.mule.runtime.api.metadata.MediaType;
import org.mule.runtime.api.metadata.TypedValue;
import org.mule.runtime.api.streaming.bytes.CursorStreamProvider;
import org.mule.runtime.extension.api.exception.ModuleException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Translates Mule {@link TypedValue} inputs, JavaBeans/Attributes, media types,
 * SLF4J logging, streaming buffers, and {@link LinaException} diagnostics to
 * and from Lina.
 */
final class LinaMuleBridge {

    private static final Logger SCRIPT_LOGGER = LoggerFactory.getLogger("de.ralsr.lina.script");
    private static final int MAX_BEAN_DEPTH = 16;
    private static final int MAX_NESTED_STREAM_BYTES = 2 * 1024 * 1024; // 2 MiB cap for repeatable streams inside vars

    private LinaMuleBridge() {}

    /**
     * Converts a Mule {@link TypedValue} into a {@link LinaInput}.
     *
     * @param inputName name of the input binding ({@code payload}, {@code attributes}, etc.)
     * @param typedValue Mule typed value (may be null)
     * @param declaredMediaType media type declared in the script's {@code input} directive, or null
     * @param allowNativeValues true for in-process WASM, false for {@code lina serve} (which requires formatted bytes)
     */
    static LinaInput toLinaInput(
            String inputName,
            TypedValue<?> typedValue,
            String declaredMediaType,
            boolean allowNativeValues) {
        return toLinaInput(inputName, typedValue, null, declaredMediaType, allowNativeValues);
    }

    static LinaInput toLinaInput(
            String inputName,
            TypedValue<?> typedValue,
            String inputMediaTypeOverride,
            String declaredMediaType,
            boolean allowNativeValues) {
        if (typedValue == null || typedValue.getValue() == null) {
            return allowNativeValues ? LinaInput.value(null) : LinaInput.json("null");
        }
        return toLinaInput(
                inputName,
                typedValue.getValue(),
                typedValue.getDataType(),
                inputMediaTypeOverride,
                declaredMediaType,
                allowNativeValues);
    }

    static LinaInput toLinaInput(
            String inputName,
            Object rawValue,
            DataType dataType,
            String inputMediaTypeOverride,
            String declaredMediaType,
            boolean allowNativeValues) {
        if (rawValue instanceof TypedValue<?> nested) {
            return toLinaInput(inputName, nested, inputMediaTypeOverride, declaredMediaType, allowNativeValues);
        }
        if (rawValue == null) {
            return allowNativeValues ? LinaInput.value(null) : LinaInput.json("null");
        }

        MediaType muleMediaType = dataType != null ? dataType.getMediaType() : null;
        String effectiveMime = (inputMediaTypeOverride != null && !inputMediaTypeOverride.isBlank())
                ? inputMediaTypeOverride.trim()
                : resolveStructuredMediaType(muleMediaType, declaredMediaType);

        if (rawValue instanceof CursorStreamProvider provider) {
            try (InputStream stream = provider.openCursor()) {
                byte[] bytes = readAllBytes(inputName, stream);
                return buildByteInput(bytes, effectiveMime, declaredMediaType, allowNativeValues);
            } catch (IOException e) {
                throw new ModuleException(
                        "Failed to read CursorStreamProvider for '" + inputName + "': " + e.getMessage(),
                        LinaErrorType.BACKEND,
                        e);
            }
        }
        if (rawValue instanceof InputStream stream) {
            byte[] bytes = readAllBytes(inputName, stream);
            return buildByteInput(bytes, effectiveMime, declaredMediaType, allowNativeValues);
        }
        if (rawValue instanceof byte[] bytes) {
            return buildByteInput(bytes, effectiveMime, declaredMediaType, allowNativeValues);
        }
        if (rawValue instanceof CharSequence chars) {
            String text = chars.toString();
            if (effectiveMime != null) {
                return LinaInput.of(text, effectiveMime);
            }
            if (declaredMediaType != null && !declaredMediaType.isBlank()) {
                return LinaInput.of(text, null);
            }
            return allowNativeValues ? LinaInput.value(text) : LinaInput.json(toJson(text));
        }

        Object normalized = normalizeJavaObject(rawValue, 0, new IdentityHashMap<>());
        if (allowNativeValues) {
            return LinaInput.value(normalized);
        }
        return LinaInput.json(toJson(normalized));
    }

    private static LinaInput buildByteInput(
            byte[] bytes,
            String effectiveMime,
            String declaredMediaType,
            boolean allowNativeValues) {
        if (effectiveMime != null) {
            return LinaInput.of(bytes, effectiveMime);
        }
        if (declaredMediaType != null && !declaredMediaType.isBlank()) {
            return LinaInput.of(bytes, null);
        }
        // Heuristic fallback if Mule didn't attach a structured MIME type on a byte stream
        String sniffed = sniffMediaType(bytes);
        if (sniffed != null) {
            return LinaInput.of(bytes, sniffed);
        }
        return allowNativeValues
                ? LinaInput.value(bytes)
                : LinaInput.of(bytes, "application/octet-stream");
    }

    /**
     * Resolves a structured Mule media type string suitable for Lina, or null
     * if Mule says {@code application/java} / {@code *&#47;*}.
     */
    static String resolveStructuredMediaType(MediaType muleMediaType, String declaredMediaType) {
        if (muleMediaType == null) {
            return null;
        }
        String primary = muleMediaType.getPrimaryType();
        String sub = muleMediaType.getSubType();
        if ("*".equals(primary) || "*".equals(sub)) {
            return null;
        }
        if ("application".equalsIgnoreCase(primary) && "java".equalsIgnoreCase(sub)) {
            return null;
        }
        String rfc = muleMediaType.toRfcString();
        if (rfc != null && !rfc.isBlank()) {
            return rfc;
        }
        return primary + "/" + sub;
    }

    /**
     * Parses a Lina output media type string into a Mule {@link MediaType}.
     */
    static MediaType toMuleMediaType(String mediaType) {
        if (mediaType == null || mediaType.isBlank()) {
            return MediaType.ANY;
        }
        try {
            return MediaType.parse(mediaType);
        } catch (RuntimeException e) {
            String base = mediaType.split(";", 2)[0].trim();
            try {
                return MediaType.parse(base);
            } catch (RuntimeException ignored) {
                return MediaType.ANY;
            }
        }
    }

    static Charset charsetOf(String mediaType) {
        if (mediaType != null) {
            for (String param : mediaType.split(";")) {
                String[] pair = param.trim().split("=", 2);
                if (pair.length == 2 && "charset".equalsIgnoreCase(pair[0].trim())) {
                    try {
                        return Charset.forName(pair[1].trim().replace("\"", ""));
                    } catch (RuntimeException ignored) {
                        break;
                    }
                }
            }
        }
        return StandardCharsets.UTF_8;
    }

    /**
     * Builds a {@link LinaLogger} that routes script {@code log(...)} calls to
     * Mule's SLF4J logger and optionally records them for {@code LinaMetadata}.
     */
    static LinaLogger createLogger(String scriptName, List<String> capturedLogs) {
        return (level, prefix, text) -> {
            String formatted = (prefix == null || prefix.isEmpty()) ? text : prefix + " - " + text;
            if (capturedLogs != null) {
                capturedLogs.add("[" + level + "] " + formatted);
            }
            if (level == LinaLogLevel.ERROR) {
                SCRIPT_LOGGER.error("[{}] {}", scriptName, formatted);
            } else if (level == LinaLogLevel.WARN) {
                SCRIPT_LOGGER.warn("[{}] {}", scriptName, formatted);
            } else if (level == LinaLogLevel.DEBUG) {
                SCRIPT_LOGGER.debug("[{}] {}", scriptName, formatted);
            } else {
                SCRIPT_LOGGER.info("[{}] {}", scriptName, formatted);
            }
        };
    }

    /**
     * Maps any {@link LinaException} or worker failure into a typed Mule
     * {@link ModuleException} carrying Lina's rendered caret diagnostic.
     */
    static ModuleException toModuleException(Throwable error) {
        if (error instanceof ModuleException moduleException) {
            return moduleException;
        }
        if (error instanceof LinaServeWorkerException workerEx) {
            LinaErrorType type = workerEx.timedOut() ? LinaErrorType.TIMEOUT : LinaErrorType.BACKEND;
            return new ModuleException(workerEx.getMessage(), type, workerEx);
        }
        if (error instanceof LinaException linaEx) {
            LinaErrorType errorType = classifyError(linaEx);
            String rendered = linaEx.rendered();
            String message = (rendered != null && !rendered.isBlank()) ? rendered : linaEx.getMessage();
            return new ModuleException(message, errorType, linaEx);
        }
        return new ModuleException(
                "Lina execution failed: " + (error.getMessage() != null ? error.getMessage() : error.getClass().getSimpleName()),
                LinaErrorType.BACKEND,
                error);
    }

    static LinaErrorType classifyError(LinaException ex) {
        String code = ex.code() != null ? ex.code().toUpperCase(Locale.ROOT) : "";
        String kind = ex.kind() != null ? ex.kind().toLowerCase(Locale.ROOT) : "";
        String detail = ex.detail() != null ? ex.detail().toLowerCase(Locale.ROOT) : "";

        if ("LR011".equals(code)) {
            return LinaErrorType.TIMEOUT;
        }
        if ("LR010".equals(code)) {
            return LinaErrorType.LIMIT_EXCEEDED;
        }
        if (code.startsWith("LP") || "syntax".equals(kind)) {
            return LinaErrorType.SYNTAX;
        }
        if (code.startsWith("LF") || "format".equals(kind)) {
            return LinaErrorType.FORMAT_ERROR;
        }
        if ("LR001".equals(code) || "LR002".equals(code) || "LC017".equals(code) || "LI006".equals(code)
                || detail.contains("type mismatch")
                || detail.contains("expected type")
                || detail.contains("cannot coerce")
                || detail.contains("cannot convert")
                || detail.contains("type assertion")
                || detail.contains("does not match type")) {
            return LinaErrorType.TYPE_ERROR;
        }
        if (code.startsWith("LC") || "compile".equals(kind)) {
            return LinaErrorType.COMPILATION;
        }
        if (code.startsWith("LR") || "runtime".equals(kind)) {
            return LinaErrorType.RUNTIME;
        }
        return LinaErrorType.BACKEND;
    }

    /**
     * Normalizes arbitrary Java objects (including Mule {@code Attributes}
     * objects and JavaBeans) into Maps/Lists/primitives that {@code LinaValues}
     * and JSON serialization preserve structurally.
     */
    static Object normalizeJavaObject(Object value, int depth, IdentityHashMap<Object, Boolean> seen) {
        MediaType typedMediaType = null;
        while (value instanceof Optional<?> opt) {
            value = opt.orElse(null);
        }
        if (value instanceof TypedValue<?> tv) {
            if (tv.getDataType() != null) {
                typedMediaType = tv.getDataType().getMediaType();
            }
            value = tv.getValue();
        }
        if (value == null || depth > MAX_BEAN_DEPTH) {
            return value == null ? null : String.valueOf(value);
        }
        if (value instanceof CursorStreamProvider provider) {
            return readRepeatableStreamValue(provider, typedMediaType);
        }
        if (value instanceof InputStream) {
            // Never drain non-repeatable InputStreams sitting in unrelated Mule vars
            return null;
        }
        if (value instanceof Boolean
                || value instanceof Number
                || value instanceof CharSequence
                || value instanceof Character
                || value instanceof Enum<?>
                || value instanceof byte[]
                || value instanceof ByteBuffer
                || value instanceof TemporalAccessor
                || value instanceof TemporalAmount
                || value instanceof Date
                || value instanceof Calendar
                || value instanceof TimeZone) {
            return value;
        }
        if (seen.put(value, Boolean.TRUE) != null) {
            return null;
        }
        try {
            if (value instanceof Map<?, ?> map) {
                Map<String, Object> result = new LinkedHashMap<>(map.size());
                for (Map.Entry<?, ?> entry : map.entrySet()) {
                    result.put(String.valueOf(entry.getKey()), normalizeJavaObject(entry.getValue(), depth + 1, seen));
                }
                return result;
            }
            if (value instanceof Iterable<?> iterable) {
                List<Object> list = new ArrayList<>();
                for (Object item : iterable) {
                    list.add(normalizeJavaObject(item, depth + 1, seen));
                }
                return list;
            }
            if (value.getClass().isArray()) {
                int len = Array.getLength(value);
                List<Object> list = new ArrayList<>(len);
                for (int i = 0; i < len; i++) {
                    list.add(normalizeJavaObject(Array.get(value, i), depth + 1, seen));
                }
                return list;
            }
            if (value instanceof Record) {
                return value;
            }
            // JavaBean / Mule Attributes POJO -> Map of public getter properties
            Map<String, Object> beanMap = extractBeanProperties(value, depth, seen);
            if (!beanMap.isEmpty()) {
                return beanMap;
            }
            return value.toString();
        } finally {
            seen.remove(value);
        }
    }

    private static Map<String, Object> extractBeanProperties(
            Object bean, int depth, IdentityHashMap<Object, Boolean> seen) {
        Map<String, Object> map = new LinkedHashMap<>();
        Method[] methods = bean.getClass().getMethods();
        for (Method method : methods) {
            if (method.getParameterCount() != 0
                    || method.getReturnType() == Void.TYPE
                    || Modifier.isStatic(method.getModifiers())
                    || method.getDeclaringClass() == Object.class) {
                continue;
            }
            String name = method.getName();
            String propName;
            if (name.startsWith("get") && name.length() > 3 && Character.isUpperCase(name.charAt(3))) {
                propName = Character.toLowerCase(name.charAt(3)) + name.substring(4);
            } else if (name.startsWith("is") && name.length() > 2 && Character.isUpperCase(name.charAt(2))
                    && (method.getReturnType() == boolean.class || method.getReturnType() == Boolean.class)) {
                propName = Character.toLowerCase(name.charAt(2)) + name.substring(3);
            } else {
                continue;
            }
            try {
                Object propValue = method.invoke(bean);
                map.put(propName, normalizeJavaObject(propValue, depth + 1, seen));
            } catch (ReflectiveOperationException | RuntimeException ignored) {
                // Skip inaccessible or throwing getters on framework proxies
            }
        }
        return map;
    }

    private static Object readRepeatableStreamValue(CursorStreamProvider provider, MediaType mediaType) {
        try (InputStream stream = provider.openCursor()) {
            byte[] bytes = stream.readNBytes(MAX_NESTED_STREAM_BYTES + 1);
            if (bytes.length > MAX_NESTED_STREAM_BYTES) {
                return null;
            }
            String text = new String(bytes, StandardCharsets.UTF_8);
            boolean isJson = mediaType != null
                    && "json".equalsIgnoreCase(mediaType.getSubType());
            if (isJson || "application/json".equals(sniffMediaType(bytes))) {
                try {
                    return Json.parse(text);
                } catch (Json.ParseException ignored) {
                    return text;
                }
            }
            return text;
        } catch (IOException | RuntimeException ignored) {
            return null;
        }
    }

    private static byte[] readAllBytes(String inputName, InputStream stream) {
        try {
            return stream.readAllBytes();
        } catch (IOException e) {
            throw new ModuleException(
                    "Failed to read input stream for '" + inputName + "': " + e.getMessage(),
                    LinaErrorType.BACKEND,
                    e);
        }
    }

    private static String sniffMediaType(byte[] bytes) {
        int i = 0;
        while (i < bytes.length && (bytes[i] == ' ' || bytes[i] == '\t' || bytes[i] == '\r' || bytes[i] == '\n')) {
            i++;
        }
        if (i >= bytes.length) {
            return null;
        }
        byte first = bytes[i];
        if (first == '{' || first == '[') {
            return "application/json";
        }
        if (first == '<') {
            return "application/xml";
        }
        return null;
    }

    /**
     * Minimal dependency-free JSON serializer used when forwarding Java
     * objects to the {@code lina serve} process backend.
     */
    static String toJson(Object value) {
        StringBuilder sb = new StringBuilder(128);
        writeJson(sb, value);
        return sb.toString();
    }

    private static void writeJson(StringBuilder sb, Object value) {
        if (value == null) {
            sb.append("null");
        } else if (value instanceof Boolean b) {
            sb.append(b ? "true" : "false");
        } else if (value instanceof Integer || value instanceof Long || value instanceof Short
                || value instanceof Byte || value instanceof BigInteger || value instanceof BigDecimal) {
            sb.append(value);
        } else if (value instanceof Number n) {
            double d = n.doubleValue();
            if (Double.isNaN(d) || Double.isInfinite(d)) {
                writeJsonString(sb, String.valueOf(d));
            } else {
                sb.append(n);
            }
        } else if (value instanceof CharSequence s) {
            writeJsonString(sb, s.toString());
        } else if (value instanceof Map<?, ?> map) {
            sb.append('{');
            boolean first = true;
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                if (!first) {
                    sb.append(',');
                }
                first = false;
                writeJsonString(sb, String.valueOf(entry.getKey()));
                sb.append(':');
                writeJson(sb, entry.getValue());
            }
            sb.append('}');
        } else if (value instanceof Iterable<?> items) {
            sb.append('[');
            boolean first = true;
            for (Object item : items) {
                if (!first) {
                    sb.append(',');
                }
                first = false;
                writeJson(sb, item);
            }
            sb.append(']');
        } else {
            writeJsonString(sb, String.valueOf(value));
        }
    }

    private static void writeJsonString(StringBuilder sb, String s) {
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        sb.append('"');
    }

    /**
     * OutputStream that keeps small streaming results in RAM (up to
     * {@code thresholdBytes}) and automatically spills larger streams to a
     * delete-on-close temporary file so JVM heap stays bounded.
     */
    static final class ThresholdOutputStream extends OutputStream {
        private final int thresholdBytes;
        private ByteArrayOutputStream memory;
        private Path spillFile;
        private OutputStream fileOut;
        private long totalBytes;

        ThresholdOutputStream(int thresholdBytes) {
            this.thresholdBytes = thresholdBytes;
            this.memory = new ByteArrayOutputStream(Math.min(thresholdBytes, 8192));
        }

        @Override
        public void write(int b) throws IOException {
            ensureCapacity(1);
            if (fileOut != null) {
                fileOut.write(b);
            } else {
                memory.write(b);
            }
            totalBytes++;
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            ensureCapacity(len);
            if (fileOut != null) {
                fileOut.write(b, off, len);
            } else {
                memory.write(b, off, len);
            }
            totalBytes += len;
        }

        private void ensureCapacity(int incoming) throws IOException {
            if (fileOut == null && totalBytes + incoming > thresholdBytes) {
                spillFile = Files.createTempFile("mule-lina-stream-", ".tmp");
                fileOut = Files.newOutputStream(spillFile);
                memory.writeTo(fileOut);
                memory = null;
            }
        }

        long totalBytes() {
            return totalBytes;
        }

        InputStream toInputStream() throws IOException {
            if (fileOut != null) {
                fileOut.close();
                fileOut = null;
                Path path = spillFile;
                InputStream delegate = Files.newInputStream(path);
                return new InputStream() {
                    @Override
                    public int read() throws IOException {
                        return delegate.read();
                    }

                    @Override
                    public int read(byte[] b, int off, int len) throws IOException {
                        return delegate.read(b, off, len);
                    }

                    @Override
                    public void close() throws IOException {
                        try {
                            delegate.close();
                        } finally {
                            Files.deleteIfExists(path);
                        }
                    }
                };
            }
            return new ByteArrayInputStream(memory.toByteArray());
        }

        void cleanupOnError() {
            try {
                if (fileOut != null) {
                    fileOut.close();
                }
            } catch (IOException ignored) {
                // Best effort cleanup
            }
            if (spillFile != null) {
                try {
                    Files.deleteIfExists(spillFile);
                } catch (IOException ignored) {
                    // Best effort cleanup
                }
            }
        }
    }
}
