package de.ralsr.lina.mule.internal;

import de.ralsr.lina.LinaException;
import de.ralsr.lina.LinaInput;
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
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.temporal.TemporalAccessor;
import java.time.temporal.TemporalAmount;
import java.util.ArrayList;
import java.util.Base64;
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

/**
 * Translates Mule {@link TypedValue} inputs, JavaBeans/Attributes, media types,
 * SLF4J logging, streaming buffers, and {@link LinaException} diagnostics to
 * and from Lina.
 */
final class LinaMuleBridge {

    private static final int MAX_BEAN_DEPTH = 16;
    private static final int MAX_NESTED_STREAM_BYTES = 2 * 1024 * 1024; // 2 MiB cap for repeatable streams inside vars

    private LinaMuleBridge() {}

    /**
     * Converts a Mule {@link TypedValue} into a {@link LinaInput}.
     */
    static LinaInput toLinaInput(
            String inputName,
            TypedValue<?> typedValue,
            String declaredMediaType) {
        return toLinaInput(inputName, typedValue, null, declaredMediaType);
    }

    static LinaInput toLinaInput(
            String inputName,
            TypedValue<?> typedValue,
            String inputMediaTypeOverride,
            String declaredMediaType) {
        if (typedValue == null || typedValue.getValue() == null) {
            return LinaInput.json("null");
        }
        return toLinaInput(
                inputName,
                typedValue.getValue(),
                typedValue.getDataType(),
                inputMediaTypeOverride,
                declaredMediaType);
    }

    static LinaInput toLinaInput(
            String inputName,
            Object rawValue,
            DataType dataType,
            String inputMediaTypeOverride,
            String declaredMediaType) {
        if (rawValue instanceof TypedValue<?> nested) {
            return toLinaInput(inputName, nested, inputMediaTypeOverride, declaredMediaType);
        }
        if (rawValue == null) {
            return LinaInput.json("null");
        }

        MediaType muleMediaType = dataType != null ? dataType.getMediaType() : null;
        String effectiveMime = (inputMediaTypeOverride != null && !inputMediaTypeOverride.isBlank())
                ? inputMediaTypeOverride.trim()
                : resolveStructuredMediaType(muleMediaType);

        if (rawValue instanceof CursorStreamProvider provider) {
            try (InputStream stream = provider.openCursor()) {
                byte[] bytes = readAllBytes(inputName, stream);
                return buildByteInput(bytes, effectiveMime, declaredMediaType);
            } catch (IOException e) {
                throw new ModuleException(
                        "Failed to read CursorStreamProvider for '" + inputName + "': " + e.getMessage(),
                        LinaErrorType.BACKEND,
                        e);
            }
        }
        if (rawValue instanceof InputStream stream) {
            byte[] bytes = readAllBytes(inputName, stream);
            return buildByteInput(bytes, effectiveMime, declaredMediaType);
        }
        if (rawValue instanceof byte[] bytes) {
            return buildByteInput(bytes, effectiveMime, declaredMediaType);
        }
        if (rawValue instanceof CharSequence chars) {
            String text = chars.toString();
            if (effectiveMime != null) {
                return LinaInput.of(text, effectiveMime);
            }
            if (declaredMediaType != null && !declaredMediaType.isBlank()) {
                return LinaInput.of(text, null);
            }
            return LinaInput.json(Json.write(text));
        }

        Object normalized = normalizeJavaObject(rawValue, 0, new IdentityHashMap<>());
        return LinaInput.json(Json.write(normalized));
    }

    private static LinaInput buildByteInput(
            byte[] bytes,
            String effectiveMime,
            String declaredMediaType) {
        if (effectiveMime != null) {
            return LinaInput.of(bytes, effectiveMime);
        }
        if (declaredMediaType != null && !declaredMediaType.isBlank()) {
            return LinaInput.of(bytes, null);
        }
        String sniffed = sniffMediaType(bytes);
        if (sniffed != null) {
            return LinaInput.of(bytes, sniffed);
        }
        return LinaInput.of(bytes, "application/octet-stream");
    }

    /**
     * Resolves a structured Mule media type string suitable for Lina, or null
     * if Mule says {@code application/java} / {@code *&#47;*}.
     */
    static String resolveStructuredMediaType(MediaType muleMediaType) {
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
        if ("LR001".equals(code) || "LR002".equals(code) || "LC017".equals(code) || "LI006".equals(code)
                || detail.contains("type mismatch")
                || detail.contains("expected type")
                || detail.contains("cannot coerce")
                || detail.contains("cannot convert")
                || detail.contains("type assertion")
                || detail.contains("does not match type")) {
            return LinaErrorType.TYPE_ERROR;
        }
        if (code.startsWith("LF") || "format".equals(kind)) {
            return LinaErrorType.FORMAT_ERROR;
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
     * objects and JavaBeans) into JSON-compatible values.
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
        if (value == null) {
            return null;
        }
        if (depth > MAX_BEAN_DEPTH) {
            throw new ModuleException("Java input exceeds the nesting limit of " + MAX_BEAN_DEPTH,
                    LinaErrorType.LIMIT_EXCEEDED);
        }
        if (value instanceof CursorStreamProvider provider) {
            return readRepeatableStreamValue(provider, typedMediaType);
        }
        if (value instanceof InputStream) {
            throw new ModuleException("A nested input stream must be repeatable to read it as a variable",
                    LinaErrorType.FORMAT_ERROR);
        }
        if (value instanceof byte[] bytes) {
            if (isJson(typedMediaType)) {
                return nestedValue(bytes, typedMediaType);
            }
            return Base64.getEncoder().encodeToString(bytes);
        }
        if (value instanceof ByteBuffer buffer) {
            return StandardCharsets.US_ASCII.decode(Base64.getEncoder().encode(buffer.duplicate())).toString();
        }
        if (value instanceof Boolean
                || value instanceof Number
                || value instanceof CharSequence
                || value instanceof Character
                || value instanceof Enum<?>
                || value instanceof TemporalAccessor
                || value instanceof TemporalAmount
                || value instanceof Date
                || value instanceof Calendar
                || value instanceof TimeZone) {
            return value;
        }
        if (seen.put(value, Boolean.TRUE) != null) {
            throw new ModuleException("A Java input contains a reference cycle", LinaErrorType.FORMAT_ERROR);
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
                Map<String, Object> fields = new LinkedHashMap<>();
                for (var field : value.getClass().getRecordComponents()) {
                    try {
                        fields.put(field.getName(), normalizeJavaObject(field.getAccessor().invoke(value), depth + 1, seen));
                    } catch (ReflectiveOperationException e) {
                        throw new ModuleException("Cannot read record field " + field.getName(),
                                LinaErrorType.FORMAT_ERROR, e);
                    }
                }
                return fields;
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
            Object propValue;
            try {
                propValue = method.invoke(bean);
            } catch (ReflectiveOperationException | RuntimeException ignored) {
                // Some framework proxies do not expose every getter.
                continue;
            }
            map.put(propName, normalizeJavaObject(propValue, depth + 1, seen));
        }
        return map;
    }

    private static Object readRepeatableStreamValue(CursorStreamProvider provider, MediaType mediaType) {
        try (InputStream stream = provider.openCursor()) {
            byte[] bytes = stream.readNBytes(MAX_NESTED_STREAM_BYTES + 1);
            return nestedValue(bytes, mediaType);
        } catch (IOException e) {
            throw new ModuleException("Failed to read a nested stream: " + e.getMessage(), LinaErrorType.BACKEND, e);
        }
    }

    static boolean isJson(MediaType mediaType) {
        return mediaType != null && ("json".equalsIgnoreCase(mediaType.getSubType())
                || mediaType.getSubType().toLowerCase(Locale.ROOT).endsWith("+json"));
    }

    private static Object nestedValue(byte[] bytes, MediaType mediaType) {
        if (bytes.length > MAX_NESTED_STREAM_BYTES) {
            throw new ModuleException("Nested stream exceeds the 2 MiB limit. Pass large data as payload.",
                    LinaErrorType.LIMIT_EXCEEDED);
        }
        String text = new String(bytes, mediaType == null ? StandardCharsets.UTF_8
                : mediaType.getCharset().orElse(StandardCharsets.UTF_8));
        if (isJson(mediaType) || (resolveStructuredMediaType(mediaType) == null
                && "application/json".equals(sniffMediaType(bytes)))) {
            try {
                return Json.parse(text);
            } catch (Json.ParseException e) {
                throw new ModuleException("Invalid JSON in a nested stream: " + e.getMessage(),
                        LinaErrorType.FORMAT_ERROR, e);
            }
        }
        return text;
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

    static String sniffMediaType(byte[] bytes) {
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

    /** Holds a small result in memory and transfers larger files to the returned stream. */
    static final class ThresholdOutputStream extends OutputStream {
        private final int thresholdBytes;
        private ByteArrayOutputStream memory;
        private Path spillFile;
        private OutputStream fileOut;
        private long totalBytes;

        ThresholdOutputStream(int thresholdBytes) {
            this.thresholdBytes = thresholdBytes;
            this.memory = new ByteArrayOutputStream(Math.min(thresholdBytes, 512));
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

        Object takeResult(boolean requireStream) throws IOException {
            if (fileOut != null) {
                fileOut.close();
                fileOut = null;
                InputStream stream = Files.newInputStream(spillFile, StandardOpenOption.DELETE_ON_CLOSE);
                spillFile = null;
                return stream;
            }
            byte[] bytes = memory.toByteArray();
            return requireStream ? new ByteArrayInputStream(bytes) : bytes;
        }

        @Override
        public void close() throws IOException {
            try {
                if (fileOut != null) {
                    fileOut.close();
                }
            } finally {
                if (spillFile != null) {
                    Files.deleteIfExists(spillFile);
                }
            }
        }
    }
}
