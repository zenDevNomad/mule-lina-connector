package de.ralsr.lina;

import java.nio.charset.StandardCharsets;
import java.util.Objects;

/**
 * An input of a run: bytes in a data format and its media type. The bytes
 * are not copied; do not change the array while a run uses it.
 */
public final class LinaInput {
    private final byte[] bytes;
    private final String mediaType;

    private LinaInput(byte[] bytes, String mediaType) {
        this.bytes = Objects.requireNonNull(bytes, "bytes");
        this.mediaType = mediaType;
    }

    /**
     * Bytes in the format {@code mediaType}, such as {@code application/json}
     * or {@code application/xml; charset=UTF-8}. With a null media type the
     * script's {@code input} directive must declare one.
     */
    public static LinaInput of(byte[] bytes, String mediaType) {
        return new LinaInput(bytes, mediaType);
    }

    /** Text in the format {@code mediaType}, encoded as UTF-8. */
    public static LinaInput of(String text, String mediaType) {
        return new LinaInput(text.getBytes(StandardCharsets.UTF_8), mediaType);
    }

    /** JSON text. */
    public static LinaInput json(String json) {
        return of(json, "application/json");
    }

    public byte[] bytes() {
        return bytes;
    }

    public String mediaType() {
        return mediaType;
    }

    @Override
    public String toString() {
        return "LinaInput[" + bytes.length + " bytes, " + mediaType + "]";
    }
}
