package de.ralsr.lina;

import de.ralsr.lina.spi.LinaBackend;
import java.util.Locale;
import java.util.ServiceLoader;

/**
 * Where Lina runs in the Mule 4 connector (pure-Java WebAssembly via Chicory).
 */
public enum Backend {
    /**
     * The WebAssembly build of Lina in Chicory, a pure-Java WebAssembly
     * runtime, compiled to JVM bytecode at build time.
     */
    WASM("wasm");

    /** The system property that selects the default backend. */
    public static final String PROPERTY = "lina.backend";

    private final String id;
    private volatile LinaBackend implementation;

    Backend(String id) {
        this.id = id;
    }

    public String id() {
        return id;
    }

    public static Backend fromSystemProperty() {
        String value = System.getProperty(PROPERTY);
        if (value == null || value.isBlank()) {
            return WASM;
        }
        String wanted = value.trim().toLowerCase(Locale.ROOT);
        for (Backend backend : values()) {
            if (backend.id.equals(wanted)) {
                return backend;
            }
        }
        throw new IllegalArgumentException("unknown Lina backend `" + value + "` in -D" + PROPERTY
                + "; use wasm");
    }

    public boolean isAvailable() {
        try {
            implementation();
            return true;
        } catch (IllegalStateException e) {
            return false;
        }
    }

    LinaBackend implementation() {
        LinaBackend current = implementation;
        if (current == null) {
            synchronized (this) {
                current = implementation;
                if (current == null) {
                    current = find(id);
                    implementation = current;
                }
            }
        }
        return current;
    }

    private static LinaBackend find(String id) {
        for (LinaBackend backend : ServiceLoader.load(LinaBackend.class, Backend.class.getClassLoader())) {
            if (backend.name().equals(id)) {
                return backend;
            }
        }
        ClassLoader context = Thread.currentThread().getContextClassLoader();
        if (context != null && context != Backend.class.getClassLoader()) {
            for (LinaBackend backend : ServiceLoader.load(LinaBackend.class, context)) {
                if (backend.name().equals(id)) {
                    return backend;
                }
            }
        }
        throw new IllegalStateException("the Lina backend `" + id + "` is not on the class path");
    }
}
