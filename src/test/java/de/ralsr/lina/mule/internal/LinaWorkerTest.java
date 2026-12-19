package de.ralsr.lina.mule.internal;

import static org.junit.Assert.*;

import de.ralsr.lina.LinaInput;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.junit.Test;
import org.mule.runtime.api.metadata.DataType;
import org.mule.runtime.api.metadata.TypedValue;
import org.mule.runtime.extension.api.exception.ModuleException;

public class LinaWorkerTest {
    @Test
    public void platformSelectionRejectsUnknownNames() throws Exception {
        assertEquals("macos-aarch64", LinaBinaryResolver.platform("Mac OS X", "arm64"));
        assertEquals("macos-x86_64", LinaBinaryResolver.platform("Darwin", "x86_64"));
        assertEquals("linux-x86_64", LinaBinaryResolver.platform("Linux", "amd64"));
        assertEquals("linux-aarch64", LinaBinaryResolver.platform("Linux", "aarch64"));
        assertEquals("windows-x86_64", LinaBinaryResolver.platform("Windows 11", "amd64"));
        assertThrows(IOException.class, () -> LinaBinaryResolver.platform("Unknown", "amd64"));
        assertThrows(IOException.class, () -> LinaBinaryResolver.platform("Linux", "ppc64"));
        assertThrows(IOException.class, () -> LinaBinaryResolver.resolve("lina"));
        assertThrows(IOException.class, () -> LinaBinaryResolver.resolve(Path.of(".").toAbsolutePath().toString()));
    }

    @Test
    public void extractionsArePrivateAndOverridesRemainCallerOwned() throws Exception {
        Path first;
        Path second;
        try (var a = LinaBinaryResolver.resolve(null); var b = LinaBinaryResolver.resolve("")) {
            first = a.path();
            second = b.path();
            assertNotEquals(first.getParent(), second.getParent());
            assertEquals(-1L, Files.mismatch(first, second));
            try (var override = LinaBinaryResolver.resolve(first.toString())) {
                assertEquals(first, override.path());
            }
            assertTrue(Files.isExecutable(first));
        }
        assertFalse(Files.exists(first.getParent()));
        assertFalse(Files.exists(second.getParent()));
    }

    @Test
    public void evictionReleasesTheHandleAfterItsLastActiveEvent() throws Exception {
        var config = new LinaConfiguration();
        config.getServeOptions().setServePoolSize(1);
        config.getLimitOptions().setScriptCacheSize(1);
        config.initialise();
        try {
            var a = LinaScriptPreparer.prepare("payload + 1", null, null, config.getLanguageOptions());
            var b = LinaScriptPreparer.prepare("payload + 2", null, null, config.getLanguageOptions());
            var active = config.getOrCompile(a);
            try (active; var other = config.getOrCompile(b)) {
                assertFalse(active.script.isClosed());
                assertEquals("3", config.getServePool().run(active.script, LinaInput.json("2")).text().trim());
                assertEquals("4", config.getServePool().run(other.script, LinaInput.json("2")).text().trim());
            }
            assertTrue(active.script.isClosed());
        } finally {
            config.dispose();
        }
    }

    @Test
    public void spillFileRemainsReadableAfterTheProducerCloses() throws Exception {
        var buffer = new LinaMuleBridge.ThresholdOutputStream(4);
        InputStream result;
        try (buffer) {
            buffer.write("abcde".getBytes(StandardCharsets.UTF_8));
            result = buffer.toInputStream();
        }
        try (result) {
            assertEquals("abcde", new String(result.readAllBytes(), StandardCharsets.UTF_8));
        }
    }

    public record Order(String name, long amount) {}

    @Test
    public void typedNullTextAndRecordValuesMatchInBothModes() throws Exception {
        var config = new LinaConfiguration();
        config.getServeOptions().setServePoolSize(1);
        config.initialise();
        try {
            for (Object value : new Object[] {null, "plain text", new Order("Ada", 42)}) {
                TypedValue<Object> payload = new TypedValue<>(value, DataType.OBJECT);
                String buffered = transform(config, payload, false);
                assertEquals(buffered, transform(config, payload, true));
                if (value instanceof Order) {
                    assertTrue(buffered.contains("\"amount\""));
                }
            }
        } finally {
            config.dispose();
        }
    }

    private static String transform(LinaConfiguration config, TypedValue<Object> payload, boolean stream)
            throws IOException {
        var unused = new TypedValue<Object>(Map.of("unrelated", InputStream.nullInputStream()), DataType.OBJECT);
        var result = new LinaOperations().transform(config, "payload", null, payload, null,
                null, unused, null, null, stream, null, null);
        try (InputStream out = result.getOutput()) {
            return new String(out.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    @Test
    public void nestedSinglePassStreamsFailInsteadOfSilentlyBecomingNull() {
        var vars = new TypedValue<>(Map.of("one", new ByteArrayInputStream(new byte[0])), DataType.OBJECT);
        assertThrows(ModuleException.class, () -> LinaMuleBridge.toLinaInput("vars", vars, null));
    }
}
