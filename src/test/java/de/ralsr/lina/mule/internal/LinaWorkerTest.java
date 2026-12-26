package de.ralsr.lina.mule.internal;

import static org.junit.Assert.*;

import de.ralsr.lina.LinaInput;
import de.ralsr.lina.serve.LinaServeClient;
import de.ralsr.lina.serve.LinaServeWorkerException;
import de.ralsr.lina.serve.ServeRunOptions;
import de.ralsr.lina.serve.ServeScript;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Optional;
import org.junit.Test;
import org.mule.runtime.api.metadata.DataType;
import org.mule.runtime.api.metadata.MediaType;
import org.mule.runtime.api.metadata.TypedValue;
import org.mule.runtime.extension.api.exception.ModuleException;
import org.mule.runtime.extension.api.runtime.parameter.ParameterResolver;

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
    public void normalizedScriptNameAndDirectivesIdentifyACacheEntry() {
        String source = "%lina 0.1\noutput application/json\n---\npayload";
        var script = LinaScriptPreparer.prepare(source, null, null, null);
        assertEquals(script, LinaScriptPreparer.prepare(source.replace("\n", "\r\n"), null, null, null));
        assertEquals(script, LinaScriptPreparer.prepare("payload", null, null, null));
        assertNotEquals(script, LinaScriptPreparer.prepare(source, null, "application/csv", null));
        assertNotEquals(script, new LinaScriptPreparer.PreparedScript(source, "example.lina"));
    }

    @Test
    public void evictionReleasesTheHandleAfterItsLastActiveEvent() throws Exception {
        var config = TransformCallback.synchronousConfiguration();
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
    public void streamFramesRespectSlicesAndChunkBoundariesOnTheSameWorker() throws Exception {
        try (var binary = LinaBinaryResolver.resolve(null);
                var client = LinaServeClient.builder().binary(binary.path()).start();
                var script = client.compile("%lina 0.1\noutput text/plain\n---\npayload")) {
            for (int length : new int[]{0, 1, 8191, 8192, 8193, 65535, 65536, 65537, 200000, 7}) {
                String text = "x".repeat(length);
                byte[] bytes = ("before" + text + "after").getBytes(StandardCharsets.UTF_8);
                var input = new ByteArrayInputStream(bytes, 6, length);
                var output = new ByteArrayOutputStream();
                client.runStream(script, Map.of(), input, "text/plain", output, ServeRunOptions.defaults());
                assertEquals(text, output.toString(StandardCharsets.UTF_8));
                assertEquals(-1, input.read());
            }

            // A subclass can report nothing available while it still has data.
            var unknown = new ByteArrayInputStream("next".getBytes(StandardCharsets.UTF_8)) {
                @Override
                public int available() {
                    return 0;
                }
            };
            var output = new ByteArrayOutputStream();
            client.runStream(script, Map.of(), unknown, "text/plain", output, ServeRunOptions.defaults());
            assertEquals("next", output.toString(StandardCharsets.UTF_8));
        }
    }

    @Test(timeout = 15000)
    public void streamRequestsKeepTheirOwnPayloadHandleMimeAndLimits() throws Exception {
        try (var binary = LinaBinaryResolver.resolve(null);
                var client = LinaServeClient.builder().binary(binary.path()).start();
                var echo = client.compile("%lina 0.1\noutput text/plain\n---\npayload");
                var upper = client.compile("%lina 0.1\noutput text/plain\n---\nupper(payload)");
                var prop = client.compile("%lina 0.1\noutput text/plain\nimport prop from lina::Runtime\n---\nprop(\"tag\")")) {
            var defaults = ServeRunOptions.defaults();
            for (int i = 0; i < 12; i++) {
                String text = "value-" + i;
                assertEquals(text, runInline(client, echo, text, "text/plain", defaults));
            }
            assertEquals("VALUE", runInline(client, upper, "value", "text/plain", defaults));
            assertEquals("value", runInline(client, echo, "\"value\"", "application/json", defaults));
            assertEquals("\"value\"", runInline(client, echo, "\"value\"", "text/plain", defaults));
            var limit = ServeRunOptions.builder().maxOutputBytes(2).build();
            assertThrows(de.ralsr.lina.serve.LinaServeException.class, () ->
                    runInline(client, echo, "large", "text/plain", limit));
            assertEquals("ok", runInline(client, echo, "ok", "text/plain", limit));
            assertEquals("large", runInline(client, echo, "large", "text/plain", defaults));
            for (String tag : new String[]{"one", "two"}) {
                var options = ServeRunOptions.builder().property("tag", tag).build();
                assertEquals(tag, runInline(client, prop, "unused", "text/plain", options));
            }
        }
    }

    private static String runInline(LinaServeClient client, ServeScript script, String payload,
            String mime, ServeRunOptions options) {
        var input = new ByteArrayInputStream(payload.getBytes(StandardCharsets.UTF_8));
        var output = new ByteArrayOutputStream();
        client.runStream(script, Map.of(), input, mime, output, options);
        return output.toString(StandardCharsets.UTF_8);
    }

    @Test(timeout = 15000)
    public void smallRequestsCanExpandBeyondThePipeAndRecoverAfterAnError() throws Exception {
        try (var binary = LinaBinaryResolver.resolve(null);
                var client = LinaServeClient.builder().binary(binary.path()).requestTimeout(Duration.ofSeconds(5)).start();
                var script = client.compile("%lina 0.1\noutput application/json indent=false\n---\npayload map ((x) -> (1 to 20000))")) {
            for (String json : new String[]{"[1,2]", "[1,", "[1]"}) {
                var out = new ByteArrayOutputStream();
                var input = new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8));
                if (json.endsWith(",")) {
                    assertThrows(de.ralsr.lina.serve.LinaServeException.class, () ->
                            client.runStream(script, Map.of(), input, "application/json", out, ServeRunOptions.defaults()));
                } else {
                    client.runStream(script, Map.of(), input, "application/json", out, ServeRunOptions.defaults());
                    assertTrue(out.size() > 65536);
                    assertTrue(out.toString(StandardCharsets.UTF_8).trim().endsWith("19999,20000]]"));
                }
            }
        }
    }

    @Test(timeout = 10000)
    public void watchdogFollowsTheCurrentRequestAcrossSuccessfulRuns() throws Exception {
        try (var binary = LinaBinaryResolver.resolve(null);
                var client = LinaServeClient.builder().binary(binary.path()).requestTimeout(Duration.ofSeconds(1)).start();
                var script = client.compile("%lina 0.1\noutput application/json\n---\npayload + 1");
                var stalled = new PipedInputStream();
                var writer = new PipedOutputStream(stalled)) {
            for (int i = 0; i < 10; i++) {
                assertEquals("3", client.run(script, LinaInput.json("2")).text().trim());
            }
            // Leave the pipe open without writing. The watchdog must kill the
            // worker and unblock both directions of the pending request.
            var failure = assertThrows(LinaServeWorkerException.class, () ->
                    client.runStream(script, Map.of(), stalled, "application/json",
                            OutputStream.nullOutputStream(), ServeRunOptions.defaults()));
            assertTrue(failure.timedOut());
            assertFalse(client.isAlive());
        }
    }

    @Test
    public void spillFileRemainsReadableAfterTheProducerCloses() throws Exception {
        var buffer = new LinaMuleBridge.ThresholdOutputStream(4);
        InputStream result;
        try (buffer) {
            buffer.write("abcde".getBytes(StandardCharsets.UTF_8));
            result = (InputStream) buffer.takeResult(false);
        }
        try (result) {
            assertEquals("abcde", new String(result.readAllBytes(), StandardCharsets.UTF_8));
        }
    }

    public record Order(String name, long amount) {}

    @Test
    public void typedNullTextAndRecordValuesMatchInBothModes() throws Exception {
        var config = TransformCallback.synchronousConfiguration();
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
        var unused = new ParameterResolver<TypedValue<Object>>() {
            @Override
            public Optional<String> getExpression() {
                return Optional.of("#[vars]");
            }

            @Override
            public TypedValue<Object> resolve() {
                throw new AssertionError("an unused default should not be evaluated");
            }
        };
        var callback = new TransformCallback();
        new LinaOperations().transform(config, "payload", null, payload, null,
                null, unused, null, null, stream, null, null, callback);
        var result = callback.result();
        if (result.getOutput() instanceof byte[] bytes) {
            assertFalse("explicit streaming must still return a stream", stream);
            return new String(bytes, StandardCharsets.UTF_8);
        }
        try (InputStream out = (InputStream) result.getOutput()) {
            return new String(out.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    @Test
    public void nestedJsonBytesUseTheirMediaTypeAndRawBinaryStaysBinary() {
        var json = DataType.builder().type(byte[].class).mediaType(MediaType.APPLICATION_JSON).build();
        var bytes = "{\"order\":42}".getBytes(StandardCharsets.UTF_8);
        var typed = new TypedValue<>(bytes, json);
        assertEquals(Map.of("order", 42L), LinaMuleBridge.normalizeJavaObject(typed, 0, new IdentityHashMap<>()));
        assertEquals("AAH/", LinaMuleBridge.normalizeJavaObject(new byte[] {0, 1, -1}, 0, new IdentityHashMap<>()));
        var broken = new TypedValue<>(new byte[] {'{'}, json);
        assertThrows(ModuleException.class,
                () -> LinaMuleBridge.normalizeJavaObject(broken, 0, new IdentityHashMap<>()));
        var large = new TypedValue<>(new byte[2 * 1024 * 1024 + 1], json);
        var error = assertThrows(ModuleException.class,
                () -> LinaMuleBridge.normalizeJavaObject(large, 0, new IdentityHashMap<>()));
        assertTrue(error.getMessage().contains("2 MiB"));
    }

    @Test
    public void smallBinaryInputsReturnReusableJsonUnlessStreamingWasRequested() throws Exception {
        var config = TransformCallback.synchronousConfiguration();
        config.initialise();
        try {
            byte[] data = "[1,2]".getBytes(StandardCharsets.UTF_8);
            for (boolean streaming : new boolean[] {false, true}) {
                for (Object in : new Object[] {data, new ByteArrayInputStream(data)}) {
                    var json = DataType.builder().type(in.getClass()).mediaType(MediaType.APPLICATION_JSON).build();
                    var callback = new TransformCallback();
                    new LinaOperations().transform(config,
                            "%lina 0.1\noutput application/json indent=false\n---\npayload map ($ + 1)",
                            null, new TypedValue<>(in, json), null, null, null, null, null, streaming, null, null, callback);
                    var result = callback.result();
                    assertTrue(result.getAttributes().orElseThrow().isStreamed());
                    assertEquals(5L, result.getAttributes().orElseThrow().getOutputBytes());
                    if (streaming) {
                        try (InputStream out = (InputStream) result.getOutput()) {
                            assertEquals("[2,3]", new String(out.readAllBytes(), StandardCharsets.UTF_8));
                        }
                    } else {
                        assertArrayEquals("[2,3]".getBytes(StandardCharsets.UTF_8), (byte[]) result.getOutput());
                    }
                }
            }
        } finally {
            config.dispose();
        }
    }

    @Test
    public void nestedSinglePassStreamsFailInsteadOfSilentlyBecomingNull() {
        var vars = new TypedValue<>(Map.of("one", new ByteArrayInputStream(new byte[0])), DataType.OBJECT);
        assertThrows(ModuleException.class, () -> LinaMuleBridge.toLinaInput("vars", vars, null));
    }
}
