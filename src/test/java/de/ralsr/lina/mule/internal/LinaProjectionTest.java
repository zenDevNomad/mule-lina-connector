package de.ralsr.lina.mule.internal;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.Assert.*;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.*;

import de.ralsr.lina.mule.api.LinaErrorType;
import de.ralsr.lina.mule.api.LinaMetadata;
import java.io.ByteArrayInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayDeque;
import java.util.Optional;
import java.util.concurrent.RejectedExecutionException;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mule.runtime.api.metadata.DataType;
import org.mule.runtime.api.metadata.MediaType;
import org.mule.runtime.api.metadata.TypedValue;
import org.mule.runtime.api.scheduler.Scheduler;
import org.mule.runtime.api.streaming.bytes.CursorStream;
import org.mule.runtime.api.streaming.bytes.CursorStreamProvider;
import org.mule.runtime.extension.api.runtime.operation.Result;
import org.mule.runtime.extension.api.runtime.parameter.ParameterResolver;

public class LinaProjectionTest {
    private static final String SCRIPT = "%lina 0.1\noutput application/json indent=false\n---\npayload map {id: $.id}";
    private static final byte[] DATA = "[{\"id\":42,\"other\":1}]".getBytes(UTF_8);
    private final Scheduler scheduler = mock(Scheduler.class);
    private final ArrayDeque<Runnable> tasks = new ArrayDeque<>();
    private final LinaConfiguration config = TransformCallback.configuration(scheduler);
    private String script = SCRIPT;
    private MediaType type = MediaType.APPLICATION_JSON;
    private String override;
    private boolean streaming;
    private Long timeout;
    private Long memory;
    private ParameterResolver<TypedValue<Object>> vars;

    @Before
    public void start() throws Exception {
        doAnswer(call -> {
            tasks.add(call.getArgument(0, Runnable.class));
            return null;
        }).when(scheduler).execute(any());
        config.getServeOptions().setServeBinary(System.getProperty("serveBinary"));
        config.getLanguageOptions().setAutoHeader(false);
        config.initialise();
    }

    @After
    public void stop() {
        config.dispose();
        verify(scheduler, atLeastOnce()).stop();
        assertTrue(tasks.isEmpty());
    }

    private TransformCallback submit(Object input) {
        var callback = new TransformCallback();
        var dataType = DataType.builder().type(input.getClass()).mediaType(type).build();
        new LinaOperations().transform(config, script, null, new TypedValue<>(input, dataType), override,
                null, vars, null, null, streaming, timeout, memory, callback);
        return callback;
    }

    private TransformCallback worker(Object input) {
        var callback = submit(input);
        assertEquals("must be deferred", 0, callback.calls);
        assertEquals(1, tasks.size());
        tasks.remove().run();
        assertEquals(1, callback.calls);
        return callback;
    }

    private Result<Object, LinaMetadata> inline(Object input) {
        var callback = submit(input);
        assertTrue("must complete inline", tasks.isEmpty());
        return callback.result();
    }

    @Test
    public void missCompilesOnlyOnSchedulerAndHitsMatchWorker() {
        var miss = submit(DATA);
        assertEquals(0, miss.calls);
        assertNull(config.getCachedIfPresent(LinaScriptPreparer.prepare(script, null, null, config.getLanguageOptions())));
        tasks.remove().run();
        var reference = miss.result();
        assertArrayEquals("[{\"id\":42}]".getBytes(UTF_8), (byte[]) reference.getOutput());
        var remaining = new ByteArrayInputStream(("prefix" + new String(DATA, UTF_8)).getBytes(UTF_8));
        assertEquals(6, remaining.skip(6));
        for (Object value : new Object[] {DATA, new ByteArrayInputStream(DATA), remaining}) {
            var hit = inline(value);
            assertArrayEquals((byte[]) reference.getOutput(), (byte[]) hit.getOutput());
            assertEquals(reference.getByteLength(), hit.getByteLength());
            assertEquals(reference.getMediaType(), hit.getMediaType());
            var meta = reference.getAttributes().orElseThrow();
            var actual = hit.getAttributes().orElseThrow();
            assertEquals(new LinaMetadata(meta.getOutputMediaType(), actual.getExecutionTimeMs(), meta.getScriptName(),
                    meta.getBackend(), meta.isStreamed(), meta.getOutputBytes(), meta.getLogMessages()), actual);
        }
        assertEquals(0, remaining.available());
    }

    @Test
    public void cachedSingleValuesMatchWorkerBytesAndMaterializedMetadata() {
        String header = "%lina 0.1\noutput application/json indent=false\n---\n";
        script = header + "{id:payload.id, n:sizeOf(payload.lines), amount:payload.price * payload.qty}";
        byte[] order = "{\"lines\":[1,null],\"id\":\"\u20ac\",\"qty\":4,\"price\":3}".getBytes(UTF_8);
        var reference = worker(order).result();
        var hit = inline(new ByteArrayInputStream(order));
        assertArrayEquals((byte[]) reference.getOutput(), (byte[]) hit.getOutput());
        assertEquals(reference.getByteLength(), hit.getByteLength());
        assertEquals(reference.getMediaType(), hit.getMediaType());
        assertFalse(reference.getAttributes().orElseThrow().isStreamed());
        assertFalse(hit.getAttributes().orElseThrow().isStreamed());

        script = header + "payload + 1";
        var miss = worker("9".getBytes(UTF_8)).result();
        assertArrayEquals((byte[]) miss.getOutput(), (byte[]) inline("9".getBytes(UTF_8)).getOutput());
        var decimal = new ByteArrayInputStream("1.50".getBytes(UTF_8));
        assertArrayEquals("2.5".getBytes(UTF_8), (byte[]) worker(decimal).result().getOutput());
        // Addition is overloaded for arrays. The worker decides those semantics.
        assertArrayEquals("[1,1]".getBytes(UTF_8), (byte[]) worker("[1]".getBytes(UTF_8)).result().getOutput());
        assertEquals(LinaErrorType.FORMAT_ERROR, worker("1 2".getBytes(UTF_8)).error().getType());
    }

    @Test
    public void declinedStreamReplaysOnlyRemainingBytesAndPreservesFormatErrors() {
        worker(DATA).result();
        byte[] duplicate = "[{\"id\":1,\"id\":2}]".getBytes(UTF_8);
        var reference = worker(duplicate).result();
        var stream = new ByteArrayInputStream(("skip" + new String(duplicate, UTF_8)).getBytes(UTF_8));
        assertEquals(4, stream.skip(4));
        assertArrayEquals((byte[]) reference.getOutput(), (byte[]) worker(stream).result().getOutput());
        var failure = worker(new ByteArrayInputStream("[{\"id\":]".getBytes(UTF_8))).error();
        assertEquals(LinaErrorType.FORMAT_ERROR, failure.getType());
        streaming = true;
        var direct = worker("[{\"id\":]".getBytes(UTF_8)).error();
        assertEquals(direct.getMessage(), failure.getMessage());
        streaming = false;
        inline(DATA);
    }

    @Test
    public void mediaTypePrecedenceAndCharset() {
        worker(DATA).result();
        type = MediaType.parse("application/json; charset=ISO-8859-1");
        worker(DATA).result();
        override = "text/json; charset=UTF-8";
        inline(DATA);
        override = "application/vnd.orders+json";
        inline(DATA);
        type = MediaType.APPLICATION_JSON;
        override = "application/json; charset=ISO-8859-1";
        worker(DATA).result();
        override = null;
        type = MediaType.ANY;
        worker(DATA).result();
        script = SCRIPT.replace("output ", "input payload application/json\noutput ");
        worker(DATA).result();
        inline(DATA);
        type = MediaType.parse("application/json; charset=ISO-8859-1");
        worker(DATA).result();
    }

    @Test
    public void streamRequestsAndUnknownSourcesAlwaysUseWorker() throws Exception {
        worker(DATA).result();
        var subclass = new ByteArrayInputStream(DATA) {};
        var pending = submit(subclass);
        assertEquals(DATA.length, subclass.available());
        tasks.remove().run();
        pending.result();
        worker(new FilterInputStream(new ByteArrayInputStream(DATA)) {}).result();
        var provider = mock(CursorStreamProvider.class);
        var cursor = mock(CursorStream.class, delegatesTo(new ByteArrayInputStream(DATA)));
        when(provider.openCursor()).thenReturn(cursor);
        pending = submit(provider);
        verifyNoInteractions(provider);
        tasks.remove().run();
        pending.result();
        verify(cursor).close();
        byte[] padded = (new String(DATA, UTF_8) + " ".repeat(8192 - DATA.length)).getBytes(UTF_8);
        inline(padded);
        var large = java.util.Arrays.copyOf(padded, 8193);
        large[8192] = ' ';
        worker(large).result();
        worker(new ByteArrayInputStream(large)).result();
        streaming = true;
        ((InputStream) worker(DATA).result().getOutput()).close();
        streaming = false;
        script = SCRIPT.replace("output ", "input payload application/json streaming=true\noutput ");
        ((InputStream) worker(DATA).result().getOutput()).close();
        ((InputStream) worker(DATA).result().getOutput()).close();
    }

    @Test
    public void customExpressionsLimitsAndUnsupportedScriptsAreDeferred() {
        worker(DATA).result();
        timeout = 10L;
        worker(DATA).result();
        timeout = null;
        memory = 1_000_000L;
        worker(DATA).result();
        memory = null;
        vars = new ParameterResolver<>() {
            public Optional<String> getExpression() { return Optional.of("#[vars.custom]"); }
            public TypedValue<Object> resolve() { throw new AssertionError("custom input"); }
        };
        assertEquals("custom input", worker(DATA).error().getCause().getMessage());
        vars = null;
        script = SCRIPT.replace("$.id", "$.id + 1");
        worker(DATA).result();
        assertArrayEquals("[{\"id\":43}]".getBytes(UTF_8), (byte[]) worker(DATA).result().getOutput());
    }

    @Test
    public void configuredLimitsAreEnforcedByRust() throws Exception {
        config.dispose();
        config.getLimitOptions().setMaxOutputBytes(2);
        config.initialise();
        assertEquals(LinaErrorType.LIMIT_EXCEEDED, worker(DATA).error().getType());
        assertEquals(LinaErrorType.LIMIT_EXCEEDED, worker(DATA).error().getType());
    }

    @Test
    public void tightDepthAndStringLimitsDeferEvenAfterCompilation() throws Exception {
        config.dispose();
        var limits = config.getLimitOptions();
        limits.setMaxJsonDepth(1);
        config.initialise();
        worker(DATA);
        worker(DATA);
        config.dispose();
        limits.setMaxJsonDepth(1000);
        limits.setMaxStringBytes(3);
        config.initialise();
        // The entire input exceeds the conservative bound, even though its strings fit.
        byte[] text = "[{\"id\":\"ok\"}]".getBytes(UTF_8);
        assertArrayEquals(text, (byte[]) worker(text).result().getOutput());
        assertArrayEquals(text, (byte[]) worker(text).result().getOutput());
    }

    @Test
    public void clockAndSeedDisableProjection() throws Exception {
        config.dispose();
        config.getLanguageOptions().setFixedClockIso("2026-06-01T12:00:00Z");
        config.initialise();
        worker(DATA).result();
        worker(DATA).result();
        config.dispose();
        config.getLanguageOptions().setFixedClockIso(null);
        config.getLanguageOptions().setRandomSeed(42L);
        config.initialise();
        worker(DATA).result();
        worker(DATA).result();
    }

    @Test
    public void productionDefaultsHitAndSmallStepBudgetDefers() throws Exception {
        worker(DATA).result();
        inline(DATA);
        config.dispose();
        var limits = config.getLimitOptions();
        assertEquals(500, limits.getMaxCallDepth());
        limits.setMaxMemoryBytes(512L << 20);
        limits.setTimeoutMs(120_000);
        config.initialise();
        worker(DATA).result();
        inline(DATA);
        config.dispose();
        limits.setMaxSteps(5);
        config.initialise();
        worker(DATA).result();
        worker(DATA).result();
    }

    @Test
    public void streamedMetadataDependsOnInputEvenWhenAllRowsAreFiltered() {
        byte[] empty = "[]".getBytes(UTF_8);
        byte[] row = "[{\"x\":1}]".getBytes(UTF_8);
        script = SCRIPT.replace("{id: $.id}", "$.x");
        worker(row).result();
        assertFalse(worker(new ByteArrayInputStream(empty)).result().getAttributes().orElseThrow().isStreamed());
        assertTrue(inline(row).getAttributes().orElseThrow().isStreamed());
        script = script.replace("payload map", "(payload filter ($.x > 1)) map");
        assertTrue(worker(row).result().getAttributes().orElseThrow().isStreamed());
        var hit = inline(row);
        assertArrayEquals(empty, (byte[]) hit.getOutput());
        assertTrue(hit.getAttributes().orElseThrow().isStreamed());
    }

    @Test
    public void disposalCancelsQueuedWorkAndRejectsNewSubmissionsExactlyOnce() {
        var queued = submit(DATA);
        assertEquals(0, queued.calls);
        var retained = tasks.remove();
        config.dispose();
        assertEquals(LinaErrorType.BACKEND, queued.error().getType());
        assertEquals(LinaErrorType.BACKEND, submit(DATA).error().getType());
        retained.run();
        assertEquals(1, queued.calls);
        assertTrue(tasks.isEmpty());
    }

    @Test
    public void accessUpdatesEvictionOrderAndReleasedEntriesCannotBeRetained() {
        config.getLimitOptions().setScriptCacheSize(2);
        var a = new LinaScriptPreparer.PreparedScript(SCRIPT, "a");
        var b = new LinaScriptPreparer.PreparedScript(SCRIPT, "b");
        var c = new LinaScriptPreparer.PreparedScript(SCRIPT, "c");
        config.getOrCompile(a).close();
        var old = config.getOrCompile(b);
        old.close();
        config.getCachedIfPresent(a).close();
        config.getOrCompile(c).close();
        assertNull(config.getCachedIfPresent(b));
        assertTrue(old.script.isClosed());
        assertFalse(old.retain());
        config.getCachedIfPresent(a).close();
    }

    @Test
    public void schedulerAndTaskCannotBothCompleteTheCallback() {
        doAnswer(call -> {
            call.getArgument(0, Runnable.class).run();
            throw new RejectedExecutionException("after execution");
        }).when(scheduler).execute(any());
        submit(DATA).result();
        doAnswer(call -> {
            tasks.add(call.getArgument(0, Runnable.class));
            throw new RejectedExecutionException("before execution");
        }).when(scheduler).execute(any());
        streaming = true;
        var rejected = submit(DATA);
        tasks.remove().run();
        assertEquals("before execution", rejected.error().getCause().getMessage());
    }

    @Test
    public void defaultResolverAndAutoHeaderDoNotPreventHits() {
        config.getLanguageOptions().setAutoHeader(true);
        vars = new ParameterResolver<>() {
            public Optional<String> getExpression() { return Optional.of("#[vars]"); }
            public TypedValue<Object> resolve() { throw new AssertionError("unused default"); }
        };
        worker(DATA).result();
        inline(DATA);
        script = "payload map {id: $.id}";
        var expected = worker(DATA).result();
        assertArrayEquals((byte[]) expected.getOutput(), (byte[]) inline(DATA).getOutput());
    }

    @Test
    public void schedulerFailuresAndIoErrorsCompleteOnce() {
        var broken = new InputStream() {
            @Override
            public int read() throws IOException { throw new IOException("broken"); }
        };
        assertEquals(LinaErrorType.BACKEND, worker(broken).error().getType());
        doThrow(new RejectedExecutionException("full"), new IllegalStateException("stopped"),
                new AssertionError("fault")).when(scheduler).execute(any());
        for (String message : new String[] {"full", "stopped", "fault"}) {
            assertEquals(message, submit("text").error().getCause().getMessage());
        }
    }
}
