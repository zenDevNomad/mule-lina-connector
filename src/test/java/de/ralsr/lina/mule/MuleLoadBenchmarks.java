package de.ralsr.lina.mule;

import de.ralsr.lina.mule.api.LinaServeOptions;
import de.ralsr.lina.serve.Json;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.CRC32C;
import java.util.zip.CheckedOutputStream;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mule.functional.api.flow.FlowRunner;
import org.mule.functional.junit4.MuleArtifactFunctionalTestCase;
import org.mule.runtime.api.metadata.MediaType;
import org.mule.runtime.api.streaming.bytes.CursorStreamProvider;
import org.mule.runtime.core.privileged.event.BaseEventContext;
import org.mule.test.runner.ArtifactClassLoaderRunnerConfig;

/** One engine per fork. The website load harness supplies isolated flows and samples RSS. */
@ArtifactClassLoaderRunnerConfig(exportPluginClasses = Json.class)
public class MuleLoadBenchmarks extends MuleArtifactFunctionalTestCase {
    private final String engine = System.getProperty("load.engine");

    @BeforeClass
    public static void requireOptIn() {
        Assume.assumeTrue(Boolean.getBoolean("runMuleBench") && System.getProperty("load.engine") != null);
    }

    @Override
    protected String getConfigFile() {
        return System.getProperty("load.config");
    }

    private record Job(String name, String flow, MediaType type, Path path, byte[] input, long checksum) {}

    @Test
    public void runLoad() throws Exception {
        Path dir = Path.of(System.getProperty("muleBenchDir"));
        String profile = System.getProperty("load.profile");
        // The memory sampler opens runtime.json as soon as it exists.
        Path runtime = dir.resolve("runtime.tmp");
        Files.writeString(runtime, Json.write(Map.of(
                "pid", ProcessHandle.current().pid(), "heapLimit", Runtime.getRuntime().maxMemory(),
                "defaultWorkers", new LinaServeOptions().getServePoolSize(),
                "mule", System.getProperty("benchmark.muleVersion"), "java", System.getProperty("java.version"),
                "dw", System.getProperty("benchmark.weaveVersion"), "connector", System.getProperty("benchmark.connectorVersion"))));
        Files.move(runtime, dir.resolve("runtime.json"), StandardCopyOption.ATOMIC_MOVE);
        boolean mixed = profile.equals("mixed");
        List<Job> jobs = new ArrayList<>();
        for (String name : mixed ? List.of("small", "batch", "stream") : List.of(profile)) {
            boolean stream = name.equals("stream");
            Path path = dir.resolve(name + ".json");
            Job job = new Job(name, engine + (stream ? "-json-stream" : "-json-filter"),
                    stream ? MediaType.parse("application/json; streaming=true") : MediaType.APPLICATION_JSON,
                    path, stream ? null : Files.readAllBytes(path), 0);
            // The harness checks these reference bytes against an independent transformation.
            long checksum;
            try (OutputStream out = Files.newOutputStream(dir.resolve(name + ".out"))) {
                checksum = invoke(job, out);
            }
            jobs.add(new Job(name, job.flow, job.type, path, job.input, checksum));
        }
        for (int clients : mixed ? new int[]{4} : new int[]{1, 4, 8}) {
            runPhase(jobs, clients, Integer.getInteger("load.warmup"), null);
            runPhase(jobs, clients, Integer.getInteger("load.seconds"), dir.resolve(clients + ".tsv"));
        }
    }

    private void runPhase(List<Job> jobs, int clients, int seconds, Path report) throws Exception {
        var pool = Executors.newFixedThreadPool(clients);
        var ready = new CountDownLatch(clients);
        var sequence = new AtomicInteger();
        List<Future<Void>> results = new ArrayList<>();
        try {
            var startTime = new CompletableFuture<Long>();
            for (int i = 0; i < clients; i++) {
                int client = i;
                results.add(pool.submit(() -> {
                    ready.countDown();
                    long origin = startTime.get();
                    long deadline = origin + TimeUnit.SECONDS.toNanos(seconds);
                    // Bound the recorder's memory even when a small flow runs millions of times.
                    try (var writer = report == null ? null : Files.newBufferedWriter(Path.of(report + "." + client))) {
                        while (System.nanoTime() < deadline) {
                            int slot = sequence.getAndIncrement() % 100;
                            Job job = jobs.get(jobs.size() == 1 || slot % 10 != 9 ? 0 : slot == 99 ? 2 : 1);
                            long before = System.nanoTime();
                            long checksum = invoke(job, OutputStream.nullOutputStream());
                            long end = System.nanoTime();
                            if (checksum != job.checksum) throw new AssertionError("Invalid output for " + job.name);
                            if (writer != null) writer.write(job.name + "\t" + (end - origin) + "\t" + (end - before) + "\n");
                        }
                    }
                    return null;
                }));
            }
            ready.await();
            long epochMs = System.currentTimeMillis();
            startTime.complete(System.nanoTime());
            for (var result : results) result.get();
            if (report != null) Files.writeString(report, Long.toString(epochMs));
        } finally {
            pool.shutdownNow();
            pool.awaitTermination(30, TimeUnit.SECONDS);
        }
    }

    private long invoke(Job job, OutputStream destination) throws Exception {
        // FunctionalTestCase.flowRunner retains every runner until teardown.
        var runner = new FlowRunner(registry, job.flow);
        var out = new CheckedOutputStream(destination, new CRC32C());
        try (InputStream input = job.input == null ? Files.newInputStream(job.path) : new ByteArrayInputStream(job.input)) {
            // The response can arrive before Mule finishes its completion listeners.
            // Register last, so disposing the runner cannot clear their event result.
            var completed = new CountDownLatch(1);
            var event = runner.withPayload(input).withMediaType(job.type).keepStreamsOpen().buildEvent();
            var context = (BaseEventContext) event.getContext();
            context.onBeforeResponse((response, error) -> context.onComplete((result, cause) -> completed.countDown()));
            Object value = runner.run().getMessage().getPayload().getValue();
            if (value instanceof CursorStreamProvider provider) {
                try (InputStream stream = provider.openCursor()) {
                    stream.transferTo(out);
                } finally {
                    provider.close();
                    provider.releaseResources();
                }
            } else if (value instanceof InputStream stream) {
                try (stream) {
                    stream.transferTo(out);
                }
            } else if (value instanceof byte[] bytes) {
                out.write(bytes);
            } else if (value instanceof CharSequence text) {
                out.write(text.toString().getBytes(StandardCharsets.UTF_8));
            } else {
                throw new IllegalStateException("Expected serialized output");
            }
            if (!completed.await(30, TimeUnit.SECONDS)) throw new AssertionError("Mule event did not complete");
            return out.getChecksum().getValue();
        } finally {
            runner.dispose();
        }
    }
}
