package de.ralsr.lina.mule;

import de.ralsr.lina.serve.Json;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mule.functional.junit4.MuleArtifactFunctionalTestCase;
import org.mule.runtime.api.metadata.DataType;
import org.mule.runtime.api.metadata.MediaType;
import org.mule.runtime.api.streaming.bytes.CursorStreamProvider;
import org.mule.test.runner.ArtifactClassLoaderRunnerConfig;

/**
 * Warm Transform Message and Lina flows in one runtime. The website harness
 * generates the inputs, checks every output and publishes the measured XML.
 */
@ArtifactClassLoaderRunnerConfig(exportPluginClasses = Json.class)
public class MuleBenchmarks extends MuleArtifactFunctionalTestCase {

    private static final List<String> ENGINES = List.of("dw", "lina");
    private static final DataType CUSTOMERS = DataType.builder()
            .type(CursorStreamProvider.class).mediaType(MediaType.APPLICATION_JSON).build();

    @BeforeClass
    public static void requireOptIn() {
        Assume.assumeTrue("Run via the website benchmark harness", Boolean.getBoolean("runMuleBench"));
    }

    @Override
    protected String getConfigFile() {
        return "bench-mule-config.xml";
    }

    @Test
    public void runMuleBenchmarks() throws Exception {
        Path dir = Path.of(System.getProperty("muleBenchDir"));
        Map<String, Object> timings = new LinkedHashMap<>();
        for (Case job : List.of(
                new Case("api-small", "orders-small.json"),
                new Case("json-filter", "orders-50k.json"),
                new Case("json-groupby", "orders-50k.json"),
                new Case("json-sort", "orders-25k.json"),
                new Case("json-join", "orders-25k.json"),
                new Case("csv-to-json", "users-100k.csv"),
                new Case("xml-to-json", "orders-25k.xml"),
                new Case("xml-to-xml", "orders-25k.xml"),
                new Case("json-stream", "orders-250k.json"),
                new Case("scale-5000", "orders-5000.json"),
                new Case("scale-25000", "orders-25k.json"),
                new Case("scale-100000", "orders-100000.json"))) {
            timings.put(job.id, measure(dir, job));
        }
        Files.writeString(dir.resolve("mule-results.json"), Json.write(Map.of(
                "muleRuntimeVersion", System.getProperty("benchmark.muleVersion"),
                "dataWeaveVersion", System.getProperty("benchmark.weaveVersion"),
                "connectorVersion", System.getProperty("benchmark.connectorVersion"),
                "javaVersion", System.getProperty("java.version"),
                "workloads", timings)));
    }

    private record Case(String id, String input) {
        String flow() {
            return id.startsWith("scale-") || id.equals("api-small") ? "json-filter" : id;
        }

        MediaType mediaType() {
            if (input.endsWith(".csv")) return MediaType.parse("application/csv; streaming=true");
            if (input.endsWith(".xml")) return MediaType.APPLICATION_XML;
            if (id.equals("json-stream")) return MediaType.parse("application/json; streaming=true");
            return MediaType.APPLICATION_JSON;
        }
    }

    private Map<String, Object> measure(Path dir, Case job) throws Exception {
        Path path = dir.resolve(job.input);
        byte[] bytes = job.id.equals("json-stream") ? null : Files.readAllBytes(path);
        Object customers = null;
        if (job.id.equals("json-join")) {
            var factory = muleContext.getStreamingManager().forBytes().getDefaultCursorProviderFactory();
            customers = factory.of(testEvent().getContext(),
                    new ByteArrayInputStream(Files.readAllBytes(dir.resolve("customers.json"))));
        }

        int warmups = job.id.equals("api-small") ? 20 : 5;
        int runs = job.id.equals("api-small") ? 31 : 7;
        double[][] times = new double[ENGINES.size()][runs];
        for (int round = 0; round < warmups + runs; round++) {
            // Alternate the order so one engine does not always pay for the first run.
            for (int i = 0; i < ENGINES.size(); i++) {
                int index = (round + i) % ENGINES.size();
                String engine = ENGINES.get(index);
                String flow = engine + "-" + job.flow();
                try (InputStream input = bytes == null ? Files.newInputStream(path) : new ByteArrayInputStream(bytes)) {
                    var runner = flowRunner(flow).withPayload(input).withMediaType(job.mediaType()).keepStreamsOpen();
                    if (customers != null) {
                        runner.withVariable("customers", customers, CUSTOMERS);
                    }
                    long start = System.nanoTime();
                    byte[] output = drain(runner.run().getMessage().getPayload().getValue());
                    long elapsed = System.nanoTime() - start;
                    if (round >= warmups) {
                        times[index][round - warmups] = elapsed / 1_000_000.0;
                    }
                    if (round == warmups + runs - 1) {
                        Files.write(dir.resolve("out-mule-" + job.id + "-" + engine), output);
                    }
                }
            }
        }

        Map<String, Object> results = new LinkedHashMap<>();
        for (int i = 0; i < ENGINES.size(); i++) {
            double[] sorted = times[i].clone();
            Arrays.sort(sorted);
            double median = sorted[runs / 2];
            System.out.printf(Locale.ROOT, "%s %s median %.3f ms%n", job.id, ENGINES.get(i), median);
            results.put("mule-" + ENGINES.get(i), Map.of(
                    "medianMs", median, "minMs", sorted[0], "maxMs", sorted[runs - 1],
                    "runs", Arrays.stream(times[i]).boxed().toList(), "warmups", warmups));
        }
        return results;
    }

    private static byte[] drain(Object value) throws Exception {
        if (value instanceof byte[] bytes) return bytes;
        if (value instanceof CharSequence text) return text.toString().getBytes(StandardCharsets.UTF_8);
        if (value instanceof CursorStreamProvider provider) {
            try (InputStream stream = provider.openCursor()) {
                return stream.readAllBytes();
            } finally {
                provider.close();
                provider.releaseResources();
            }
        }
        if (value instanceof InputStream stream) {
            try (stream) {
                return stream.readAllBytes();
            }
        }
        throw new IllegalStateException("Expected a serialized flow result, received " + value);
    }
}
