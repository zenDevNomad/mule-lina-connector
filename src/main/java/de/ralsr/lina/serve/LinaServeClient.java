package de.ralsr.lina.serve;

import de.ralsr.lina.LinaInput;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * One {@code lina serve} worker process, driven over its standard input and
 * output.
 *
 * <p>Requests are synchronous: a call writes one frame and waits for the
 * response with the same id. Calls from several threads are serialized; use
 * {@link LinaServePool} to run in parallel. A request that is not answered
 * within the request timeout kills the worker and throws
 * {@link LinaServeWorkerException}; so does a worker that exits or breaks its
 * pipes. After that, the client is unusable; check {@link #isAlive()}.
 *
 * <pre>{@code
 * try (LinaServeClient client = LinaServeClient.builder().binary("lina").start();
 *      ServeScript script = client.compile("output application/json\n---\npayload map $ * 2")) {
 *     ServeResult result = client.run(script, LinaInput.json("[1, 2, 3]"));
 *     result.text(); // [2, 4, 6] (pretty-printed)
 * }
 * }</pre>
 */
public final class LinaServeClient implements AutoCloseable {
    /** The protocol version this client speaks. */
    public static final long PROTOCOL = 2;

    private static final int STREAM_CHUNK_BYTES = 64 * 1024;

    private static Thread daemon(Runnable task, String name) {
        Thread thread = new Thread(null, task, name, 0, false);
        thread.setDaemon(true);
        thread.setContextClassLoader(ClassLoader.getSystemClassLoader());
        return thread;
    }

    private static final Duration SHUTDOWN_GRACE = Duration.ofSeconds(2);

    /** How to start a worker; shared by the client and pool builders. */
    record Settings(List<String> command, Map<String, String> environment, Path directory,
            ProcessBuilder.Redirect stderr, Duration requestTimeout, int maxResponseBytes) {}

    private final Settings settings;
    private final Process process;
    private final DataInputStream in;
    private final DataOutputStream out;
    private final int chunkBytes;
    private final int inlineBytes;
    // Duplex requests need a concurrent writer to avoid deadlock on full pipes.
    private final ExecutorService pump;
    // Own the timer just like the writer. A static timer can outlive an app's
    // scheduler thread group after the connector is undeployed.
    private final ScheduledThreadPoolExecutor timer;
    private final String linaVersion;
    /** The handles of the scripts compiled on this worker. Guarded by {@code this}. */
    private final Map<ServeScript, String> handles = new IdentityHashMap<>();
    /** Releases the scripts this client compiled for its own callers. */
    private final ServeScript.Owner owner = this::forget;
    private long nextId;
    private volatile boolean broken;
    private volatile boolean closed;

    private LinaServeClient(Settings settings) {
        this.settings = settings;
        ProcessBuilder builder = new ProcessBuilder(settings.command());
        builder.environment().putAll(settings.environment());
        if (settings.directory() != null) {
            builder.directory(settings.directory().toFile());
        }
        builder.redirectError(settings.stderr());
        try {
            process = builder.start();
        } catch (IOException e) {
            throw new LinaServeWorkerException("cannot start " + settings.command() + ": " + e.getMessage(), false, e);
        }
        pump = Executors.newSingleThreadExecutor(task -> daemon(task, "lina-serve-pump-" + process.pid()));
        timer = new ScheduledThreadPoolExecutor(1, task -> daemon(task, "lina-serve-watchdog-" + process.pid()));
        timer.setRemoveOnCancelPolicy(true);
        in = new DataInputStream(new BufferedInputStream(process.getInputStream()));
        out = new DataOutputStream(new BufferedOutputStream(process.getOutputStream(), 1 << 16));
        try {
            Map<String, Object> version = Json.object(call("version", null));
            long protocol = Json.integer(version, "protocol", -1);
            if (protocol != PROTOCOL) {
                throw new LinaServeWorkerException("the worker speaks protocol " + protocol
                        + ", this client protocol " + PROTOCOL, false, null);
            }
            long limit = Json.integer(version, "max_chunk_bytes", 0);
            if (limit < 1 || limit > STREAM_CHUNK_BYTES) {
                throw protocolFailure("invalid stream chunk limit " + limit);
            }
            chunkBytes = (int) limit;
            long inline = Json.integer(version, "max_inline_bytes", 0);
            if (inline < 0 || inline > limit) {
                throw protocolFailure("invalid inline payload limit " + inline);
            }
            inlineBytes = (int) inline;
            linaVersion = Json.string(version, "lina");
        } catch (RuntimeException e) {
            kill();
            if (e instanceof LinaServeWorkerException) {
                throw e;
            }
            throw new LinaServeWorkerException("the worker rejected `version`: " + e.getMessage(), false, e);
        }
    }

    static LinaServeClient start(Settings settings) {
        return new LinaServeClient(settings);
    }

    /** A builder; the binary defaults to {@code lina.serve.binary}, else {@code LINA_BINARY}, else {@code lina}. */
    public static Builder builder() {
        return new Builder();
    }

    /** The Lina version the worker reported. */
    public String linaVersion() {
        return linaVersion;
    }

    /** The process id of the worker. */
    public long pid() {
        return process.pid();
    }

    /** The worker process; a test hook. */
    Process process() {
        return process;
    }

    /** Whether the worker can take requests: not closed, not failed and still running. */
    public boolean isAlive() {
        return !closed && !broken && process.isAlive();
    }

    // ---- Public requests ----

    /** Compiles a script. Errors throw {@link LinaServeException}. */
    public ServeScript compile(String source) {
        return compile(source, null);
    }

    /**
     * Compiles a script. {@code name}, such as {@code orders.lina}, is used in
     * error locations.
     */
    public synchronized ServeScript compile(String source, String name) {
        return compile(source, name, owner);
    }

    /** Runs a script with {@code payload} as the input {@code payload}. */
    public ServeResult run(ServeScript script, LinaInput payload) {
        return run(script, Map.of("payload", payload), ServeRunOptions.defaults());
    }

    public ServeResult run(ServeScript script, Map<String, LinaInput> inputs) {
        return run(script, inputs, ServeRunOptions.defaults());
    }

    /**
     * Runs a compiled script. A script compiled by another client or a pool
     * is compiled on this worker first. A failed run throws
     * {@link LinaServeException} with the diagnostic's code.
     */
    public synchronized ServeResult run(ServeScript script, Map<String, LinaInput> inputs, ServeRunOptions options) {
        Objects.requireNonNull(inputs, "inputs");
        Objects.requireNonNull(options, "options");
        String handle = handleFor(script);
        try {
            return runHandle(handle, inputs, options);
        } catch (LinaServeException e) {
            if (!"LI092".equals(e.code())) {
                throw e;
            }
            // The worker lost the handle: compile it again.
            handles.remove(script);
            return runHandle(handleFor(script), inputs, options);
        }
    }

    /** Compiles {@code source}, runs it once and releases it. */
    public synchronized ServeResult run(String source, Map<String, LinaInput> inputs, ServeRunOptions options) {
        ServeScript script = compile(source, null, owner);
        try {
            return run(script, inputs, options);
        } finally {
            if (isAlive()) {
                script.close();
            }
        }
    }

    /**
     * Streams {@code payload} as raw binary chunks into the worker and writes
     * raw output chunks directly to {@code output}, avoiding base64 encoding
     * of the payload. Callers own both streams and must discard any partial
     * output if the call fails. Only supported plans read record by record.
     */
    public synchronized ServeStreamResult runStream(
            ServeScript script,
            Map<String, LinaInput> otherInputs,
            InputStream payload,
            String payloadMediaType,
            OutputStream output,
            ServeRunOptions options) {
        Objects.requireNonNull(script, "script");
        Objects.requireNonNull(otherInputs, "otherInputs");
        Objects.requireNonNull(payload, "payload");
        Objects.requireNonNull(output, "output");
        Objects.requireNonNull(options, "options");
        if (otherInputs.containsKey("payload")) {
            throw new IllegalArgumentException("the payload is already supplied as a stream");
        }
        Map<String, Object> params = runParams(handleFor(script), otherInputs, options);
        if (payloadMediaType != null && !payloadMediaType.isBlank()) {
            params.put("payload_mime", payloadMediaType);
        }
        Map<String, Object> result = Json.object(request("run_stream", params, settings.requestTimeout(),
                new Streams(payload, output)));
        if (result == null || !(result.get("streamed") instanceof Boolean streamed)) {
            throw protocolFailure("the streamed result is missing its execution mode");
        }
        return new ServeStreamResult(Json.string(result, "mime"), streamed, ServeLog.list(result.get("logs")));
    }

    /**
     * Stops the worker: asks it to shut down, then kills it if it has not
     * exited within two seconds. Waits for a request in progress.
     */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        if (!broken && process.isAlive()) {
            try {
                request("shutdown", null, SHUTDOWN_GRACE, null);
            } catch (RuntimeException ignored) {
                // The worker is killed below if it is still running.
            }
        }
        closed = true;
        timer.shutdownNow();
        pump.shutdownNow();
        try {
            out.close();
        } catch (IOException ignored) {
            // The pipe is gone already.
        }
        try {
            if (!process.waitFor(SHUTDOWN_GRACE.toMillis(), TimeUnit.MILLISECONDS)) {
                process.destroyForcibly();
            }
        } catch (InterruptedException e) {
            process.destroyForcibly();
            Thread.currentThread().interrupt();
        }
        handles.clear();
        lastHeader = null;
    }

    @Override
    public String toString() {
        return "LinaServeClient[pid " + process.pid() + (isAlive() ? "]" : ", dead]");
    }

    // ---- For the pool ----

    /** Kills the worker at once, also while another thread waits for a response. */
    void kill() {
        broken = true;
        // Process.destroyForcibly also closes the pipes and can wait for
        // their locks while the peer is stalled in a read or a write.
        process.toHandle().destroyForcibly();
        timer.shutdownNow();
        pump.shutdownNow();
    }

    synchronized ServeScript compile(String source, String name, ServeScript.Owner owner) {
        Objects.requireNonNull(source, "source");
        Map<String, Object> described = compileHandle(source, name);
        ServeScript script = new ServeScript(source, name, described, owner);
        handles.put(script, Json.string(described, "handle"));
        return script;
    }

    /** The script's handle on this worker, compiling it from source if needed. */
    synchronized String handleFor(ServeScript script) {
        script.requireOpen();
        String handle = handles.get(script);
        if (handle == null) {
            handle = Json.string(compileHandle(script.source(), script.name()), "handle");
            handles.put(script, handle);
        }
        return handle;
    }

    /** Releases the script on this worker, if it was compiled here. */
    synchronized void forget(ServeScript script) {
        String handle = handles.remove(script);
        if (handle != null && lastHeader != null && handle.equals(lastHeader.params.get("handle"))) {
            lastHeader = null;
        }
        if (handle != null && isAlive()) {
            try {
                call("release", Map.of("handle", handle));
            } catch (LinaServeException ignored) {
                // Unknown already: nothing to release.
            }
        }
    }

    /** Releases the handles of every closed script. */
    synchronized void forgetClosed() {
        List<ServeScript> closedScripts = new ArrayList<>();
        for (Iterator<ServeScript> it = handles.keySet().iterator(); it.hasNext();) {
            ServeScript script = it.next();
            if (script.isClosed()) {
                closedScripts.add(script);
            }
        }
        closedScripts.forEach(this::forget);
    }

    // ---- Protocol ----

    private Map<String, Object> compileHandle(String source, String name) {
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("source", source);
        if (name != null) {
            params.put("name", name);
        }
        Map<String, Object> described = Json.object(call("compile", params));
        if (Json.string(described, "handle") == null) {
            throw protocolFailure("`compile` returned no handle");
        }
        return described;
    }

    private static Map<String, Object> runParams(String handle, Map<String, LinaInput> inputs, ServeRunOptions options) {
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("handle", handle);
        if (!inputs.isEmpty()) {
            Base64.Encoder base64 = Base64.getEncoder();
            List<Object> encoded = new ArrayList<>(inputs.size());
            for (Map.Entry<String, LinaInput> input : inputs.entrySet()) {
                Map<String, Object> entry = new LinkedHashMap<>();
                entry.put("name", Objects.requireNonNull(input.getKey(), "input name"));
                entry.put("data", base64.encodeToString(Objects.requireNonNull(input.getValue(), "input").bytes()));
                if (input.getValue().mediaType() != null) {
                    entry.put("mime", input.getValue().mediaType());
                }
                encoded.add(entry);
            }
            params.put("inputs", encoded);
        }
        if (!options.toJson().isEmpty()) {
            params.put("options", options.toJson());
        }
        return params;
    }

    private ServeResult runHandle(String handle, Map<String, LinaInput> inputs, ServeRunOptions options) {
        Map<String, Object> result = Json.object(call("run", runParams(handle, inputs, options)));
        String output = Json.string(result, "output");
        if (output == null) {
            throw protocolFailure("`run` returned no output");
        }
        byte[] bytes;
        try {
            bytes = Base64.getDecoder().decode(output);
        } catch (IllegalArgumentException e) {
            throw protocolFailure("`run` returned invalid base64");
        }
        return new ServeResult(bytes, Json.string(result, "mime"), ServeLog.list(result.get("logs")));
    }

    private record Streams(InputStream payload, OutputStream output) {}

    private void sendPayload(InputStream payload, AtomicReference<Throwable> error) {
        try {
            // Only the JDK's concrete byte-array stream guarantees an exact
            // remaining length. Its transferTo writes the backing slice directly.
            int remaining = payload.getClass() == ByteArrayInputStream.class ? payload.available() : -1;
            if (remaining >= 0 && remaining <= chunkBytes) {
                if (remaining > 0) {
                    out.writeInt(remaining);
                    payload.transferTo(out);
                }
            } else {
                sendChunks(payload);
            }
            out.writeInt(0);
            out.flush();
        } catch (IOException | RuntimeException | Error cause) {
            // The worker is waiting for input. Wake the response reader even
            // when the caller disabled the watchdog, keeping the real cause.
            error.set(cause);
            kill();
        }
    }

    private void sendChunks(InputStream payload) throws IOException {
        out.flush(); // The first read may block on a live source.
        byte[] buf = new byte[chunkBytes];
        for (int n; (n = payload.read(buf)) != -1;) {
            if (n == 0) {
                throw new IOException("the payload stream returned zero bytes without reaching EOF");
            }
            out.writeInt(n);
            out.write(buf, 0, n);
            out.flush();
        }
    }

    private void receiveOutput(OutputStream output) throws IOException {
        byte[] buf = null;
        for (int n; (n = in.readInt()) != 0;) {
            if (n < 0 || n > chunkBytes || n > settings.maxResponseBytes()) {
                throw new IOException("invalid output chunk length " + Integer.toUnsignedLong(n));
            }
            // Small results usually fit in one short frame. Grow at most once
            // and never share caller-visible storage across requests.
            if (buf == null || buf.length < n) {
                buf = new byte[buf == null ? n : chunkBytes];
            }
            in.readFully(buf, 0, n);
            output.write(buf, 0, n);
        }
        output.flush();
    }

    private Object call(String method, Map<String, Object> params) {
        return request(method, params, settings.requestTimeout(), null);
    }

    // Requests are serialized. Keep an earlier wake-up when a new request
    // moves the deadline out, instead of waking the timer on every round trip.
    // The timer must never wait for the client lock held during pipe I/O.
    private final Watchdog watchdog = new Watchdog();

    private final class Watchdog implements Runnable {
        private ScheduledFuture<?> wake;
        private long deadline;
        private boolean armed;
        private boolean expired;

        synchronized void arm(Duration timeout) {
            if (timeout == null || timeout.isZero() || timeout.isNegative()) return;
            long nanos = timeout.toNanos();
            deadline = System.nanoTime() + nanos;
            armed = true;
            if (wake == null || wake.getDelay(TimeUnit.NANOSECONDS) > nanos) {
                if (wake != null) wake.cancel(false);
                wake = timer.schedule(this, nanos, TimeUnit.NANOSECONDS);
            }
        }

        synchronized boolean disarm() {
            armed = false;
            return expired;
        }

        @Override
        public synchronized void run() {
            // A cancelled wake-up may have been running during arm().
            if (wake == null || wake.getDelay(TimeUnit.NANOSECONDS) > 0) return;
            wake = null;
            if (!armed) return;
            long left = deadline - System.nanoTime();
            if (left > 0) {
                wake = timer.schedule(this, left, TimeUnit.NANOSECONDS);
            } else {
                expired = true;
                kill();
            }
        }
    }

    // Per-worker handles and options normally stay constant between runs.
    // Keep at most one small header, never payloads, extra inputs or properties.
    private record StreamHeader(Map<String, Object> params, byte[] suffix) {}
    private StreamHeader lastHeader;

    private byte[] requestSuffix(String method, Map<String, Object> params) {
        if (!"run_stream".equals(method) || params.containsKey("inputs")
                || (params.get("options") instanceof Map<?, ?> options && options.containsKey("properties"))) {
            return Json.requestSuffix(method, params);
        }
        if (lastHeader != null && lastHeader.params.equals(params)) {
            return lastHeader.suffix;
        }
        byte[] suffix = Json.requestSuffix(method, params);
        if (suffix.length <= 1024) {
            lastHeader = new StreamHeader(params, suffix);
        }
        return suffix;
    }

    /** Sends one request and returns its result, or throws its error. */
    private synchronized Object request(String method, Map<String, Object> params, Duration timeout, Streams streams) {
        if (closed) {
            throw new IllegalStateException("the client is closed");
        }
        if (broken || !process.isAlive()) {
            throw failure(method, "the worker is not running", null);
        }
        long id = ++nextId;
        // The worker advertises that it consumes the entire inline payload
        // before writing anything. available() is exact only for the JDK class.
        boolean inline = streams != null && inlineBytes > 0
                && streams.payload().getClass() == ByteArrayInputStream.class
                && ((ByteArrayInputStream) streams.payload()).available() <= inlineBytes;
        if (inline) {
            params.put("inline", true);
        }
        byte[] prefix = ("{\"jsonrpc\":\"2.0\",\"id\":" + id).getBytes(StandardCharsets.US_ASCII);
        byte[] suffix = requestSuffix(method, params);
        int length = Math.addExact(prefix.length, suffix.length);

        byte[] frame = null;
        Throwable failure = null;
        boolean timedOut;
        AtomicReference<Throwable> inputError = new AtomicReference<>();
        try {
            watchdog.arm(timeout);
            out.writeInt(length);
            out.write(prefix);
            out.write(suffix);
            if (streams == null) {
                out.flush();
            } else {
                if (inline) {
                    sendPayload(streams.payload(), inputError);
                } else {
                    pump.execute(() -> sendPayload(streams.payload(), inputError));
                }
                receiveOutput(streams.output());
            }
            // Protocol 2 drains the complete input before replying, even on
            // script errors, so no payload writer can overlap the next call.
            frame = readFrame(in, settings.maxResponseBytes());
        } catch (IOException | RuntimeException e) {
            failure = inputError.get() != null ? inputError.get() : e;
        } catch (Error e) {
            kill();
            throw e;
        } finally {
            timedOut = watchdog.disarm();
        }
        if (timedOut) {
            kill();
            throw new LinaServeWorkerException("lina serve worker (pid " + process.pid()
                    + ") did not answer `" + method + "` within " + timeout.toMillis() + " ms and was killed",
                    true, failure);
        }
        if (failure != null) {
            throw failure(method, failure instanceof EOFException ? "the worker closed its output" : failure.toString(),
                    failure);
        }

        Map<String, Object> response;
        try {
            response = Json.object(Json.parse(new String(frame, StandardCharsets.UTF_8)));
        } catch (Json.ParseException e) {
            throw failure(method, "the response is not JSON: " + e.getMessage(), e);
        }
        if (response == null) {
            throw failure(method, "the response is not an object", null);
        }
        if (!(response.get("id") instanceof Long responseId) || responseId != id) {
            // A frame-level error (id null) means the worker gave up on the stream.
            Map<String, Object> error = Json.object(response.get("error"));
            String detail = error != null ? "the worker reported: " + Json.string(error, "message")
                    : "the response has id " + response.get("id") + " instead of " + id;
            throw failure(method, detail, null);
        }
        Map<String, Object> error = Json.object(response.get("error"));
        if (error != null) {
            throw LinaServeException.of(error);
        }
        return response.get("result");
    }

    static byte[] readFrame(DataInputStream in, int limit) throws IOException {
        int length = in.readInt();
        if (length < 0 || length > limit) {
            throw new IOException("a response frame of " + Integer.toUnsignedLong(length)
                    + " bytes exceeds the limit of " + limit + " bytes");
        }
        // InputStream.readNBytes grows in chunks as bytes arrive. A truncated
        // response must never allocate the advertised frame size up front.
        byte[] frame = in.readNBytes(length);
        if (frame.length != length) {
            throw new EOFException("truncated response frame");
        }
        return frame;
    }

    private LinaServeWorkerException protocolFailure(String detail) {
        return failure("response", detail, null);
    }

    /** Marks the worker failed, kills it and describes why. */
    private LinaServeWorkerException failure(String method, String detail, Throwable cause) {
        kill();
        StringBuilder message = new StringBuilder("lina serve worker (pid ").append(process.pid()).append(") ")
                .append("failed during `").append(method).append("`: ").append(detail);
        try {
            if (process.waitFor(200, TimeUnit.MILLISECONDS)) {
                message.append(" (exit code ").append(process.exitValue()).append(')');
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return new LinaServeWorkerException(message.toString(), false, cause);
    }

    /** Builds a {@link LinaServeClient}, and the worker settings of a {@link LinaServePool}. */
    public static final class Builder {
        private String binary;
        private final List<String> args = new ArrayList<>();
        private final Map<String, String> environment = new LinkedHashMap<>();
        private Path directory;
        private ProcessBuilder.Redirect stderr = ProcessBuilder.Redirect.INHERIT;
        private Duration requestTimeout = Duration.ofSeconds(30);
        private int maxResponseBytes = 256 * 1024 * 1024;

        Builder() {
            binary = System.getProperty("lina.serve.binary");
            if (binary == null || binary.isBlank()) {
                binary = System.getenv("LINA_BINARY");
            }
            if (binary == null || binary.isBlank()) {
                binary = "lina";
            }
        }

        /** The {@code lina} executable: a path, or a name looked up on {@code PATH}. */
        public Builder binary(String binary) {
            this.binary = Objects.requireNonNull(binary, "binary");
            return this;
        }

        public Builder binary(Path binary) {
            return binary(binary.toString());
        }

        /** Arguments after {@code lina serve}, such as {@code --path}, {@code --time-zone} or {@code --timeout}. */
        public Builder args(String... args) {
            this.args.addAll(List.of(args));
            return this;
        }

        /** An environment variable of the worker, on top of this process's environment. */
        public Builder env(String name, String value) {
            environment.put(Objects.requireNonNull(name, "name"), Objects.requireNonNull(value, "value"));
            return this;
        }

        /** The working directory of the worker; relative module paths resolve against it. */
        public Builder directory(Path directory) {
            this.directory = directory;
            return this;
        }

        /** Where the worker's standard error goes; inherited by default. */
        public Builder stderr(ProcessBuilder.Redirect stderr) {
            this.stderr = Objects.requireNonNull(stderr, "stderr");
            return this;
        }

        /**
         * The longest a request may wait for its response, 30 seconds by
         * default; then the worker is killed. Zero waits forever.
         */
        public Builder requestTimeout(Duration timeout) {
            if (Objects.requireNonNull(timeout, "timeout").isNegative()) {
                throw new IllegalArgumentException("the timeout must not be negative");
            }
            this.requestTimeout = timeout;
            return this;
        }

        /** The largest response frame accepted (default 256 MiB). Larger frames break the worker. */
        public Builder maxResponseBytes(int bytes) {
            if (bytes < 0) {
                throw new IllegalArgumentException("the limit must not be negative");
            }
            this.maxResponseBytes = bytes;
            return this;
        }

        Settings settings() {
            List<String> command = new ArrayList<>();
            command.add(binary);
            command.add("serve");
            command.addAll(args);
            return new Settings(List.copyOf(command), Map.copyOf(environment), directory, stderr,
                    requestTimeout, maxResponseBytes);
        }

        /** Starts the worker and checks its protocol version. */
        public LinaServeClient start() {
            return new LinaServeClient(settings());
        }
    }
}
