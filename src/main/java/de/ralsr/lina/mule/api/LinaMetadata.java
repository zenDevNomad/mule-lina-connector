package de.ralsr.lina.mule.api;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Execution metadata exposed as Mule message {@code attributes} after running a
 * Lina transformation.
 */
public final class LinaMetadata implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String outputMediaType;
    private final long executionTimeMs;
    private final String scriptName;
    private final String backend;
    private final boolean streamed;
    private final long outputBytes;
    private final List<String> logMessages;

    public LinaMetadata(String outputMediaType, long executionTimeMs, String scriptName, String backend,
            boolean streamed, long outputBytes, List<String> logMessages) {
        this.outputMediaType = outputMediaType;
        this.executionTimeMs = executionTimeMs;
        this.scriptName = scriptName;
        this.backend = backend;
        this.streamed = streamed;
        this.outputBytes = outputBytes;
        this.logMessages = logMessages == null
                ? Collections.emptyList()
                : Collections.unmodifiableList(new ArrayList<>(logMessages));
    }

    public String getOutputMediaType() {
        return outputMediaType;
    }

    public long getExecutionTimeMs() {
        return executionTimeMs;
    }

    public String getScriptName() {
        return scriptName;
    }

    public String getBackend() {
        return backend;
    }

    public boolean isStreamed() {
        return streamed;
    }

    public long getOutputBytes() {
        return outputBytes;
    }

    public List<String> getLogMessages() {
        return logMessages;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof LinaMetadata that)) {
            return false;
        }
        return executionTimeMs == that.executionTimeMs
                && streamed == that.streamed
                && outputBytes == that.outputBytes
                && Objects.equals(outputMediaType, that.outputMediaType)
                && Objects.equals(scriptName, that.scriptName)
                && Objects.equals(backend, that.backend)
                && Objects.equals(logMessages, that.logMessages);
    }

    @Override
    public int hashCode() {
        return Objects.hash(outputMediaType, executionTimeMs, scriptName, backend, streamed, outputBytes, logMessages);
    }

    @Override
    public String toString() {
        return "LinaMetadata[script=" + scriptName + ", mediaType=" + outputMediaType
                + ", backend=" + backend + ", streamed=" + streamed
                + ", executionTimeMs=" + executionTimeMs + ", outputBytes=" + outputBytes + "]";
    }
}
