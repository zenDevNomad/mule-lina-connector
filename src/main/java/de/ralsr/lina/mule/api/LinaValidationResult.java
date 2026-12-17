package de.ralsr.lina.mule.api;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Result returned by the {@code lina:check} validation operation.
 */
public final class LinaValidationResult implements Serializable {
    private static final long serialVersionUID = 1L;

    private final boolean valid;
    private final String outputMediaType;
    private final List<String> declaredInputs;
    private final long executionTimeMs;
    private final String backend;
    private final String scriptName;
    private final String summary;

    public LinaValidationResult(boolean valid, String outputMediaType, List<String> declaredInputs,
            long executionTimeMs, String backend, String scriptName, String summary) {
        this.valid = valid;
        this.outputMediaType = outputMediaType;
        this.declaredInputs = declaredInputs == null
                ? Collections.emptyList()
                : Collections.unmodifiableList(new ArrayList<>(declaredInputs));
        this.executionTimeMs = executionTimeMs;
        this.backend = backend;
        this.scriptName = scriptName;
        this.summary = summary;
    }

    public boolean isValid() {
        return valid;
    }

    public String getOutputMediaType() {
        return outputMediaType;
    }

    public List<String> getDeclaredInputs() {
        return declaredInputs;
    }

    public long getExecutionTimeMs() {
        return executionTimeMs;
    }

    public String getBackend() {
        return backend;
    }

    public String getScriptName() {
        return scriptName;
    }

    public String getSummary() {
        return summary;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof LinaValidationResult that)) {
            return false;
        }
        return valid == that.valid
                && executionTimeMs == that.executionTimeMs
                && Objects.equals(outputMediaType, that.outputMediaType)
                && Objects.equals(declaredInputs, that.declaredInputs)
                && Objects.equals(backend, that.backend)
                && Objects.equals(scriptName, that.scriptName)
                && Objects.equals(summary, that.summary);
    }

    @Override
    public int hashCode() {
        return Objects.hash(valid, outputMediaType, declaredInputs, executionTimeMs, backend, scriptName, summary);
    }

    @Override
    public String toString() {
        return "LinaValidationResult[valid=" + valid + ", script=" + scriptName
                + ", mediaType=" + outputMediaType + ", executionTimeMs=" + executionTimeMs + "]";
    }
}
