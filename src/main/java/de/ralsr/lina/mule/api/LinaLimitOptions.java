package de.ralsr.lina.mule.api;

import org.mule.runtime.extension.api.annotation.param.Optional;
import org.mule.runtime.extension.api.annotation.param.Parameter;
import org.mule.runtime.extension.api.annotation.param.display.DisplayName;
import org.mule.runtime.extension.api.annotation.param.display.Example;
import org.mule.runtime.extension.api.annotation.param.display.Placement;
import org.mule.runtime.extension.api.annotation.param.display.Summary;

/**
 * Safety limits and script cache settings on {@code <lina:config>}.
 * Zero means use Lina's built-in default for that limit.
 */
public class LinaLimitOptions {

    public static final String TAB = "Limits";

    @Parameter
    @Optional(defaultValue = "30000")
    @DisplayName("Execution Timeout (ms)")
    @Summary("Execution time limit in milliseconds. The worker request timeout applies independently.")
    @Example("30000")
    @Placement(tab = TAB, order = 1)
    private long timeoutMs = 30000L;

    @Parameter
    @Optional(defaultValue = "67108864")
    @DisplayName("Max Memory (bytes)")
    @Summary("Heap budget for a single evaluation in bytes. Defaults to 64 MiB. Zero disables this limit.")
    @Example("67108864")
    @Placement(tab = TAB, order = 2)
    private long maxMemoryBytes = 67108864L;

    @Parameter
    @Optional(defaultValue = "0")
    @DisplayName("Max Evaluation Steps")
    @Summary("Maximum evaluation steps per run (0 = unlimited).")
    @Example("1000000")
    @Placement(tab = TAB, order = 3)
    private long maxSteps = 0L;

    @Parameter
    @Optional(defaultValue = "500")
    @DisplayName("Max Call Depth")
    @Summary("Maximum nested function call / recursion depth.")
    @Example("500")
    @Placement(tab = TAB, order = 4)
    private long maxCallDepth = 500L;

    @Parameter
    @Optional(defaultValue = "0")
    @DisplayName("Max String Bytes")
    @Summary("Maximum string length in bytes that a builtin may allocate (0 = Lina default 256 MiB).")
    @Placement(tab = TAB, order = 5)
    private long maxStringBytes = 0L;

    @Parameter
    @Optional(defaultValue = "0")
    @DisplayName("Max Collection Length")
    @Summary("Maximum items in a single array or object (0 = Lina default).")
    @Placement(tab = TAB, order = 6)
    private long maxCollectionLen = 0L;

    @Parameter
    @Optional(defaultValue = "0")
    @DisplayName("Max Output Bytes")
    @Summary("Maximum serialized output size in bytes (0 = unlimited).")
    @Placement(tab = TAB, order = 7)
    private long maxOutputBytes = 0L;

    @Parameter
    @Optional(defaultValue = "1000")
    @DisplayName("Max JSON Nesting Depth")
    @Summary("Maximum nesting depth accepted by the JSON reader.")
    @Example("1000")
    @Placement(tab = TAB, order = 8)
    private long maxJsonDepth = 1000L;

    @Parameter
    @Optional(defaultValue = "256")
    @DisplayName("Compiled Script Cache Size")
    @Summary("LRU cache capacity for compiled Lina scripts (minimum 1).")
    @Example("256")
    @Placement(tab = TAB, order = 9)
    private int scriptCacheSize = 256;

    public long getTimeoutMs() {
        return timeoutMs;
    }

    public void setTimeoutMs(long timeoutMs) {
        this.timeoutMs = timeoutMs;
    }

    public long getMaxMemoryBytes() {
        return maxMemoryBytes;
    }

    public void setMaxMemoryBytes(long maxMemoryBytes) {
        this.maxMemoryBytes = maxMemoryBytes;
    }

    public long getMaxSteps() {
        return maxSteps;
    }

    public void setMaxSteps(long maxSteps) {
        this.maxSteps = maxSteps;
    }

    public long getMaxCallDepth() {
        return maxCallDepth;
    }

    public void setMaxCallDepth(long maxCallDepth) {
        this.maxCallDepth = maxCallDepth;
    }

    public long getMaxStringBytes() {
        return maxStringBytes;
    }

    public void setMaxStringBytes(long maxStringBytes) {
        this.maxStringBytes = maxStringBytes;
    }

    public long getMaxCollectionLen() {
        return maxCollectionLen;
    }

    public void setMaxCollectionLen(long maxCollectionLen) {
        this.maxCollectionLen = maxCollectionLen;
    }

    public long getMaxOutputBytes() {
        return maxOutputBytes;
    }

    public void setMaxOutputBytes(long maxOutputBytes) {
        this.maxOutputBytes = maxOutputBytes;
    }

    public long getMaxJsonDepth() {
        return maxJsonDepth;
    }

    public void setMaxJsonDepth(long maxJsonDepth) {
        this.maxJsonDepth = maxJsonDepth;
    }

    public int getScriptCacheSize() {
        return scriptCacheSize;
    }

    public void setScriptCacheSize(int scriptCacheSize) {
        this.scriptCacheSize = scriptCacheSize;
    }
}
