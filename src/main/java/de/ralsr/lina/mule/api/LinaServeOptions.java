package de.ralsr.lina.mule.api;

import java.util.List;
import org.mule.runtime.extension.api.annotation.param.Optional;
import org.mule.runtime.extension.api.annotation.param.Parameter;
import org.mule.runtime.extension.api.annotation.param.display.DisplayName;
import org.mule.runtime.extension.api.annotation.param.display.Example;
import org.mule.runtime.extension.api.annotation.param.display.Placement;
import org.mule.runtime.extension.api.annotation.param.display.Summary;

/**
 * Settings for the process-isolated native {@code lina serve} worker pool.
 */
public class LinaServeOptions {

    public static final String TAB = "Worker Pool";

    @Parameter
    @Optional
    @DisplayName("Lina Binary Path Override")
    @Summary("Optional absolute path to a native 'lina' binary. Leave empty to automatically use the bundled native runtime packaged inside the connector.")
    @Example("/opt/lina/bin/lina")
    @Placement(tab = TAB, order = 1)
    private String serveBinary;

    @Parameter
    @Optional
    @DisplayName("Worker Pool Size")
    @Summary("Number of isolated 'lina serve' processes. By default, one per two available processors, rounded up and bounded between four and six.")
    @Example("4")
    @Placement(tab = TAB, order = 2)
    private Integer servePoolSize;

    @Parameter
    @Optional(defaultValue = "30000")
    @DisplayName("Worker Request Timeout (ms)")
    @Summary("Hard timeout before an unresponsive worker is killed and replaced automatically.")
    @Example("30000")
    @Placement(tab = TAB, order = 3)
    private long serveRequestTimeoutMs = 30000L;

    @Parameter
    @Optional(defaultValue = "30000")
    @DisplayName("Worker Borrow Timeout (ms)")
    @Summary("Maximum time a flow thread waits for an idle worker process (0 = wait indefinitely).")
    @Example("30000")
    @Placement(tab = TAB, order = 4)
    private long serveBorrowTimeoutMs = 30000L;

    @Parameter
    @Optional(defaultValue = "1")
    @DisplayName("Worker Crash Retries")
    @Summary("Crash retries for replayable requests. Streamed requests are never replayed.")
    @Example("1")
    @Placement(tab = TAB, order = 5)
    private int serveRetries = 1;

    @Parameter
    @Optional
    @DisplayName("Additional Module Directories")
    @Summary("Optional filesystem directories passed via --path to workers for module imports (in addition to application resources).")
    @Placement(tab = TAB, order = 6)
    private List<String> serveModuleDirectories;

    public String getServeBinary() {
        return serveBinary;
    }

    public void setServeBinary(String serveBinary) {
        this.serveBinary = serveBinary;
    }

    public int getServePoolSize() {
        return servePoolSize != null ? servePoolSize : defaultPoolSize(Runtime.getRuntime().availableProcessors());
    }

    static int defaultPoolSize(int processors) {
        // Keep capacity for mixed requests on small hosts. On larger hosts
        // leave CPU for Mule and cap the memory cost per configuration.
        return Math.max(4, Math.min(6, (processors + 1) / 2));
    }

    public void setServePoolSize(int servePoolSize) {
        this.servePoolSize = servePoolSize;
    }

    public long getServeRequestTimeoutMs() {
        return serveRequestTimeoutMs;
    }

    public void setServeRequestTimeoutMs(long serveRequestTimeoutMs) {
        this.serveRequestTimeoutMs = serveRequestTimeoutMs;
    }

    public long getServeBorrowTimeoutMs() {
        return serveBorrowTimeoutMs;
    }

    public void setServeBorrowTimeoutMs(long serveBorrowTimeoutMs) {
        this.serveBorrowTimeoutMs = serveBorrowTimeoutMs;
    }

    public int getServeRetries() {
        return serveRetries;
    }

    public void setServeRetries(int serveRetries) {
        this.serveRetries = serveRetries;
    }

    public List<String> getServeModuleDirectories() {
        return serveModuleDirectories;
    }

    public void setServeModuleDirectories(List<String> serveModuleDirectories) {
        this.serveModuleDirectories = serveModuleDirectories;
    }
}
