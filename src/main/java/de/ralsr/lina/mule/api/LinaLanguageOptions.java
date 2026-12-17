package de.ralsr.lina.mule.api;

import org.mule.runtime.extension.api.annotation.param.Optional;
import org.mule.runtime.extension.api.annotation.param.Parameter;
import org.mule.runtime.extension.api.annotation.param.display.DisplayName;
import org.mule.runtime.extension.api.annotation.param.display.Example;
import org.mule.runtime.extension.api.annotation.param.display.Placement;
import org.mule.runtime.extension.api.annotation.param.display.Summary;

/**
 * Language, header, clock, determinism, and sandboxing settings on {@code <lina:config>}.
 */
public class LinaLanguageOptions {

    public static final String TAB = "Language & Security";

    @Parameter
    @Optional(defaultValue = "0.1")
    @DisplayName("Language Version")
    @Summary("Default %lina header version prepended when auto-header is enabled.")
    @Example("0.1")
    @Placement(tab = TAB, order = 1)
    private String languageVersion = "0.1";

    @Parameter
    @Optional(defaultValue = "application/json")
    @DisplayName("Default Output Media Type")
    @Summary("Default output media type used when auto-header prepends a header or when an operation overrides the output format.")
    @Example("application/json")
    @Placement(tab = TAB, order = 2)
    private String defaultOutputMediaType = "application/json";

    @Parameter
    @Optional(defaultValue = "true")
    @DisplayName("Auto-Prepend Header")
    @Summary("When true, scripts without a '---' separator automatically receive '%lina <version>' and 'output <defaultOutputMediaType>', enabling concise inline expressions.")
    @Placement(tab = TAB, order = 3)
    private boolean autoHeader = true;

    @Parameter
    @Optional(defaultValue = "UTC")
    @DisplayName("Default Time Zone")
    @Summary("Time zone for now() (IANA name such as Europe/Vienna, UTC offset such as +02:00, UTC, or system).")
    @Example("UTC")
    @Placement(tab = TAB, order = 4)
    private String defaultTimeZone = "UTC";

    @Parameter
    @Optional(defaultValue = "false")
    @DisplayName("Untrusted Sandbox Mode")
    @Summary("When true, denies scripts access to lina::Runtime::prop() and resource loading (useful for user-supplied scripts). Default false so Mule properties and classpath modules work out of the box.")
    @Placement(tab = TAB, order = 5)
    private boolean untrusted = false;

    @Parameter
    @Optional
    @DisplayName("Fixed Clock (ISO-8601)")
    @Summary("Optional ISO-8601 instant (e.g. 2026-01-01T00:00:00Z) that freezes now() for deterministic testing.")
    @Example("2026-01-01T00:00:00Z")
    @Placement(tab = TAB, order = 6)
    private String fixedClockIso;

    @Parameter
    @Optional
    @DisplayName("Deterministic Random Seed")
    @Summary("Optional 64-bit seed fixing random(), randomInt(), and uuid() for reproducible runs.")
    @Example("42")
    @Placement(tab = TAB, order = 7)
    private Long randomSeed;

    @Parameter
    @Optional(defaultValue = "false")
    @DisplayName("Capture Script Logs in Attributes")
    @Summary("When true, Lina log(...) calls are also returned in attributes.logMessages in addition to Mule's SLF4J logger.")
    @Placement(tab = TAB, order = 8)
    private boolean captureLogsInAttributes = false;

    public String getLanguageVersion() {
        return languageVersion;
    }

    public void setLanguageVersion(String languageVersion) {
        this.languageVersion = languageVersion;
    }

    public String getDefaultOutputMediaType() {
        return defaultOutputMediaType;
    }

    public void setDefaultOutputMediaType(String defaultOutputMediaType) {
        this.defaultOutputMediaType = defaultOutputMediaType;
    }

    public boolean isAutoHeader() {
        return autoHeader;
    }

    public void setAutoHeader(boolean autoHeader) {
        this.autoHeader = autoHeader;
    }

    public String getDefaultTimeZone() {
        return defaultTimeZone;
    }

    public void setDefaultTimeZone(String defaultTimeZone) {
        this.defaultTimeZone = defaultTimeZone;
    }

    public boolean isUntrusted() {
        return untrusted;
    }

    public void setUntrusted(boolean untrusted) {
        this.untrusted = untrusted;
    }

    public String getFixedClockIso() {
        return fixedClockIso;
    }

    public void setFixedClockIso(String fixedClockIso) {
        this.fixedClockIso = fixedClockIso;
    }

    public Long getRandomSeed() {
        return randomSeed;
    }

    public void setRandomSeed(Long randomSeed) {
        this.randomSeed = randomSeed;
    }

    public boolean isCaptureLogsInAttributes() {
        return captureLogsInAttributes;
    }

    public void setCaptureLogsInAttributes(boolean captureLogsInAttributes) {
        this.captureLogsInAttributes = captureLogsInAttributes;
    }
}
