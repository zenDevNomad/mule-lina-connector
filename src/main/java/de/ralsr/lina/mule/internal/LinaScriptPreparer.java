package de.ralsr.lina.mule.internal;

import de.ralsr.lina.mule.api.LinaErrorType;
import de.ralsr.lina.mule.api.LinaLanguageOptions;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.mule.runtime.extension.api.exception.ModuleException;

/**
 * Resolves inline scripts or classpath {@code .lina} resources, applies
 * optional auto-header prepending and per-call output media-type overrides,
 * and derives stable script names and cache keys.
 */
final class LinaScriptPreparer {

    private static final Pattern SEPARATOR_LINE = Pattern.compile("(?m)^[ \\t]*---[ \\t]*$");
    private static final Pattern OUTPUT_DIRECTIVE = Pattern.compile("(?m)^([ \\t]*output[ \\t]+)([^\\r\\n]+)$");

    private LinaScriptPreparer() {}

    record PreparedScript(String source, String scriptName, String cacheKey) {}

    /**
     * Resolves either an inline script or a classpath resource, then applies
     * language options (auto-header, version, default/override output media type).
     */
    static PreparedScript prepare(
            String inlineScript,
            String scriptResource,
            String outputMediaTypeOverride,
            LinaLanguageOptions languageOptions) {
        boolean hasInline = inlineScript != null && !inlineScript.isBlank();
        boolean hasResource = scriptResource != null && !scriptResource.isBlank();

        if (!hasInline && !hasResource) {
            throw new ModuleException(
                    "Specify either an inline 'script' or a classpath 'scriptResource' (.lina file).",
                    LinaErrorType.BACKEND);
        }
        if (hasInline && hasResource) {
            throw new ModuleException(
                    "Specify only one of 'script' or 'scriptResource', not both.",
                    LinaErrorType.BACKEND);
        }

        String rawSource;
        String scriptName;
        if (hasResource) {
            String normalizedPath = normalizeResourcePath(scriptResource);
            rawSource = loadClasspathResource(normalizedPath);
            scriptName = normalizedPath;
        } else {
            rawSource = inlineScript;
            scriptName = "inline.lina";
        }

        String prepared = applyDirectives(rawSource, outputMediaTypeOverride, languageOptions);
        String cacheKey = scriptName + "\u0000" + prepared;
        return new PreparedScript(prepared, scriptName, cacheKey);
    }

    /**
     * Resolves a target script value from {@code transform-variables}: values
     * starting with {@code classpath:} load a {@code .lina} resource; all other
     * values are treated as inline Lina scripts.
     */
    static PreparedScript prepareTarget(
            String targetName,
            String scriptOrClasspath,
            String outputMediaTypeOverride,
            LinaLanguageOptions languageOptions) {
        if (scriptOrClasspath == null || scriptOrClasspath.isBlank()) {
            throw new ModuleException(
                    "Target '" + targetName + "' has an empty Lina script.",
                    LinaErrorType.BACKEND);
        }
        String trimmed = scriptOrClasspath.trim();
        if (trimmed.startsWith("classpath:")) {
            String resource = normalizeResourcePath(trimmed.substring("classpath:".length()));
            String rawSource = loadClasspathResource(resource);
            String prepared = applyDirectives(rawSource, outputMediaTypeOverride, languageOptions);
            return new PreparedScript(prepared, resource, resource + "\u0000" + prepared);
        }
        String name = targetName + ".lina";
        String prepared = applyDirectives(scriptOrClasspath, outputMediaTypeOverride, languageOptions);
        return new PreparedScript(prepared, name, name + "\u0000" + prepared);
    }

    static String applyDirectives(
            String rawSource,
            String outputMediaTypeOverride,
            LinaLanguageOptions languageOptions) {
        String normalized = rawSource.replace("\r\n", "\n");
        String version = nonBlank(languageOptions != null ? languageOptions.getLanguageVersion() : null, "0.1");
        String defaultMime = nonBlank(
                languageOptions != null ? languageOptions.getDefaultOutputMediaType() : null,
                "application/json");
        boolean autoHeader = languageOptions == null || languageOptions.isAutoHeader();
        String overrideMime = outputMediaTypeOverride != null && !outputMediaTypeOverride.isBlank()
                ? outputMediaTypeOverride.trim()
                : null;

        Matcher sep = SEPARATOR_LINE.matcher(normalized);
        if (!sep.find()) {
            if (!autoHeader && overrideMime == null) {
                return normalized;
            }
            String effectiveMime = overrideMime != null ? overrideMime : defaultMime;
            return "%lina " + version + "\noutput " + effectiveMime + "\n---\n" + normalized;
        }

        if (overrideMime == null) {
            return normalized;
        }

        // Replace or insert `output <overrideMime>` inside the header section before `---`.
        String header = normalized.substring(0, sep.start());
        String rest = normalized.substring(sep.start());
        Matcher outMatcher = OUTPUT_DIRECTIVE.matcher(header);
        if (outMatcher.find()) {
            String updatedHeader = outMatcher.replaceFirst(
                    Matcher.quoteReplacement(outMatcher.group(1) + overrideMime));
            return updatedHeader + rest;
        }
        if (!header.isEmpty() && !header.endsWith("\n")) {
            header = header + "\n";
        }
        return header + "output " + overrideMime + "\n" + rest;
    }

    static String loadClasspathResource(String normalizedPath) {
        ClassLoader tccl = Thread.currentThread().getContextClassLoader();
        InputStream stream = tccl != null ? tccl.getResourceAsStream(normalizedPath) : null;
        if (stream == null) {
            stream = LinaScriptPreparer.class.getClassLoader().getResourceAsStream(normalizedPath);
        }
        if (stream == null) {
            throw new ModuleException(
                    "Lina script resource not found on classpath: '" + normalizedPath + "'",
                    LinaErrorType.BACKEND);
        }
        try (InputStream in = stream) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new ModuleException(
                    "Failed to read Lina script resource '" + normalizedPath + "': " + e.getMessage(),
                    LinaErrorType.BACKEND,
                    e);
        }
    }

    static String normalizeResourcePath(String rawPath) {
        String path = rawPath.trim();
        if (path.startsWith("classpath:")) {
            path = path.substring("classpath:".length());
        }
        while (path.startsWith("/")) {
            path = path.substring(1);
        }
        return path;
    }

    private static String nonBlank(String value, String fallback) {
        return value == null || value.isBlank() ? fallback : value.trim();
    }
}
