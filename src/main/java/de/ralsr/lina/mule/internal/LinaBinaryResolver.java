package de.ralsr.lina.mule.internal;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Locale;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** One private executable per configuration, shared by that configuration's workers. */
final class LinaBinaryResolver implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(LinaBinaryResolver.class);
    private final Path binary;
    private final boolean extracted;

    private LinaBinaryResolver(Path binary, boolean extracted) {
        this.binary = binary;
        this.extracted = extracted;
    }

    static LinaBinaryResolver resolve(String configured) throws IOException {
        if (configured != null && !configured.isBlank()) {
            Path path = Path.of(configured.trim());
            if (!path.isAbsolute() || !Files.isRegularFile(path) || !Files.isExecutable(path)) {
                throw new IOException("serveBinary must be an absolute path to an executable file: " + path);
            }
            return new LinaBinaryResolver(path, false);
        }
        String platform = platform(System.getProperty("os.name"), System.getProperty("os.arch"));
        boolean windows = platform.startsWith("windows-");
        String name = windows ? "lina.exe" : "lina";
        String resource = "/META-INF/lina-native/" + platform + "/" + name;
        try (InputStream input = LinaBinaryResolver.class.getResourceAsStream(resource)) {
            if (input == null) {
                throw new IOException("No bundled Lina worker for " + platform + ". Set serveBinary explicitly.");
            }
            Path directory = Files.createTempDirectory("mule-lina-").toAbsolutePath();
            LinaBinaryResolver worker = new LinaBinaryResolver(directory.resolve(name), true);
            try {
                Files.copy(input, worker.binary);
                if (!windows) {
                    Files.setPosixFilePermissions(worker.binary, PosixFilePermissions.fromString("r-x------"));
                }
                if (!Files.isExecutable(worker.binary)) {
                    throw new IOException("Cannot execute the bundled worker in " + directory
                            + ". Set serveBinary to an executable on a permitted filesystem.");
                }
                return worker;
            } catch (IOException | RuntimeException e) {
                worker.close();
                throw e;
            }
        }
    }

    static String platform(String osName, String osArch) throws IOException {
        String name = osName.toLowerCase(Locale.ROOT);
        String os;
        if (name.startsWith("mac") || name.equals("darwin")) {
            os = "macos";
        } else if (name.startsWith("linux")) {
            os = "linux";
        } else if (name.startsWith("windows")) {
            os = "windows";
        } else {
            throw new IOException("Unsupported OS " + osName + ". Set serveBinary explicitly.");
        }
        String arch = switch (osArch.toLowerCase(Locale.ROOT)) {
            case "aarch64", "arm64" -> "aarch64";
            case "x86_64", "amd64", "x64" -> "x86_64";
            default -> throw new IOException("Unsupported architecture " + osArch + ". Set serveBinary explicitly.");
        };
        return os + "-" + arch;
    }

    Path path() {
        return binary;
    }

    @Override
    public void close() {
        if (extracted) {
            try {
                Files.deleteIfExists(binary);
                Files.deleteIfExists(binary.getParent());
            } catch (IOException e) {
                LOG.warn("Cannot remove the extracted Lina worker {}", binary, e);
            }
        }
    }
}
