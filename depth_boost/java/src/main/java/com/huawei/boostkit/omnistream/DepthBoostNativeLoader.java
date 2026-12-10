package com.huawei.boostkit.omnistream;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;

/**
 * Thread-safe single loader for the unified depth_boost native library.
 */
public final class DepthBoostNativeLoader {
    public static final String LIBRARY_NAME = "boostkit-omnistream-depth-boost";
    public static final String LIBRARY_FILE = "lib" + LIBRARY_NAME + ".so";
    public static final String NATIVE_RESOURCE = "/META-INF/depth-boost/linux-aarch64/" + LIBRARY_FILE;

    private static final Object LOAD_LOCK = new Object();
    private static volatile boolean loaded;
    private static volatile String loadedLocation;

    private DepthBoostNativeLoader() {}

    public static String ensureLoaded(boolean allowLibraryPathFallback) throws IOException {
        if (loaded) {
            return loadedLocation;
        }
        synchronized (LOAD_LOCK) {
            if (loaded) {
                return loadedLocation;
            }
            try (InputStream resource = DepthBoostNativeLoader.class.getResourceAsStream(NATIVE_RESOURCE)) {
                if (resource == null) {
                    if (allowLibraryPathFallback) {
                        System.loadLibrary(LIBRARY_NAME);
                        loadedLocation = "java.library.path (" + LIBRARY_NAME + ")";
                        loaded = true;
                        return loadedLocation;
                    }
                    throw new FileNotFoundException("bundled native library is missing: " + NATIVE_RESOURCE);
                }

                String tmpDir = System.getProperty("agent.native.tmpdir");
                Path directory;
                if (tmpDir == null || tmpDir.trim().isEmpty()) {
                    directory = Files.createTempDirectory("depth-boost-");
                } else {
                    final Path baseDir;
                    try {
                        baseDir = Paths.get(tmpDir.trim());
                    } catch (InvalidPathException e) {
                        throw new IOException("Invalid agent.native.tmpdir: " + tmpDir, e);
                    }
                    directory = Files.createTempDirectory(baseDir, "depth-boost-");
                }
                Path library = directory.resolve(LIBRARY_FILE).toAbsolutePath();
                try {
                    Files.copy(resource, library, StandardCopyOption.REPLACE_EXISTING);
                    directory.toFile().deleteOnExit();
                    library.toFile().deleteOnExit();
                    System.load(library.toString());
                } catch (IOException | RuntimeException | UnsatisfiedLinkError failure) {
                    try {
                        Files.deleteIfExists(library);
                        Files.deleteIfExists(directory);
                    } catch (IOException cleanupFailure) {
                        failure.addSuppressed(cleanupFailure);
                    }
                    throw failure;
                }
                loadedLocation = library.toString();
                loaded = true;
                return loadedLocation;
            }
        }
    }
}
