package com.databricks.zerobus;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.FileOutputStream;
import java.io.FileReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.util.Locale;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Utility class for loading the native Zerobus JNI library.
 *
 * <p>This class handles the extraction and loading of platform-specific native libraries. It
 * supports loading from the classpath (for packaged applications) or from a system path (for
 * development or custom deployments).
 *
 * <p>The native library is loaded automatically when this class is first accessed.
 *
 * <p>Supported platforms:
 *
 * <ul>
 *   <li>Linux glibc x86_64 (linux-x86_64)
 *   <li>Linux glibc aarch64 (linux-aarch64)
 *   <li>Linux musl x86_64 / Alpine (linux-musl-x86_64)
 *   <li>Linux musl aarch64 / Alpine (linux-musl-aarch64)
 *   <li>macOS x86_64 (osx-x86_64)
 *   <li>macOS aarch64 / Apple Silicon (osx-aarch64)
 *   <li>Windows x86_64 (windows-x86_64)
 * </ul>
 *
 * <p>On Linux, the libc flavor (glibc vs musl) is detected automatically. To override detection,
 * set the system property {@code -Dzerobus.libc=musl} or {@code -Dzerobus.libc=glibc}.
 */
public final class NativeLoader {
  private static final Logger logger = LoggerFactory.getLogger(NativeLoader.class);

  private static final String LIBRARY_NAME = "zerobus_jni";
  private static final String NATIVE_RESOURCE_PATH = "/native";

  // Bumped with the Rust NATIVE_ABI_VERSION whenever the JNI registration contract changes.
  static final int EXPECTED_NATIVE_ABI = 7;

  private static volatile boolean loaded = false;
  private static volatile Throwable loadError = null;

  // Only native code uses this class, but the library fails to load without it, so reference it
  // from Java to keep minimizeJar-style class removal from stripping it. ProGuard/R8 also rename
  // and remove members, so they need keep rules instead (see the README).
  private static final Class<?> NATIVE_CALLBACK_LOGGER = CallbackExceptionLogger.class;

  static {
    try {
      loadNativeLibrary();
      verifyAbiVersion();
      loaded = true;
    } catch (Throwable t) {
      loadError = t;
      logger.error("Failed to load native library", t);
    }
    if (loaded) {
      refreshNativeLogLevel();
    }
  }

  static void refreshNativeLogLevel() {
    try {
      NativeLogBridge.refreshLevel();
    } catch (VirtualMachineError | ThreadDeath fatal) {
      throw fatal;
    } catch (Throwable failure) {
      // Logging is best effort, including bridge class initialization.
    }
  }

  private static void verifyAbiVersion() {
    int actual = nativeAbiVersion();
    if (actual != EXPECTED_NATIVE_ABI) {
      throw new UnsatisfiedLinkError(
          "zerobus native library ABI "
              + actual
              + " does not match this SDK (expected "
              + EXPECTED_NATIVE_ABI
              + "); use the JNI library built for this Java SDK release");
    }
  }

  private static native int nativeAbiVersion();

  private NativeLoader() {
    // Utility class.
  }

  /**
   * Ensures the native library is loaded.
   *
   * @throws UnsatisfiedLinkError if the native library could not be loaded
   */
  public static void ensureLoaded() {
    if (loaded) {
      return;
    }
    if (loadError != null) {
      UnsatisfiedLinkError failure =
          new UnsatisfiedLinkError("Native library failed to load: " + loadError.getMessage());
      failure.initCause(loadError);
      throw failure;
    }
    throw new UnsatisfiedLinkError("Native library not loaded");
  }

  /**
   * Returns whether the native library has been successfully loaded.
   *
   * @return true if loaded, false otherwise
   */
  public static boolean isLoaded() {
    return loaded;
  }

  /**
   * Returns the error that occurred during loading, if any.
   *
   * @return the error, or null if no error occurred
   */
  public static Throwable getLoadError() {
    return loadError;
  }

  private static void loadNativeLibrary() {
    String packageName = getPackageName(NativeLoader.class);
    Throwable systemPathError = null;
    if (defaultPackageName().equals(packageName)) {
      try {
        loadWithPackage(packageName, () -> System.loadLibrary(LIBRARY_NAME));
        logger.info("Loaded native library from system path");
        return;
      } catch (Throwable error) {
        systemPathError = error;
        logger.debug(
            "Could not load native library from system path, trying bundled resource", error);
      }
    }

    try {
      loadBundledLibrary(packageName);
    } catch (Throwable bundledError) {
      if (systemPathError != null) {
        UnsatisfiedLinkError combined =
            new UnsatisfiedLinkError(
                "Failed to load native library from system path ("
                    + describe(systemPathError)
                    + ") and bundled resource ("
                    + describe(bundledError)
                    + ")");
        combined.initCause(bundledError);
        combined.addSuppressed(systemPathError);
        throw combined;
      }
      rethrow(bundledError);
    }
  }

  private static void loadBundledLibrary(String packageName) {
    String platform = getPlatformIdentifier();
    String libraryFileName = getLibraryFileName();
    String resourcePath = NATIVE_RESOURCE_PATH + "/" + platform + "/" + libraryFileName;

    try (InputStream in = openNativeResource(resourcePath)) {
      if (in == null) {
        throw new UnsatisfiedLinkError(
            "Native library not found beside NativeLoader or in classloader resources: "
                + resourcePath
                + ". Platform: "
                + platform
                + ". Include the matching native resource beside NativeLoader or in a classpath JAR.");
      }

      File tempFile = extractToTempFile(in, libraryFileName);
      loadWithPackage(packageName, () -> System.load(tempFile.getAbsolutePath()));
      logger.info("Loaded native library from classpath: {}", resourcePath);
    } catch (IOException e) {
      UnsatisfiedLinkError failure =
          new UnsatisfiedLinkError("Failed to extract native library: " + e.getMessage());
      failure.initCause(e);
      throw failure;
    }
  }

  private static String describe(Throwable error) {
    String message = error.getMessage();
    return message == null ? error.getClass().getName() : message;
  }

  private static void rethrow(Throwable error) {
    if (error instanceof RuntimeException) {
      throw (RuntimeException) error;
    }
    if (error instanceof Error) {
      throw (Error) error;
    }
    UnsatisfiedLinkError failure =
        new UnsatisfiedLinkError("Failed to load bundled native library: " + describe(error));
    failure.initCause(error);
    throw failure;
  }

  private static String getPackageName(Class<?> type) {
    return PackageName.fromBinaryName(type.getName()).replace('.', '/');
  }

  static final class PackageName {
    private PackageName() {}

    static String fromBinaryName(String className) {
      int packageEnd = className.lastIndexOf('.');
      if (packageEnd < 0) {
        throw new UnsatisfiedLinkError("NativeLoader must be in a named package");
      }
      return className.substring(0, packageEnd);
    }
  }

  private static String defaultPackageName() {
    return String.join("/", "com", "databricks", "zerobus");
  }

  private static void loadWithPackage(String packageName, NativeLibraryLoad load) {
    String propertyName = "zerobus.jni.package." + Thread.currentThread().getId();
    System.setProperty(propertyName, packageName);
    try {
      load.load();
    } catch (UnsatisfiedLinkError error) {
      String message = error.getMessage();
      if (message != null && message.contains("unsupported JNI version")) {
        UnsatisfiedLinkError loadFailure =
            new UnsatisfiedLinkError(
                "JNI_OnLoad returned JNI_ERR for package "
                    + packageName
                    + "; check the Java/JNI versions and native registration error");
        loadFailure.initCause(error);
        throw loadFailure;
      }
      throw error;
    } finally {
      System.clearProperty(propertyName);
    }
  }

  private static InputStream openNativeResource(String resourcePath) throws IOException {
    InputStream resource = null;
    try {
      resource = openNativeResourceFromCodeSource(resourcePath);
    } catch (RuntimeException e) {
      logger.debug("Could not resolve native resource from the SDK code source", e);
    }
    if (resource != null) {
      return resource;
    }

    java.net.URL classpathResource = NativeLoader.class.getResource(resourcePath);
    if (classpathResource == null) {
      return null;
    }
    return openIfPresent(classpathResource);
  }

  private static InputStream openNativeResourceFromCodeSource(String resourcePath)
      throws IOException {
    java.net.URL location;
    String protocol;
    String externalForm;
    try {
      java.security.CodeSource codeSource =
          NativeLoader.class.getProtectionDomain().getCodeSource();
      if (codeSource == null || (location = codeSource.getLocation()) == null) {
        return null;
      }
      protocol = location.getProtocol();
      externalForm = location.toExternalForm();
    } catch (RuntimeException e) {
      logger.debug("Could not resolve the SDK code source", e);
      return null;
    }

    String resourceName = resourcePath.substring(1);
    if ("file".equals(protocol)) {
      File source;
      try {
        source = new File(location.toURI());
      } catch (java.net.URISyntaxException | IllegalArgumentException e) {
        logger.debug("Could not resolve the SDK code-source URL", e);
        return null;
      }

      boolean directory;
      boolean file;
      try {
        directory = source.isDirectory();
        file = source.isFile();
      } catch (SecurityException e) {
        logger.debug("Could not inspect the SDK code source", e);
        return null;
      }
      if (directory) {
        File resource = new File(source, resourceName);
        boolean exists;
        try {
          exists = resource.isFile();
        } catch (SecurityException e) {
          logger.debug("Could not inspect the SDK native resource", e);
          throw new IOException("Could not inspect the SDK native resource", e);
        }
        if (!exists) {
          return null;
        }
        try {
          return Files.newInputStream(resource.toPath());
        } catch (RuntimeException e) {
          throw new IOException("Could not read native resource from the SDK code source", e);
        }
      }
      if (file) {
        java.net.URL resource;
        try {
          resource = new java.net.URL("jar:" + externalForm + "!/" + resourceName);
        } catch (java.net.MalformedURLException | RuntimeException e) {
          logger.debug("Could not resolve native resource in the SDK archive", e);
          return null;
        }
        return openIfPresent(resource);
      }
    } else if ("jar".equals(protocol) && externalForm.endsWith("!/")) {
      java.net.URL resource;
      try {
        resource = new java.net.URL(location, resourceName);
      } catch (java.net.MalformedURLException | RuntimeException e) {
        logger.debug("Could not resolve native resource in the SDK archive", e);
        return null;
      }
      return openIfPresent(resource);
    }
    return null;
  }

  private static InputStream openIfPresent(java.net.URL resource) throws IOException {
    try {
      return openUncachedResource(resource);
    } catch (FileNotFoundException e) {
      logger.debug("Native resource is absent from {}", resource, e);
      return null;
    } catch (RuntimeException e) {
      throw new IOException("Could not read native resource from " + resource, e);
    }
  }

  private static InputStream openUncachedResource(java.net.URL resource) throws IOException {
    java.net.URLConnection connection = resource.openConnection();
    connection.setUseCaches(false);
    return connection.getInputStream();
  }

  private interface NativeLibraryLoad {
    void load();
  }

  private static File extractToTempFile(InputStream in, String fileName) throws IOException {
    // Create a unique temp directory for this process
    File tempDir = Files.createTempDirectory("zerobus-native-").toFile();
    tempDir.deleteOnExit();

    File tempFile = new File(tempDir, fileName);
    tempFile.deleteOnExit();

    try (OutputStream out = new FileOutputStream(tempFile)) {
      byte[] buffer = new byte[8192];
      int bytesRead;
      while ((bytesRead = in.read(buffer)) != -1) {
        out.write(buffer, 0, bytesRead);
      }
    }

    // Make the library executable on Unix systems
    if (!tempFile.setExecutable(true)) {
      logger.debug("Could not set executable permission on native library");
    }

    return tempFile;
  }

  // Package-private for unit testing.
  static String getPlatformIdentifier() {
    String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
    String arch = System.getProperty("os.arch", "").toLowerCase(Locale.ROOT);

    String osName;
    if (os.contains("linux")) {
      osName = isMuslLinux() ? "linux-musl" : "linux";
    } else if (os.contains("mac") || os.contains("darwin")) {
      osName = "osx";
    } else if (os.contains("windows")) {
      osName = "windows";
    } else {
      throw new UnsatisfiedLinkError("Unsupported operating system: " + os);
    }

    String archName;
    if (arch.equals("amd64") || arch.equals("x86_64")) {
      archName = "x86_64";
    } else if (arch.equals("aarch64") || arch.equals("arm64")) {
      archName = "aarch64";
    } else {
      throw new UnsatisfiedLinkError("Unsupported architecture: " + arch);
    }

    return osName + "-" + archName;
  }

  private static boolean isMuslLinux() {
    String override = System.getProperty("zerobus.libc");
    if (override != null && !override.isEmpty()) {
      if ("musl".equalsIgnoreCase(override)) {
        return true;
      }
      if ("glibc".equalsIgnoreCase(override)) {
        return false;
      }
      throw new UnsatisfiedLinkError(
          "Invalid value for system property zerobus.libc: '"
              + override
              + "'. Expected 'musl' or 'glibc'.");
    }
    // Prefer /proc/self/maps — it reflects the libc actually loaded into THIS process,
    // which is authoritative on hosts that have both glibc and musl tooling installed.
    try (BufferedReader reader = new BufferedReader(new FileReader("/proc/self/maps"))) {
      String line;
      while ((line = reader.readLine()) != null) {
        if (line.contains("ld-musl-") || line.contains("libc.musl-")) {
          return true;
        }
        if (line.contains("ld-linux-") || line.contains("/libc.so.6")) {
          return false;
        }
      }
    } catch (IOException | SecurityException ignored) {
      // /proc/self/maps unavailable (sandboxed JVM / restrictive SecurityManager);
      // fall through to loader-file existence check below.
    }
    try {
      if (new File("/lib/ld-musl-x86_64.so.1").exists()
          || new File("/lib/ld-musl-aarch64.so.1").exists()) {
        return true;
      }
    } catch (SecurityException ignored) {
      // File.exists() blocked by SecurityManager; assume glibc.
    }
    return false;
  }

  private static String getLibraryFileName() {
    String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);

    if (os.contains("windows")) {
      return LIBRARY_NAME + ".dll";
    } else if (os.contains("mac") || os.contains("darwin")) {
      return "lib" + LIBRARY_NAME + ".dylib";
    } else {
      return "lib" + LIBRARY_NAME + ".so";
    }
  }
}
