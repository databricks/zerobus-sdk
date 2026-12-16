package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.InputStream;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import javax.tools.ToolProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class NativeLogLevelFailureTest {
  @Test
  void nonfatalLevelProbeFailureDoesNotBreakLoadOrCreation() throws Exception {
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    runChild(NativeLogLevelFailureRunner.class);
  }

  @Test
  void forwarderStartsOnlyWhenLevelIsEnabled() throws Exception {
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    runChild(NativeLogOffLevelRunner.class);
  }

  @Test
  void bridgeInitializationFailureDoesNotBreakLoadOrCreation(@TempDir Path temp) throws Exception {
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    Path source = temp.resolve("com/databricks/zerobus/NativeLogBridge.java");
    Files.createDirectories(source.getParent());
    String brokenBridge =
        "package com.databricks.zerobus; final class NativeLogBridge {"
            + "static { if (true) throw new RuntimeException(\"bridge initialization failed\"); }"
            + "static void refreshLevel() {}"
            + "private static native void nativeSetLogLevel(int level); }";
    Files.write(source, brokenBridge.getBytes(StandardCharsets.UTF_8));
    assertEquals(
        0,
        ToolProvider.getSystemJavaCompiler()
            .run(null, null, null, "-d", temp.toString(), source.toString()));
    runChild(LegacyAbiProbeRunner.class, temp.toString(), "--broken-bridge");
  }

  @Test
  void legacyAbiCheckDoesNotInitializeLogBridge(@TempDir Path temp) throws Exception {
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    URL library =
        NativeLoader.class.getResource(
            "/native/"
                + NativeLoader.getPlatformIdentifier()
                + "/"
                + System.mapLibraryName("zerobus_jni"));
    assumeTrue(
        library != null && library.getProtocol().equals("file"), "native test library not staged");
    Path source = temp.resolve("com/databricks/zerobus/NativeLoader.java");
    Files.createDirectories(source.getParent());
    String legacy =
        "package com.databricks.zerobus; public final class NativeLoader {"
            + "private static native int nativeAbiVersion();"
            + "public static void load(String path) { System.load(path); int actual = nativeAbiVersion();"
            + "if (actual != 6) throw new UnsatisfiedLinkError(\"ABI \" + actual + \", expected 6\"); }}";
    Files.write(source, legacy.getBytes(StandardCharsets.UTF_8));
    Path bridge = source.resolveSibling("NativeLogBridge.java");
    String uninitializedBridge =
        "package com.databricks.zerobus; final class NativeLogBridge {"
            + "static { if (true) throw new AssertionError(\"bridge initialized during load\"); }"
            + "private static native void nativeSetLogLevel(int level); }";
    Files.write(bridge, uninitializedBridge.getBytes(StandardCharsets.UTF_8));
    assertEquals(
        0,
        ToolProvider.getSystemJavaCompiler()
            .run(null, null, null, "-d", temp.toString(), source.toString(), bridge.toString()));
    runChild(LegacyAbiProbeRunner.class, temp.toString(), Paths.get(library.toURI()).toString());
  }

  private static void runChild(Class<?> main, String... args) throws Exception {
    String javaExecutable =
        System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
    List<String> command = new ArrayList<>();
    command.add(javaExecutable);
    command.add("-Xcheck:jni");
    command.add("-cp");
    command.add(System.getProperty("java.class.path"));
    command.add(main.getName());
    java.util.Collections.addAll(command, args);
    Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
    boolean finished = process.waitFor(20, TimeUnit.SECONDS);
    if (!finished) {
      process.destroyForcibly();
    }
    assertTrue(finished, "level probe runner timed out");
    ByteArrayOutputStream output = new ByteArrayOutputStream();
    try (InputStream input = process.getInputStream()) {
      byte[] buffer = new byte[4096];
      int count;
      while ((count = input.read(buffer)) != -1) {
        output.write(buffer, 0, count);
      }
    }
    assertEquals(0, process.exitValue(), new String(output.toByteArray(), StandardCharsets.UTF_8));
  }
}
