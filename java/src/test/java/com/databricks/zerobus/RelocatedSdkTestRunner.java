package com.databricks.zerobus;

import java.io.File;
import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.CodeSource;
import java.security.ProtectionDomain;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.jar.JarOutputStream;
import org.apache.maven.plugins.shade.DefaultShader;
import org.apache.maven.plugins.shade.ShadeRequest;
import org.apache.maven.plugins.shade.filter.Filter;
import org.apache.maven.plugins.shade.relocation.Relocator;
import org.apache.maven.plugins.shade.relocation.SimpleRelocator;
import org.apache.maven.plugins.shade.resource.ResourceTransformer;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;

/** Builds and exercises a Maven Shade relocation in isolated JVMs. */
public final class RelocatedSdkTestRunner {

  private static final String ORIGINAL_PACKAGE = "com.databricks.zerobus";
  private static final String RELOCATED_PACKAGE = "shaded.com.databricks.zerobus";
  private static final String SERVER_ENDPOINT = "https://endpoint.example.com";

  private RelocatedSdkTestRunner() {}

  public static void main(String[] args) throws Exception {
    if (args.length > 0 && "--child".equals(args[0])) {
      runChild(args);
      return;
    }
    if (args.length != 6 || !"--orchestrate".equals(args[0])) {
      throw new IllegalArgumentException(
          "Expected --orchestrate <classes> <test-classes> <output-dir> <deps-classpath> <native-root>");
    }

    Path classesDir = new File(args[1]).toPath();
    Path testClassesDir = new File(args[2]).toPath();
    Path outputDir = new File(args[3]).toPath();
    Path nativeDir = new File(args[5]).toPath().resolve(NativeLoader.getPlatformIdentifier());
    Files.createDirectories(outputDir);
    Path emptyNativeDir = outputDir.resolve("empty-native-path");
    Files.createDirectories(emptyNativeDir);

    Path unshadedJar = outputDir.resolve("zerobus-sdk-unshaded.jar");
    Path shadedJar = outputDir.resolve("zerobus-sdk-shaded.jar");
    Path systemPathOnlyJar = outputDir.resolve("zerobus-sdk-system-path-only.jar");
    Path shadedClassesOnlyJar = outputDir.resolve("zerobus-sdk-shaded-classes-only.jar");
    Path nativeOnlyJar = outputDir.resolve("zerobus-sdk-native-only.jar");
    Path missingNativeJar = outputDir.resolve("zerobus-sdk-missing-native.jar");
    Path missingHelperJar = outputDir.resolve("zerobus-sdk-missing-helper.jar");
    Path missingStatsJar = outputDir.resolve("zerobus-sdk-missing-stats.jar");
    createJar(classesDir, unshadedJar);
    shadeJar(unshadedJar, shadedJar);
    createJarWithoutNative(unshadedJar, systemPathOnlyJar);
    shadeJar(systemPathOnlyJar, shadedClassesOnlyJar);
    createNativeOnlyJar(unshadedJar, nativeOnlyJar);
    createJarWithoutRegistryMethod(unshadedJar, missingNativeJar);
    createJarWithoutClass(unshadedJar, missingHelperJar, "NativeTestHelper");
    createJarWithoutClass(unshadedJar, missingStatsJar, "StreamStats");

    String dependencies =
        new String(Files.readAllBytes(new File(args[4]).toPath()), StandardCharsets.UTF_8).trim();
    List<String> fullDependencies = splitClasspath(dependencies);
    String fullClasspath = classpath(testClassesDir, unshadedJar, shadedJar, fullDependencies);
    String concurrentClasspath = classpath(testClassesDir, unshadedJar, null, fullDependencies);
    String failedLoadClasspath =
        classpath(testClassesDir, missingNativeJar, null, fullDependencies);
    String missingHelperClasspath =
        classpath(testClassesDir, missingHelperJar, null, fullDependencies);
    String missingStatsClasspath =
        classpath(testClassesDir, missingStatsJar, null, fullDependencies);
    String provenanceClasspath = classpath(testClassesDir, null, null, fullDependencies);
    String splitDefaultClasspath =
        classpath(testClassesDir, systemPathOnlyJar, nativeOnlyJar, fullDependencies);
    String splitRelocatedClasspath =
        classpath(testClassesDir, shadedClassesOnlyJar, nativeOnlyJar, fullDependencies);
    String smokeClasspath =
        classpath(testClassesDir, unshadedJar, null, minimalDependencies(dependencies));

    runFork(
        outputDir, emptyNativeDir, smokeClasspath, "com.databricks.zerobus.RegularJarSmokeRunner");
    for (int attempt = 0; attempt < 3; attempt++) {
      runFork(
          outputDir,
          emptyNativeDir,
          concurrentClasspath,
          RelocatedSdkTestRunner.class.getName(),
          "--child",
          "concurrent");
    }
    runFork(
        outputDir,
        nativeDir,
        failedLoadClasspath,
        RelocatedSdkTestRunner.class.getName(),
        "--child",
        "failed-load");
    runForkExpectFailure(
        outputDir,
        nativeDir,
        missingHelperClasspath,
        "JNI load failure did not preserve NoSuchMethodError for nativeTestRegisteredMethods",
        RelocatedSdkTestRunner.class.getName(),
        "--child",
        "failed-load");
    runFork(
        outputDir,
        nativeDir,
        missingStatsClasspath,
        RelocatedSdkTestRunner.class.getName(),
        "--child",
        "missing-stats");
    String nativeResource =
        "native/" + nativeDir.getFileName() + "/" + System.mapLibraryName("zerobus_jni");
    runFork(
        outputDir,
        emptyNativeDir,
        provenanceClasspath,
        RelocatedSdkTestRunner.class.getName(),
        "--child",
        "provenance",
        unshadedJar.toString(),
        nativeResource);
    runFork(
        outputDir,
        emptyNativeDir,
        splitDefaultClasspath,
        RelocatedSdkTestRunner.class.getName(),
        "--child",
        "split-native",
        ORIGINAL_PACKAGE);
    runFork(
        outputDir,
        emptyNativeDir,
        splitRelocatedClasspath,
        RelocatedSdkTestRunner.class.getName(),
        "--child",
        "split-native",
        RELOCATED_PACKAGE);
    runFork(
        outputDir,
        emptyNativeDir,
        provenanceClasspath,
        RelocatedSdkTestRunner.class.getName(),
        "--child",
        "unresolved-code-source",
        systemPathOnlyJar.toString(),
        nativeOnlyJar.toString(),
        "default-protection-domain");
    runFork(
        outputDir,
        emptyNativeDir,
        provenanceClasspath,
        RelocatedSdkTestRunner.class.getName(),
        "--child",
        "unresolved-code-source",
        systemPathOnlyJar.toString(),
        nativeOnlyJar.toString(),
        "file-localhost");
    // The read-denial fixture relies on SecurityManager support available in the JDK 17 test job.
    if ("17".equals(System.getProperty("java.specification.version"))) {
      runFork(
          outputDir,
          emptyNativeDir,
          provenanceClasspath,
          RelocatedSdkTestRunner.class.getName(),
          "--child",
          "denied-own-native-read",
          unshadedJar.toString(),
          classesDir.toString(),
          nativeOnlyJar.toString(),
          nativeResource);
    }
    runFork(
        outputDir,
        nativeDir,
        provenanceClasspath,
        RelocatedSdkTestRunner.class.getName(),
        "--child",
        "independent-loaders",
        systemPathOnlyJar.toString(),
        unshadedJar.toString(),
        String.join(File.pathSeparator, fullDependencies));
    runFork(
        outputDir,
        nativeDir,
        fullClasspath,
        RelocatedSdkTestRunner.class.getName(),
        "--child",
        "coexist",
        "default-first");
    runFork(
        outputDir,
        nativeDir,
        fullClasspath,
        RelocatedSdkTestRunner.class.getName(),
        "--child",
        "coexist",
        "relocated-first");
    System.out.println("Relocated SDK shading checks passed");
  }

  private static void runChild(String[] args) throws Exception {
    if (args.length == 2 && "concurrent".equals(args[1])) {
      runConcurrentFirstUse();
    } else if (args.length == 2 && "failed-load".equals(args[1])) {
      runFailedLoad();
    } else if (args.length == 2 && "missing-stats".equals(args[1])) {
      runMissingStats();
    } else if (args.length == 3 && "split-native".equals(args[1])) {
      assertNativeLibraryUsable(ClassLoader.getSystemClassLoader(), "split native JAR", args[2]);
    } else if (args.length == 5 && "unresolved-code-source".equals(args[1])) {
      runUnresolvedCodeSource(new File(args[2]).toPath(), new File(args[3]).toPath(), args[4]);
    } else if (args.length == 6 && "denied-own-native-read".equals(args[1])) {
      runDeniedOwnNativeRead(
          new File(args[2]).toPath(),
          new File(args[3]).toPath(),
          new File(args[4]).toPath(),
          args[5]);
    } else if (args.length == 4 && "provenance".equals(args[1])) {
      runProvenance(new File(args[2]).toPath(), args[3]);
    } else if (args.length == 5 && "independent-loaders".equals(args[1])) {
      runIndependentLoaders(
          new File(args[2]).toPath(), new File(args[3]).toPath(), splitClasspath(args[4]));
    } else if (args.length == 3 && "coexist".equals(args[1])) {
      runCoexistence(args[2]);
    } else {
      throw new IllegalArgumentException("Invalid relocation test child arguments");
    }
  }

  private static void runCoexistence(String order) throws Exception {
    ClassLoader loader = ClassLoader.getSystemClassLoader();
    String first = "default-first".equals(order) ? ORIGINAL_PACKAGE : RELOCATED_PACKAGE;
    String second = ORIGINAL_PACKAGE.equals(first) ? RELOCATED_PACKAGE : ORIGINAL_PACKAGE;
    exerciseCopy(first, loader);
    exerciseCopy(second, loader);
    exerciseCopy(first, loader);
  }

  private static void exerciseCopy(String packageName, ClassLoader loader) throws Exception {
    Class.forName(packageName + ".NativeLoader", true, loader)
        .getMethod("ensureLoaded")
        .invoke(null);
    assertPackagePropertyCleared();

    Class<?> sdkClass = Class.forName(packageName + ".ZerobusSdk", true, loader);
    Class<?> helperClass = Class.forName(packageName + ".NativeTestHelper", true, loader);
    String[] registered =
        (String[]) helperClass.getMethod("nativeTestRegisteredMethods").invoke(null);
    Set<String> expected = NativeRegistrationTest.nativeMethods(packageName, loader);
    Set<String> actual = new TreeSet<>(Arrays.asList(registered));
    if (!expected.equals(actual)) {
      throw new AssertionError(
          packageName
              + " registration mismatch. Missing: "
              + difference(expected, actual)
              + "; unexpected: "
              + difference(actual, expected));
    }

    Object builder = sdkClass.getMethod("builder").invoke(null);
    Class<?> builderClass = Class.forName(packageName + ".ZerobusSdkBuilder", true, loader);
    builder =
        builderClass.getMethod("serverEndpoint", String.class).invoke(builder, SERVER_ENDPOINT);
    Object sdk = builderClass.getMethod("build").invoke(builder);
    try {
      sdkClass.getMethod("close").invoke(sdk);
    } catch (java.lang.reflect.InvocationTargetException error) {
      throw new AssertionError(packageName + " SDK close failed", error.getCause());
    }
    verifyExceptionTypes(packageName, helperClass, loader);
    exerciseStreamStats(packageName, sdkClass, helperClass, loader);
  }

  private static void exerciseStreamStats(
      String packageName, Class<?> sdkClass, Class<?> helperClass, ClassLoader loader)
      throws Exception {
    java.lang.reflect.Method start =
        helperClass.getDeclaredMethod("nativeTestStartStatsMockServer");
    start.setAccessible(true);
    String endpoint = (String) start.invoke(null);
    String table = "test_catalog.test_schema.relocated_stats_" + System.nanoTime();
    java.lang.reflect.Method script =
        helperClass.getDeclaredMethod(
            "nativeTestInjectStatsErrorScript", String.class, int.class, long.class);
    script.setAccessible(true);
    script.invoke(null, table, 8, 2500L);

    try (AutoCloseable sdk =
        (AutoCloseable)
            sdkClass
                .getConstructor(String.class, String.class)
                .newInstance(endpoint, "https://mock-uc.invalid")) {
      Object builder = sdkClass.getMethod("streamBuilder").invoke(sdk);
      Class<?> builderClass = Class.forName(packageName + ".StreamBuilder", true, loader);
      builderClass.getMethod("table", String.class).invoke(builder, table);
      builderClass.getMethod("personalAccessToken", String.class).invoke(builder, "test-token");
      builderClass.getMethod("recovery", boolean.class).invoke(builder, false);
      Object jsonBuilder = builderClass.getMethod("json").invoke(builder);
      java.util.concurrent.CompletableFuture<?> future =
          (java.util.concurrent.CompletableFuture<?>)
              jsonBuilder.getClass().getMethod("build").invoke(jsonBuilder);
      AutoCloseable stream = (AutoCloseable) future.get(30, TimeUnit.SECONDS);
      try {
        Class<?> base = Class.forName(packageName + ".BaseZerobusStream", false, loader);
        java.lang.reflect.Method getStats = base.getDeclaredMethod("getStats");
        getStats.setAccessible(true);
        Object initial = getStats.invoke(stream);
        Class<?> statsClass = Class.forName(packageName + ".StreamStats", false, loader);
        if (initial.getClass() != statsClass) {
          throw new AssertionError(packageName + " returned stats from the wrong package");
        }
        stream
            .getClass()
            .getMethod("ingestRecordOffset", String.class)
            .invoke(stream, "{\"id\":1}");
        java.lang.reflect.Method flush = base.getDeclaredMethod("flush");
        flush.setAccessible(true);
        try {
          flush.invoke(stream);
          throw new AssertionError("Expected scripted stream failure");
        } catch (java.lang.reflect.InvocationTargetException expected) {
          if (!Class.forName(packageName + ".ZerobusException", false, loader)
              .isInstance(expected.getCause())) {
            throw expected;
          }
        }
        Object stats = getStats.invoke(stream);
        Object error =
            ((java.util.Optional<?>) statsClass.getMethod("getLastError").invoke(stats))
                .orElseThrow(() -> new AssertionError("Missing stream error"));
        Class<?> errorClass = Class.forName(packageName + ".StreamStats$LastError", false, loader);
        if (error.getClass() != errorClass
            || !java.util.OptionalInt.of(8)
                .equals(errorClass.getMethod("getGrpcStatusCode").invoke(error))
            || !java.util.Optional.of(java.time.Duration.ofMillis(2500))
                .equals(errorClass.getMethod("getRetryDelay").invoke(error))) {
          throw new AssertionError(packageName + " returned incorrect stream error stats");
        }
      } finally {
        try {
          stream.close();
        } catch (Exception expectedAfterScriptedFailure) {
          if (!Class.forName(packageName + ".ZerobusException", false, loader)
              .isInstance(expectedAfterScriptedFailure)) {
            throw expectedAfterScriptedFailure;
          }
        }
      }
    }
  }

  private static void verifyExceptionTypes(
      String packageName, Class<?> helperClass, ClassLoader loader) throws Exception {
    Class<?> zerobusException = Class.forName(packageName + ".ZerobusException", false, loader);
    Class<?> nonRetriableException =
        Class.forName(packageName + ".NonRetriableException", false, loader);
    try {
      helperClass.getMethod("nativeTestPanic").invoke(null);
      throw new AssertionError("Expected native panic to throw a Zerobus exception");
    } catch (java.lang.reflect.InvocationTargetException error) {
      Throwable cause = error.getCause();
      if (!nonRetriableException.isInstance(cause) || !zerobusException.isInstance(cause)) {
        throw new AssertionError(
            packageName + " native error used the wrong exception class", cause);
      }
    }
  }

  private static void runIndependentLoaders(
      Path systemPathOnlyJar, Path bundledJar, List<String> dependencies) throws Exception {
    List<URL> firstUrls = new ArrayList<>();
    firstUrls.add(systemPathOnlyJar.toUri().toURL());
    List<URL> secondUrls = new ArrayList<>();
    secondUrls.add(bundledJar.toUri().toURL());
    for (String dependency : dependencies) {
      URL url = new File(dependency).toURI().toURL();
      firstUrls.add(url);
      secondUrls.add(url);
    }
    try (URLClassLoader first = new URLClassLoader(firstUrls.toArray(new URL[0]), null);
        URLClassLoader second = new URLClassLoader(secondUrls.toArray(new URL[0]), null)) {
      assertNativeLibraryUsable(first, "first URLClassLoader");
      assertNativeLibraryUsable(second, "second URLClassLoader");
    }
  }

  private static void assertNativeLibraryUsable(ClassLoader loader, String description)
      throws Exception {
    assertNativeLibraryUsable(loader, description, ORIGINAL_PACKAGE);
  }

  private static void assertNativeLibraryUsable(
      ClassLoader loader, String description, String packageName) throws Exception {
    Class<?> nativeLoader = Class.forName(packageName + ".NativeLoader", true, loader);
    if (!(Boolean) nativeLoader.getMethod("isLoaded").invoke(null)) {
      throw new AssertionError(
          description + " did not load its JNI library",
          (Throwable) nativeLoader.getMethod("getLoadError").invoke(null));
    }
    Class<?> helper = Class.forName(packageName + ".NativeTestHelper", true, loader);
    helper.getMethod("nativeTestRegisteredMethods").invoke(null);
  }

  private static void runUnresolvedCodeSource(Path classesJar, Path nativeJar, String mode)
      throws Exception {
    URLClassLoader parent =
        new URLClassLoader(
            new URL[] {nativeJar.toUri().toURL()}, ClassLoader.getSystemClassLoader());
    try (URLClassLoader parentLoader = parent) {
      ArchiveClassLoader sdkLoader;
      if ("default-protection-domain".equals(mode)) {
        sdkLoader = new ArchiveClassLoader(parentLoader, classesJar);
      } else if ("file-localhost".equals(mode)) {
        java.net.URI archiveUri = classesJar.toAbsolutePath().toUri();
        URL codeSource = new java.net.URI("file", "localhost", archiveUri.getPath(), null).toURL();
        sdkLoader = new ArchiveClassLoader(parentLoader, classesJar, codeSource);
      } else {
        throw new IllegalArgumentException("Unknown code-source test mode: " + mode);
      }

      Class<?> loaderClass = Class.forName(ORIGINAL_PACKAGE + ".NativeLoader", false, sdkLoader);
      CodeSource codeSource = loaderClass.getProtectionDomain().getCodeSource();
      if ("default-protection-domain".equals(mode)) {
        if (codeSource == null || codeSource.getLocation() != null) {
          throw new AssertionError(
              "The fixture did not use a null-location default protection domain");
        }
      } else if (codeSource == null
          || codeSource.getLocation() == null
          || !"localhost".equals(codeSource.getLocation().getHost())) {
        throw new AssertionError("The fixture did not use a file://localhost code source");
      }
      assertNativeLibraryUsable(sdkLoader, "unresolved code source: " + mode);
    }
  }

  private static void runDeniedOwnNativeRead(
      Path classesJar, Path classesDirectory, Path nativeJar, String resourceName)
      throws Exception {
    Path deniedNative = classesDirectory.resolve(resourceName).toAbsolutePath().normalize();
    if (!Files.isRegularFile(deniedNative)) {
      throw new AssertionError("The fixture is missing its own native file");
    }
    try (JarFile jar = new JarFile(nativeJar.toFile())) {
      if (jar.getJarEntry(resourceName) == null) {
        throw new AssertionError("The parent native JAR is missing " + resourceName);
      }
    }

    URLClassLoader parent =
        new URLClassLoader(
            new URL[] {nativeJar.toUri().toURL()}, ClassLoader.getSystemClassLoader());
    try (URLClassLoader parentLoader = parent) {
      ClassLoader sdkLoader =
          new ArchiveClassLoader(parentLoader, classesJar, classesDirectory.toUri().toURL());
      SecurityManager previousManager = System.getSecurityManager();
      System.setSecurityManager(new DenyNativeReadSecurityManager(deniedNative));
      try {
        Class<?> nativeLoader = Class.forName(ORIGINAL_PACKAGE + ".NativeLoader", true, sdkLoader);
        if ((Boolean) nativeLoader.getMethod("isLoaded").invoke(null)) {
          throw new AssertionError(
              "The loader used a parent resource after its own read was denied");
        }
        Throwable loadError = (Throwable) nativeLoader.getMethod("getLoadError").invoke(null);
        if (!hasThrowable(loadError, SecurityException.class, "denied own native read")) {
          throw new AssertionError(
              "A denied read of the SDK's own native file was not preserved", loadError);
        }
      } finally {
        System.setSecurityManager(previousManager);
      }
    }
  }

  private static final class DenyNativeReadSecurityManager extends SecurityManager {
    private final Path deniedPath;

    DenyNativeReadSecurityManager(Path deniedPath) {
      this.deniedPath = deniedPath;
    }

    @Override
    public void checkPermission(java.security.Permission permission) {}

    @Override
    public void checkPermission(java.security.Permission permission, Object context) {}

    @Override
    public void checkRead(String file) {
      if (file != null && deniedPath.equals(new File(file).toPath().toAbsolutePath().normalize())) {
        throw new SecurityException("denied own native read: " + file);
      }
    }

    @Override
    public void checkRead(String file, Object context) {
      checkRead(file);
    }
  }

  private static void runProvenance(Path sdkJar, String resourceName) throws Exception {
    try (JarFile jar = new JarFile(sdkJar.toFile())) {
      if (jar.getJarEntry(resourceName) == null) {
        throw new AssertionError("SDK test archive is missing " + resourceName);
      }
    }

    Path competingResources = Files.createTempDirectory("zerobus competing native ");
    Path competingLibrary = competingResources.resolve(resourceName);
    Files.createDirectories(competingLibrary.getParent());
    Files.write(competingLibrary, new byte[] {0, 1, 2, 3});

    URLClassLoader parent =
        new URLClassLoader(
            new URL[] {competingResources.toUri().toURL()}, ClassLoader.getSystemClassLoader());
    URL codeSource = new URL("jar:" + sdkJar.toUri().toURL().toExternalForm() + "!/");
    try (URLClassLoader parentLoader = parent) {
      ClassLoader sdkLoader = new ArchiveClassLoader(parentLoader, sdkJar, codeSource);
      URL competingResource = sdkLoader.getResource(resourceName);
      if (competingResource == null
          || !competingLibrary.equals(Paths.get(competingResource.toURI()))) {
        throw new AssertionError("The fixture did not expose its invalid parent resource");
      }
      assertNativeLibraryUsable(sdkLoader, "archive-scoped classloader");
    }
  }

  private static final class ArchiveClassLoader extends ClassLoader {
    private final Path archive;
    private final URL codeSource;
    private final boolean useDefaultProtectionDomain;

    ArchiveClassLoader(ClassLoader parent, Path archive) {
      super(parent);
      this.archive = archive;
      this.codeSource = null;
      this.useDefaultProtectionDomain = true;
    }

    ArchiveClassLoader(ClassLoader parent, Path archive, URL codeSource) {
      super(parent);
      this.archive = archive;
      this.codeSource = codeSource;
      this.useDefaultProtectionDomain = false;
    }

    @Override
    protected synchronized Class<?> loadClass(String name, boolean resolve)
        throws ClassNotFoundException {
      if (name.startsWith(ORIGINAL_PACKAGE + ".")) {
        Class<?> type = findLoadedClass(name);
        if (type == null) {
          type = findClass(name);
        }
        if (resolve) {
          resolveClass(type);
        }
        return type;
      }
      return super.loadClass(name, resolve);
    }

    @Override
    protected Class<?> findClass(String name) throws ClassNotFoundException {
      String entryName = name.replace('.', '/') + ".class";
      try (JarFile jar = new JarFile(archive.toFile())) {
        JarEntry entry = jar.getJarEntry(entryName);
        if (entry == null) {
          throw new ClassNotFoundException(name);
        }
        byte[] bytes;
        try (java.io.InputStream input = jar.getInputStream(entry)) {
          bytes = readAllBytes(input);
        }
        if (useDefaultProtectionDomain) {
          return defineClass(name, bytes, 0, bytes.length);
        }
        CodeSource source = new CodeSource(codeSource, (java.security.cert.Certificate[]) null);
        ProtectionDomain domain = new ProtectionDomain(source, null, this, null);
        return defineClass(name, bytes, 0, bytes.length, domain);
      } catch (IOException error) {
        throw new ClassNotFoundException(name, error);
      }
    }
  }

  private static boolean hasNoSuchMethodError(Throwable error, String methodName) {
    return hasThrowable(error, NoSuchMethodError.class, methodName);
  }

  private static boolean hasThrowable(
      Throwable error, Class<? extends Throwable> type, String messageFragment) {
    Set<Throwable> visited =
        Collections.newSetFromMap(new java.util.IdentityHashMap<Throwable, Boolean>());
    List<Throwable> pending = new ArrayList<>();
    if (error != null) {
      pending.add(error);
    }
    for (int index = 0; index < pending.size(); index++) {
      Throwable current = pending.get(index);
      if (!visited.add(current)) {
        continue;
      }
      if (type.isInstance(current)
          && (messageFragment == null
              || (current.getMessage() != null
                  && current.getMessage().contains(messageFragment)))) {
        return true;
      }
      if (current.getCause() != null) {
        pending.add(current.getCause());
      }
      Collections.addAll(pending, current.getSuppressed());
    }
    return false;
  }

  private static void assertPackagePropertyCleared() {
    boolean leaked =
        System.getProperties().stringPropertyNames().stream()
            .anyMatch(name -> name.startsWith("zerobus.jni.package."));
    if (leaked) {
      throw new AssertionError("JNI package property was not cleared after native loading");
    }
  }

  private static void runMissingStats() throws Exception {
    Class<?> nativeLoader =
        Class.forName(ORIGINAL_PACKAGE + ".NativeLoader", true, ClassLoader.getSystemClassLoader());
    if ((Boolean) nativeLoader.getMethod("isLoaded").invoke(null)) {
      throw new AssertionError("A library with a missing StreamStats class loaded successfully");
    }
    Throwable loadError = (Throwable) nativeLoader.getMethod("getLoadError").invoke(null);
    if (!hasThrowable(loadError, ClassNotFoundException.class, "StreamStats")) {
      throw new AssertionError("JNI load did not report the missing StreamStats class", loadError);
    }
    assertPackagePropertyCleared();
    java.lang.reflect.Method nativeAbiVersion = nativeLoader.getDeclaredMethod("nativeAbiVersion");
    nativeAbiVersion.setAccessible(true);
    try {
      nativeAbiVersion.invoke(null);
      throw new AssertionError("JNI methods were registered after the class-cache failure");
    } catch (java.lang.reflect.InvocationTargetException error) {
      if (!(error.getCause() instanceof UnsatisfiedLinkError)) {
        throw new AssertionError("Unexpected failure calling an unregistered native method", error);
      }
    }
  }

  private static void runFailedLoad() throws Exception {
    ClassLoader loader = ClassLoader.getSystemClassLoader();
    Class<?> nativeLoader = Class.forName(ORIGINAL_PACKAGE + ".NativeLoader", true, loader);
    if ((Boolean) nativeLoader.getMethod("isLoaded").invoke(null)) {
      throw new AssertionError("A library with a missing native declaration loaded successfully");
    }
    Throwable loadError = (Throwable) nativeLoader.getMethod("getLoadError").invoke(null);
    Throwable bundledError = loadError == null ? null : loadError.getCause();
    if (!(bundledError instanceof UnsatisfiedLinkError)
        || bundledError.getMessage() == null
        || !bundledError.getMessage().contains("Native library not found beside NativeLoader")) {
      throw new AssertionError(
          "The bundled-library failure should be the combined error cause", loadError);
    }
    if (!hasNoSuchMethodError(loadError, "nativeTestRegisteredMethods")) {
      throw new AssertionError(
          "JNI load failure did not preserve NoSuchMethodError for nativeTestRegisteredMethods",
          loadError);
    }
    assertPackagePropertyCleared();

    java.lang.reflect.Method nativeAbiVersion = nativeLoader.getDeclaredMethod("nativeAbiVersion");
    nativeAbiVersion.setAccessible(true);
    try {
      nativeAbiVersion.invoke(null);
      throw new AssertionError("JNI bindings installed before the failure were not rolled back");
    } catch (java.lang.reflect.InvocationTargetException error) {
      if (!(error.getCause() instanceof UnsatisfiedLinkError)) {
        throw new AssertionError("Unexpected failure calling a rolled-back native method", error);
      }
    }

    try {
      Class.forName(ORIGINAL_PACKAGE + ".ZerobusSdk", true, loader);
      throw new AssertionError("The SDK remained usable after JNI registration failed");
    } catch (ExceptionInInitializerError | UnsatisfiedLinkError error) {
      Throwable cause = error instanceof ExceptionInInitializerError ? error.getCause() : error;
      if (!(cause instanceof UnsatisfiedLinkError)
          || !cause.getMessage().contains("Native library failed to load")) {
        throw new AssertionError("The SDK exposed a half-initialized native library", error);
      }
    }
  }

  private static void runConcurrentFirstUse() throws Exception {
    ClassLoader loader = ClassLoader.getSystemClassLoader();
    CountDownLatch ready = new CountDownLatch(2);
    CountDownLatch start = new CountDownLatch(1);
    CountDownLatch done = new CountDownLatch(2);
    AtomicReference<Throwable> failure = new AtomicReference<>();

    Thread sdkThread =
        initializerThread(loader, ORIGINAL_PACKAGE + ".ZerobusSdk", ready, start, done, failure);
    Thread arrowThread =
        initializerThread(
            loader, ORIGINAL_PACKAGE + ".ZerobusArrowStream", ready, start, done, failure);
    sdkThread.setDaemon(true);
    arrowThread.setDaemon(true);
    sdkThread.start();
    arrowThread.start();
    if (!ready.await(5, TimeUnit.SECONDS)) {
      throw new AssertionError("Concurrent class initialization did not reach the start barrier");
    }
    start.countDown();
    if (!done.await(15, TimeUnit.SECONDS)) {
      throw new AssertionError("Concurrent first use deadlocked while loading the JNI library");
    }
    if (failure.get() != null) {
      throw new AssertionError("Concurrent first use failed", failure.get());
    }
  }

  private static Thread initializerThread(
      ClassLoader loader,
      String className,
      CountDownLatch ready,
      CountDownLatch start,
      CountDownLatch done,
      AtomicReference<Throwable> failure) {
    return new Thread(
        () -> {
          ready.countDown();
          try {
            if (!start.await(5, TimeUnit.SECONDS)) {
              throw new AssertionError("Concurrent class initialization start timed out");
            }
            Class.forName(className, true, loader);
          } catch (Throwable error) {
            failure.compareAndSet(null, error);
          } finally {
            done.countDown();
          }
        },
        "init-" + className.substring(className.lastIndexOf('.') + 1));
  }

  private static void runFork(
      Path workDir, Path nativeDir, String classpath, String mainClass, String... args)
      throws Exception {
    runFork(workDir, nativeDir, classpath, true, null, mainClass, args);
  }

  private static void runForkExpectFailure(
      Path workDir,
      Path nativeDir,
      String classpath,
      String expectedFailure,
      String mainClass,
      String... args)
      throws Exception {
    runFork(workDir, nativeDir, classpath, true, expectedFailure, mainClass, args);
  }

  private static void runFork(
      Path workDir,
      Path nativeDir,
      String classpath,
      boolean checkJni,
      String expectedFailure,
      String mainClass,
      String... args)
      throws Exception {
    List<String> command = new ArrayList<>();
    String javaExe =
        System.getProperty("os.name", "").toLowerCase().contains("windows") ? "java.exe" : "java";
    command.add(new File(new File(System.getProperty("java.home"), "bin"), javaExe).toString());
    if (checkJni) {
      command.add("-Xcheck:jni");
    }
    if (args.length > 1 && "denied-own-native-read".equals(args[1])) {
      command.add("-Djava.security.manager=allow");
    }
    command.add("-Djava.library.path=" + nativeDir);
    command.add("-cp");
    command.add(classpath);
    command.add(mainClass);
    command.addAll(Arrays.asList(args));

    Path output = Files.createTempFile(workDir, "relocation-child-", ".log");
    ProcessBuilder builder = new ProcessBuilder(command);
    builder.directory(workDir.toFile());
    builder.redirectErrorStream(true);
    builder.redirectOutput(output.toFile());
    Process process = builder.start();
    if (!process.waitFor(45, TimeUnit.SECONDS)) {
      process.destroyForcibly();
      throw new AssertionError("Relocation child timed out: " + String.join(" ", command));
    }
    String result = new String(Files.readAllBytes(output), StandardCharsets.UTF_8);
    Files.deleteIfExists(output);
    if (expectedFailure == null) {
      if (process.exitValue() != 0) {
        throw new AssertionError("Relocation child failed: " + result);
      }
    } else if (process.exitValue() == 0 || !result.contains(expectedFailure)) {
      throw new AssertionError("Relocation child did not fail as expected: " + result);
    }
    if (checkJni && result.contains("JNI call made with exception pending")) {
      throw new AssertionError("Checked JNI reported a pending-exception warning: " + result);
    }
    System.out.print(result);
  }

  private static void createJarWithoutNative(Path input, Path output) throws IOException {
    Files.createDirectories(output.getParent());
    try (JarFile inputJar = new JarFile(input.toFile());
        JarOutputStream outputJar = new JarOutputStream(Files.newOutputStream(output))) {
      Enumeration<JarEntry> entries = inputJar.entries();
      while (entries.hasMoreElements()) {
        JarEntry entry = entries.nextElement();
        if (entry.getName().startsWith("native/")) {
          continue;
        }
        JarEntry copy = new JarEntry(entry.getName());
        if (entry.getTime() >= 0) {
          copy.setTime(entry.getTime());
        }
        outputJar.putNextEntry(copy);
        if (!entry.isDirectory()) {
          try (java.io.InputStream stream = inputJar.getInputStream(entry)) {
            outputJar.write(readAllBytes(stream));
          }
        }
        outputJar.closeEntry();
      }
    }
  }

  private static void createNativeOnlyJar(Path input, Path output) throws IOException {
    Files.createDirectories(output.getParent());
    try (JarFile inputJar = new JarFile(input.toFile());
        JarOutputStream outputJar = new JarOutputStream(Files.newOutputStream(output))) {
      Enumeration<JarEntry> entries = inputJar.entries();
      while (entries.hasMoreElements()) {
        JarEntry entry = entries.nextElement();
        if (!entry.getName().startsWith("native/")) {
          continue;
        }
        JarEntry copy = new JarEntry(entry.getName());
        if (entry.getTime() >= 0) {
          copy.setTime(entry.getTime());
        }
        outputJar.putNextEntry(copy);
        if (!entry.isDirectory()) {
          try (java.io.InputStream stream = inputJar.getInputStream(entry)) {
            outputJar.write(readAllBytes(stream));
          }
        }
        outputJar.closeEntry();
      }
    }
  }

  private static void createJarWithoutClass(Path input, Path output, String className)
      throws IOException {
    Files.createDirectories(output.getParent());
    boolean[] removedClass = {false};
    try (JarFile inputJar = new JarFile(input.toFile());
        JarOutputStream outputJar = new JarOutputStream(Files.newOutputStream(output))) {
      Enumeration<JarEntry> entries = inputJar.entries();
      while (entries.hasMoreElements()) {
        JarEntry entry = entries.nextElement();
        if (entry.getName().startsWith("native/")) {
          continue;
        }
        if (("com/databricks/zerobus/" + className + ".class").equals(entry.getName())) {
          removedClass[0] = true;
          continue;
        }
        JarEntry copy = new JarEntry(entry.getName());
        if (entry.getTime() >= 0) {
          copy.setTime(entry.getTime());
        }
        outputJar.putNextEntry(copy);
        if (!entry.isDirectory()) {
          try (java.io.InputStream stream = inputJar.getInputStream(entry)) {
            outputJar.write(readAllBytes(stream));
          }
        }
        outputJar.closeEntry();
      }
    }
    if (!removedClass[0]) {
      throw new AssertionError("Could not remove " + className + " from the fixture");
    }
  }

  private static void createJarWithoutRegistryMethod(Path input, Path output) throws IOException {
    Files.createDirectories(output.getParent());
    boolean[] removedMethod = {false};
    try (JarFile inputJar = new JarFile(input.toFile());
        JarOutputStream outputJar = new JarOutputStream(Files.newOutputStream(output))) {
      Enumeration<JarEntry> entries = inputJar.entries();
      while (entries.hasMoreElements()) {
        JarEntry entry = entries.nextElement();
        if (entry.getName().startsWith("native/")) {
          continue;
        }
        byte[] contents;
        try (java.io.InputStream stream = inputJar.getInputStream(entry)) {
          contents = readAllBytes(stream);
        }
        if ("com/databricks/zerobus/NativeTestHelper.class".equals(entry.getName())) {
          contents = removeRegisteredMethodsMethod(contents, removedMethod);
        }
        JarEntry copy = new JarEntry(entry.getName());
        if (entry.getTime() >= 0) {
          copy.setTime(entry.getTime());
        }
        outputJar.putNextEntry(copy);
        if (!entry.isDirectory()) {
          outputJar.write(contents);
        }
        outputJar.closeEntry();
      }
    }
    if (!removedMethod[0]) {
      throw new AssertionError("Could not remove the test registry declaration from the fixture");
    }
  }

  private static byte[] removeRegisteredMethodsMethod(byte[] bytes, boolean[] removedMethod) {
    ClassReader reader = new ClassReader(bytes);
    ClassWriter writer = new ClassWriter(reader, 0);
    reader.accept(
        new ClassVisitor(Opcodes.ASM9, writer) {
          @Override
          public MethodVisitor visitMethod(
              int access, String name, String descriptor, String signature, String[] exceptions) {
            if ("nativeTestRegisteredMethods".equals(name)
                && "()[Ljava/lang/String;".equals(descriptor)) {
              removedMethod[0] = true;
              return null;
            }
            return super.visitMethod(access, name, descriptor, signature, exceptions);
          }
        },
        0);
    return writer.toByteArray();
  }

  private static byte[] readAllBytes(java.io.InputStream input) throws IOException {
    java.io.ByteArrayOutputStream output = new java.io.ByteArrayOutputStream();
    byte[] buffer = new byte[8192];
    int count;
    while ((count = input.read(buffer)) != -1) {
      output.write(buffer, 0, count);
    }
    return output.toByteArray();
  }

  private static void createJar(Path classesDir, Path jarPath) throws IOException {
    Files.createDirectories(jarPath.getParent());
    try (JarOutputStream output = new JarOutputStream(Files.newOutputStream(jarPath))) {
      Files.walkFileTree(
          classesDir,
          new SimpleFileVisitor<Path>() {
            @Override
            public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs)
                throws IOException {
              if (!classesDir.equals(dir)) {
                String name =
                    classesDir.relativize(dir).toString().replace(File.separatorChar, '/') + "/";
                output.putNextEntry(new JarEntry(name));
                output.closeEntry();
              }
              return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs)
                throws IOException {
              if (!attrs.isRegularFile()) {
                return FileVisitResult.CONTINUE;
              }
              String name = classesDir.relativize(file).toString().replace(File.separatorChar, '/');
              output.putNextEntry(new JarEntry(name));
              Files.copy(file, output);
              output.closeEntry();
              return FileVisitResult.CONTINUE;
            }
          });
    }
  }

  private static void shadeJar(Path input, Path output) throws Exception {
    ShadeRequest request = new ShadeRequest();
    request.setJars(Collections.singleton(input.toFile()));
    request.setUberJar(output.toFile());
    request.setFilters(Collections.<Filter>emptyList());
    request.setRelocators(
        Collections.<Relocator>singletonList(
            new SimpleRelocator(
                "com.databricks.zerobus",
                RELOCATED_PACKAGE,
                Collections.<String>emptyList(),
                Collections.<String>emptyList())));
    request.setResourceTransformers(Collections.<ResourceTransformer>emptyList());
    new DefaultShader().shade(request);
  }

  private static String classpath(
      Path testClasses, Path firstJar, Path secondJar, List<String> dependencies) {
    List<String> entries = new ArrayList<>();
    entries.add(testClasses.toString());
    if (firstJar != null) {
      entries.add(firstJar.toString());
    }
    if (secondJar != null) {
      entries.add(secondJar.toString());
    }
    entries.addAll(dependencies);
    return String.join(File.pathSeparator, entries);
  }

  private static List<String> splitClasspath(String classpath) {
    List<String> entries = new ArrayList<>();
    for (String entry : classpath.split(java.util.regex.Pattern.quote(File.pathSeparator))) {
      if (!entry.isEmpty()) {
        entries.add(entry);
      }
    }
    return entries;
  }

  private static List<String> minimalDependencies(String dependencyClasspath) {
    List<String> minimal = new ArrayList<>();
    for (String entry : splitClasspath(dependencyClasspath)) {
      String fileName = new File(entry).getName();
      if (fileName.startsWith("protobuf-java-") || fileName.startsWith("slf4j-api-")) {
        minimal.add(entry);
      }
    }
    if (minimal.size() != 2) {
      throw new AssertionError("Expected only protobuf and SLF4J on the smoke-test classpath");
    }
    return minimal;
  }

  private static Set<String> difference(Set<String> left, Set<String> right) {
    Set<String> result = new TreeSet<>(left);
    result.removeAll(right);
    return result;
  }
}
