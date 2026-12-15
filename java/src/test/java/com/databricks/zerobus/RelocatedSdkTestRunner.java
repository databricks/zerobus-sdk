package com.databricks.zerobus;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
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
          "Expected --orchestrate <classes> <test-classes> <output-dir> <deps-classpath> <native-dir>");
    }

    Path classesDir = new File(args[1]).toPath();
    Path testClassesDir = new File(args[2]).toPath();
    Path outputDir = new File(args[3]).toPath();
    Path nativeDir = new File(args[5]).toPath();
    Files.createDirectories(outputDir);
    Path emptyNativeDir = outputDir.resolve("empty-native-path");
    Files.createDirectories(emptyNativeDir);

    Path unshadedJar = outputDir.resolve("zerobus-sdk-unshaded.jar");
    Path shadedJar = outputDir.resolve("zerobus-sdk-shaded.jar");
    Path missingNativeJar = outputDir.resolve("zerobus-sdk-missing-native.jar");
    createJar(classesDir, unshadedJar);
    shadeJar(unshadedJar, shadedJar);
    createJarWithoutRegistryMethod(unshadedJar, missingNativeJar);

    String dependencies =
        new String(Files.readAllBytes(new File(args[4]).toPath()), StandardCharsets.UTF_8).trim();
    List<String> fullDependencies = splitClasspath(dependencies);
    String fullClasspath = classpath(testClassesDir, unshadedJar, shadedJar, fullDependencies);
    String concurrentClasspath = classpath(testClassesDir, unshadedJar, null, fullDependencies);
    String failedLoadClasspath =
        classpath(testClassesDir, missingNativeJar, null, fullDependencies);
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
        false,
        RelocatedSdkTestRunner.class.getName(),
        "--child",
        "failed-load");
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

  private static void assertPackagePropertyCleared() {
    boolean leaked =
        System.getProperties().stringPropertyNames().stream()
            .anyMatch(name -> name.startsWith("zerobus.jni.package."));
    if (leaked) {
      throw new AssertionError("JNI package property was not cleared after native loading");
    }
  }

  private static void runFailedLoad() throws Exception {
    ClassLoader loader = ClassLoader.getSystemClassLoader();
    Class<?> nativeLoader = Class.forName(ORIGINAL_PACKAGE + ".NativeLoader", true, loader);
    if ((Boolean) nativeLoader.getMethod("isLoaded").invoke(null)) {
      throw new AssertionError("A library with a missing native declaration loaded successfully");
    }
    Throwable loadError = (Throwable) nativeLoader.getMethod("getLoadError").invoke(null);
    String loadMessage = loadError == null ? null : loadError.getMessage();
    if (loadMessage == null
        || !(loadMessage.contains("nativeTestRegisteredMethods")
            || loadMessage.contains("NativeTestHelper"))) {
      throw new AssertionError(
          "JNI load failure did not identify the mismatched method", loadError);
    }
    assertPackagePropertyCleared();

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
    runFork(workDir, nativeDir, classpath, true, mainClass, args);
  }

  private static void runFork(
      Path workDir,
      Path nativeDir,
      String classpath,
      boolean checkJni,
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
    command.add("-Djava.library.path=" + nativeDir);
    command.add("-cp");
    command.add(classpath);
    command.add(mainClass);
    command.addAll(Arrays.asList(args));

    Path output = Files.createTempFile(workDir, "relocation-child-", ".log");
    ProcessBuilder builder = new ProcessBuilder(command);
    builder.redirectErrorStream(true);
    builder.redirectOutput(output.toFile());
    Process process = builder.start();
    if (!process.waitFor(45, TimeUnit.SECONDS)) {
      process.destroyForcibly();
      throw new AssertionError("Relocation child timed out: " + String.join(" ", command));
    }
    String result = new String(Files.readAllBytes(output), StandardCharsets.UTF_8);
    Files.deleteIfExists(output);
    if (process.exitValue() != 0) {
      throw new AssertionError("Relocation child failed: " + result);
    }
    System.out.print(result);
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
    entries.add(firstJar.toString());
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
