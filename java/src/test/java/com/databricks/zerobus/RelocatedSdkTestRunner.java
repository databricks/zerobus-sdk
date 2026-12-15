package com.databricks.zerobus;

import java.io.File;
import java.lang.reflect.InvocationTargetException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Set;
import java.util.TreeSet;

/** Runs the relocated SDK against its bundled JNI library during the test phase. */
public final class RelocatedSdkTestRunner {

  private static final String RELOCATED_PACKAGE = "shaded.com.databricks.zerobus";
  private static final String SERVER_ENDPOINT = "https://endpoint.example.com";

  private RelocatedSdkTestRunner() {}

  public static void main(String[] args) throws Exception {
    if (args.length != 1) {
      throw new IllegalArgumentException("Expected the relocated SDK JAR path");
    }
    NativeLoader.ensureLoaded();
    assertPackagePropertyCleared();
    buildSdk();

    File shadedJar = Paths.get(args[0]).toFile();
    if (!shadedJar.isFile()) {
      throw new AssertionError("Relocated SDK JAR does not exist: " + shadedJar);
    }

    URL jarUrl = shadedJar.toURI().toURL();
    try (URLClassLoader relocatedLoader =
        new URLClassLoader(new URL[] {jarUrl}, RelocatedSdkTestRunner.class.getClassLoader())) {
      Class<?> nativeLoader =
          Class.forName(RELOCATED_PACKAGE + ".NativeLoader", true, relocatedLoader);
      nativeLoader.getMethod("ensureLoaded").invoke(null);
      assertPackagePropertyCleared();

      verifyRegisteredMethods(relocatedLoader);
      verifyRelocatedErrorTypes(relocatedLoader);
      buildSdk(relocatedLoader);
    }

    buildSdk();
    System.out.println("Relocated SDK shading checks passed");
  }

  private static void assertPackagePropertyCleared() {
    boolean leaked =
        System.getProperties().stringPropertyNames().stream()
            .anyMatch(name -> name.startsWith("zerobus.jni.package."));
    if (leaked) {
      throw new AssertionError("JNI package property was not cleared after native loading");
    }
  }

  private static void verifyRegisteredMethods(ClassLoader classLoader) throws Exception {
    Class<?> helper = Class.forName(RELOCATED_PACKAGE + ".NativeTestHelper", true, classLoader);
    String[] registered = (String[]) helper.getMethod("nativeTestRegisteredMethods").invoke(null);
    Set<String> expected = NativeRegistrationTest.nativeMethods(RELOCATED_PACKAGE, classLoader);
    Set<String> actual = new TreeSet<>(Arrays.asList(registered));
    if (!expected.equals(actual)) {
      throw new AssertionError(
          "Relocated native registration mismatch. Missing: "
              + difference(expected, actual)
              + "; unexpected: "
              + difference(actual, expected));
    }
  }

  private static void verifyRelocatedErrorTypes(ClassLoader classLoader) throws Exception {
    Class<?> helper = Class.forName(RELOCATED_PACKAGE + ".NativeTestHelper", true, classLoader);
    Class<?> zerobusException =
        Class.forName(RELOCATED_PACKAGE + ".ZerobusException", false, classLoader);
    Class<?> nonRetriableException =
        Class.forName(RELOCATED_PACKAGE + ".NonRetriableException", false, classLoader);
    try {
      helper.getMethod("nativeTestPanic").invoke(null);
      throw new AssertionError("Expected native panic to throw a relocated exception");
    } catch (InvocationTargetException error) {
      Throwable cause = error.getCause();
      if (!nonRetriableException.isInstance(cause) || !zerobusException.isInstance(cause)) {
        throw new AssertionError("Native error used the wrong exception classes", cause);
      }
    }
  }

  private static void buildSdk() throws Exception {
    try (ZerobusSdk ignored = ZerobusSdk.builder().serverEndpoint(SERVER_ENDPOINT).build()) {
      // SDK construction crosses JNI and exercises the registered builder entry point.
    }
  }

  private static void buildSdk(ClassLoader classLoader) throws Exception {
    Class<?> sdkClass = Class.forName(RELOCATED_PACKAGE + ".ZerobusSdk", true, classLoader);
    Object builder = sdkClass.getMethod("builder").invoke(null);
    Class<?> builderClass =
        Class.forName(RELOCATED_PACKAGE + ".ZerobusSdkBuilder", true, classLoader);
    builder =
        builderClass.getMethod("serverEndpoint", String.class).invoke(builder, SERVER_ENDPOINT);
    Object sdk = builderClass.getMethod("build").invoke(builder);
    try {
      sdkClass.getMethod("close").invoke(sdk);
    } catch (InvocationTargetException error) {
      throw new AssertionError("Closing the relocated SDK failed", error.getCause());
    }
  }

  private static Set<String> difference(Set<String> left, Set<String> right) {
    Set<String> result = new TreeSet<>(left);
    result.removeAll(right);
    return result;
  }
}
