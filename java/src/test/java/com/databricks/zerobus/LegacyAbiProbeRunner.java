package com.databricks.zerobus;

import java.io.File;
import java.lang.reflect.InvocationTargetException;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

public final class LegacyAbiProbeRunner {
  public static void main(String[] args) throws Exception {
    List<URL> urls = new ArrayList<>();
    urls.add(new File(args[0]).toURI().toURL());
    for (String entry :
        System.getProperty("java.class.path").split(Pattern.quote(File.pathSeparator))) {
      urls.add(new File(entry).toURI().toURL());
    }
    try (URLClassLoader loader =
        new URLClassLoader(
            urls.toArray(new URL[0]), ClassLoader.getSystemClassLoader().getParent())) {
      Class<?> nativeLoader = loader.loadClass("com.databricks.zerobus.NativeLoader");
      if ("--broken-bridge".equals(args[1])) {
        if (!(Boolean) nativeLoader.getMethod("isLoaded").invoke(null)) {
          throw new AssertionError(
              "Bridge initialization failure prevented native loading",
              (Throwable) nativeLoader.getMethod("getLoadError").invoke(null));
        }
        nativeLoader.getMethod("ensureLoaded").invoke(null);
        Class<?> sdkClass = loader.loadClass("com.databricks.zerobus.ZerobusSdk");
        try (AutoCloseable sdk =
            (AutoCloseable)
                sdkClass
                    .getConstructor(String.class, String.class)
                    .newInstance("https://endpoint.example.com", "https://workspace.example.com")) {
          if (sdk == null) {
            throw new AssertionError("SDK creation returned null");
          }
        }
        return;
      }
      try {
        nativeLoader.getMethod("load", String.class).invoke(null, args[1]);
        throw new AssertionError("old ABI unexpectedly accepted the library");
      } catch (InvocationTargetException failure) {
        Throwable cause = failure.getCause();
        if (!(cause instanceof UnsatisfiedLinkError)
            || !cause.getMessage().contains("ABI 7, expected 6")) {
          throw new AssertionError("old ABI check did not receive a mismatch", cause);
        }
      }
    }
  }
}
