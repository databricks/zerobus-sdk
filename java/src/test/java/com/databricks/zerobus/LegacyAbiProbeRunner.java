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
            urls.toArray(new URL[0]), ClassLoader.getSystemClassLoader().getParent()) {
          @Override
          protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (name.equals("com.databricks.zerobus.NativeLogBridge")) {
              throw new ClassNotFoundException(name);
            }
            return super.loadClass(name, resolve);
          }
        }) {
      Class<?> legacyLoader = loader.loadClass("com.databricks.zerobus.NativeLoader");
      try {
        legacyLoader.getMethod("load", String.class).invoke(null, args[1]);
        throw new AssertionError("old ABI unexpectedly accepted the library");
      } catch (InvocationTargetException failure) {
        Throwable cause = failure.getCause();
        if (!(cause instanceof UnsatisfiedLinkError)
            || !cause.getMessage().contains("ABI 4, expected 3")) {
          throw new AssertionError("old ABI check did not receive a mismatch", cause);
        }
      }
    }
  }
}
