package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.File;
import java.lang.invoke.MethodType;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.net.JarURLConnection;
import java.net.URL;
import java.util.Arrays;
import java.util.Enumeration;
import java.util.Set;
import java.util.TreeSet;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import org.junit.jupiter.api.Test;

class NativeRegistrationTest {

  @Test
  void everyJavaNativeMethodIsRegistered() throws Exception {
    assumeTrue(NativeLoader.isLoaded(), "Native library not available, skipping test");

    Set<String> expected =
        nativeMethods("com.databricks.zerobus", NativeRegistrationTest.class.getClassLoader());
    String[] registered = NativeTestHelper.nativeTestRegisteredMethods();
    assertNotNull(registered, "Native method registry returned null");
    assertEquals(expected, new TreeSet<>(Arrays.asList(registered)));
  }

  static Set<String> nativeMethods(String packageName, ClassLoader classLoader) throws Exception {
    Set<String> classNames = new TreeSet<>();
    String packagePath = packageName.replace('.', '/');
    Enumeration<URL> resources = classLoader.getResources(packagePath);
    while (resources.hasMoreElements()) {
      collectClasses(resources.nextElement(), packageName, packagePath, classNames);
    }

    Set<String> methods = new TreeSet<>();
    for (String className : classNames) {
      Class<?> type = Class.forName(className, false, classLoader);
      for (Method method : type.getDeclaredMethods()) {
        if (Modifier.isNative(method.getModifiers())) {
          String descriptor =
              MethodType.methodType(method.getReturnType(), method.getParameterTypes())
                  .toMethodDescriptorString();
          methods.add(
              type.getName().replace('.', '/')
                  + "#"
                  + method.getName()
                  + descriptor
                  + "|static="
                  + Modifier.isStatic(method.getModifiers()));
        }
      }
    }
    return methods;
  }

  private static void collectClasses(
      URL resource, String packageName, String packagePath, Set<String> classNames)
      throws Exception {
    if ("file".equals(resource.getProtocol())) {
      collectDirectory(new File(resource.toURI()), packageName, classNames);
    } else if ("jar".equals(resource.getProtocol())) {
      JarURLConnection connection = (JarURLConnection) resource.openConnection();
      JarFile jar = connection.getJarFile();
      String prefix = connection.getEntryName();
      if (prefix == null) {
        prefix = packagePath;
      }
      if (!prefix.endsWith("/")) {
        prefix += "/";
      }
      Enumeration<JarEntry> entries = jar.entries();
      while (entries.hasMoreElements()) {
        String entryName = entries.nextElement().getName();
        if (entryName.startsWith(prefix) && entryName.endsWith(".class")) {
          addClassName(entryName, classNames);
        }
      }
    }
  }

  private static void collectDirectory(File directory, String packageName, Set<String> classNames) {
    File[] entries = directory.listFiles();
    if (entries == null) {
      return;
    }
    for (File entry : entries) {
      if (entry.isDirectory()) {
        collectDirectory(entry, packageName + "." + entry.getName(), classNames);
      } else if (entry.getName().endsWith(".class")) {
        addClassName(packageName.replace('.', '/') + "/" + entry.getName(), classNames);
      }
    }
  }

  private static void addClassName(String entryName, Set<String> classNames) {
    if (entryName.endsWith("/package-info.class") || entryName.endsWith("/module-info.class")) {
      return;
    }
    classNames.add(
        entryName.substring(0, entryName.length() - ".class".length()).replace('/', '.'));
  }
}
