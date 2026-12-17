package com.databricks.zerobus;

/** Verifies the regular SDK JAR can start without optional Arrow and Avro dependencies. */
public final class RegularJarSmokeRunner {

  private static final String SERVER_ENDPOINT = "https://endpoint.example.com";

  private RegularJarSmokeRunner() {}

  public static void main(String[] args) throws Exception {
    assertClassUnavailable("org.apache.arrow.vector.types.pojo.Schema");
    assertClassUnavailable("org.apache.avro.Schema");

    try (ZerobusSdk sdk = ZerobusSdk.builder().serverEndpoint(SERVER_ENDPOINT).build()) {
      if (sdk == null) {
        throw new AssertionError("The SDK builder returned null");
      }
    }
    System.out.println("Regular SDK JAR loaded and built without Arrow or Avro");
  }

  private static void assertClassUnavailable(String className) throws ClassNotFoundException {
    try {
      Class.forName(className, false, ClassLoader.getSystemClassLoader());
      throw new AssertionError(className + " unexpectedly present on the smoke-test classpath");
    } catch (ClassNotFoundException expected) {
      // The regular-JAR smoke test intentionally omits optional dependencies.
    }
  }
}
