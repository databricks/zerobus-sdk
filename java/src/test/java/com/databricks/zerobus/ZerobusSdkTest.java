package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link ZerobusSdk} construction. Construction only parses the endpoints, so dummy
 * URLs suffice; runs against the staged JNI library in CI and skips on bare local runs.
 */
public class ZerobusSdkTest {

  private static final String SERVER_ENDPOINT =
      "https://1234567890.zerobus.us-west-2.cloud.databricks.com";
  private static final String UNITY_CATALOG_ENDPOINT =
      "https://test-workspace.cloud.databricks.com";

  /**
   * Skips the test unless the native library is loadable (needed to construct {@link ZerobusSdk}).
   */
  private static void assumeNativeLibrary() {
    boolean available;
    try {
      NativeLoader.ensureLoaded();
      available = true;
    } catch (UnsatisfiedLinkError | ExceptionInInitializerError e) {
      available = false;
    }
    assumeTrue(available, "Native library required to construct ZerobusSdk");
  }

  @Test
  void forTestingNoTlsCreatesOrReportsMissingTestingFeature() {
    assumeNativeLibrary();
    try (ZerobusSdk sdk = ZerobusSdk.forTestingNoTls("http://127.0.0.1:1")) {
      assertNotNull(sdk);
    } catch (ZerobusException e) {
      assertTrue(e.getMessage().contains("built without the `testing` feature"));
    }
  }

  @Test
  void constructsWithoutApplicationName() {
    assumeNativeLibrary();
    try (ZerobusSdk sdk = new ZerobusSdk(SERVER_ENDPOINT, UNITY_CATALOG_ENDPOINT)) {
      assertNotNull(sdk);
    }
  }

  @Test
  void constructsWithNullApplicationName() {
    assumeNativeLibrary();
    try (ZerobusSdk sdk = new ZerobusSdk(SERVER_ENDPOINT, UNITY_CATALOG_ENDPOINT, null)) {
      assertNotNull(sdk);
    }
  }

  @Test
  void constructsWithApplicationName() {
    assumeNativeLibrary();
    try (ZerobusSdk sdk = new ZerobusSdk(SERVER_ENDPOINT, UNITY_CATALOG_ENDPOINT, "my-app/1.0")) {
      // The native SDK sends this value as the user-agent of its gRPC channels.
      String userAgent = NativeTestHelper.nativeTestSdkUserAgent(sdk);
      assertTrue(userAgent.matches("zerobus-sdk-java/\\S+ my-app/1\\.0"), userAgent);
    }
  }

  @Test
  void builderPutsProducerIdBeforeApplicationNameInUserAgent() {
    assumeNativeLibrary();
    try (ZerobusSdk sdk =
        ZerobusSdk.builder()
            .serverEndpoint(SERVER_ENDPOINT)
            .unityCatalogEndpoint(UNITY_CATALOG_ENDPOINT)
            .applicationName("my-app/1.0")
            .producerId("orders-writer")
            .build()) {
      String userAgent = NativeTestHelper.nativeTestSdkUserAgent(sdk);
      assertTrue(
          userAgent.matches("zerobus-sdk-java/\\S+ producer/orders-writer my-app/1\\.0"),
          userAgent);
    }
  }

  @Test
  void constructsWithSharedConnectionMode() {
    assumeNativeLibrary();
    try (ZerobusSdk sdk =
        new ZerobusSdk(SERVER_ENDPOINT, UNITY_CATALOG_ENDPOINT, "my-app/1.0", false)) {
      assertNotNull(sdk);
    }
  }

  @Test
  void preservesNativeCreationSignatures() throws Exception {
    assertNotNull(
        ZerobusSdk.class.getDeclaredMethod(
            "nativeCreate", String.class, String.class, String.class));
    assertNotNull(
        ZerobusSdk.class.getDeclaredMethod(
            "nativeCreateWithConnectionPerStream",
            String.class,
            String.class,
            String.class,
            boolean.class));
    assertNotNull(
        ZerobusSdk.class.getDeclaredMethod(
            "nativeCreateStream",
            long.class,
            String.class,
            byte[].class,
            String.class,
            String.class,
            String.class,
            Object.class,
            int.class));
    assertNotNull(
        ZerobusSdk.class.getDeclaredMethod(
            "nativeCreateStreamWithHeadersProvider",
            long.class,
            String.class,
            byte[].class,
            String.class,
            String.class,
            String.class,
            HeadersProvider.class,
            Object.class,
            int.class));
    assertNotNull(
        ZerobusSdk.class.getDeclaredMethod(
            "nativeCreateArrowStream",
            long.class,
            String.class,
            byte[].class,
            String.class,
            String.class,
            Object.class));
  }
}
