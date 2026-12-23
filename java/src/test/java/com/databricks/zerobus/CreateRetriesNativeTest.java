package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Through JNI, {@code createRetries} decides how often a refused first open is attempted.
 *
 * <p>The SDK talks to a cleartext HTTP/2 endpoint on loopback. {@link UnavailableServer} answers
 * every client-opened stream with a gRPC {@code UNAVAILABLE} status and counts those streams. Each
 * open attempt is one such stream (the Zerobus stream RPC for JSON and proto, the Arrow Flight
 * {@code DoPut} for Arrow), so the count is taken per request. It does not depend on how many TCP
 * connections carried the requests. Each case also checks that the error Java received is that
 * server status, which shows the request path was exercised and not a connection failure.
 * Authentication uses a fixed headers provider, so no token endpoint is involved. Requires the
 * native library.
 */
class CreateRetriesNativeTest {

  private static final String TABLE = "catalog.schema.table";
  private static final String SERVER_MESSAGE = "create-retries-test-unavailable";
  // Every case sets recoveryBackoffMs(0), so the retries are immediate. The count only needs to
  // make a real retry loop.
  private static final int RECOVERY_RETRIES = 4;

  private UnavailableServer server;
  private ZerobusSdk sdk;

  @BeforeEach
  void setUp() throws Exception {
    assumeTrue(NativeLoader.isLoaded(), "Native library not available");
    server = new UnavailableServer();
    sdk = new ZerobusSdk("http://127.0.0.1:" + server.port(), "http://127.0.0.1:1");
  }

  @AfterEach
  void tearDown() throws Exception {
    if (sdk != null) {
      sdk.close();
      sdk = null;
    }
    if (server != null) {
      server.close();
      server = null;
    }
  }

  // ---- gRPC (JSON stream) -------------------------------------------------------------------

  @Test
  void jsonUnsetWithRecoveryOnUsesRecoveryRetries() throws Exception {
    CompletableFuture<ZerobusJsonStream> open =
        sdk.streamBuilder()
            .table(TABLE)
            .headersProvider(headers())
            .recoveryRetries(RECOVERY_RETRIES)
            .recoveryBackoffMs(0)
            .json()
            .build();

    assertRefusedAfterRequests(open, RECOVERY_RETRIES + 1, "unset createRetries, recovery on");
  }

  @Test
  void jsonCreateRetriesZeroMakesOneAttemptWithRecoveryOn() throws Exception {
    CompletableFuture<ZerobusJsonStream> open =
        sdk.streamBuilder()
            .table(TABLE)
            .headersProvider(headers())
            .recoveryRetries(RECOVERY_RETRIES)
            .recoveryBackoffMs(0)
            .createRetries(0)
            .json()
            .build();

    assertRefusedAfterRequests(open, 1, "createRetries(0), recovery on");
  }

  @Test
  void producerIdSdkStillForwardsCreateRetries() throws Exception {
    try (ZerobusSdk producerSdk =
        ZerobusSdk.builder()
            .serverEndpoint("http://127.0.0.1:" + server.port())
            .producerId("retry-test")
            .build()) {
      CompletableFuture<ZerobusJsonStream> open =
          producerSdk
              .streamBuilder()
              .table(TABLE)
              .headersProvider(headers())
              .recoveryRetries(RECOVERY_RETRIES)
              .recoveryBackoffMs(0)
              .createRetries(2)
              .json()
              .build();
      assertRefusedAfterRequests(open, 3, "producer ID with createRetries(2)");
    }
  }

  @Test
  void jsonCreateRetriesNReplacesRecoveryRetriesWithRecoveryOn() throws Exception {
    CompletableFuture<ZerobusJsonStream> open =
        sdk.streamBuilder()
            .table(TABLE)
            .headersProvider(headers())
            .recoveryRetries(RECOVERY_RETRIES)
            .recoveryBackoffMs(0)
            .createRetries(2)
            .json()
            .build();

    assertRefusedAfterRequests(open, 3, "createRetries(2), recovery on, recoveryRetries(4)");
  }

  @Test
  void jsonCreateRetriesNWithRecoveryOffRetriesTheFirstOpen() throws Exception {
    CompletableFuture<ZerobusJsonStream> open =
        sdk.streamBuilder()
            .table(TABLE)
            .headersProvider(headers())
            .recovery(false)
            .recoveryRetries(RECOVERY_RETRIES)
            .recoveryBackoffMs(0)
            .createRetries(2)
            .json()
            .build();

    assertRefusedAfterRequests(open, 3, "createRetries(2), recovery off");
  }

  @Test
  void jsonRecoveryOffUnsetMakesOneAttempt() throws Exception {
    CompletableFuture<ZerobusJsonStream> open =
        sdk.streamBuilder()
            .table(TABLE)
            .headersProvider(headers())
            .recovery(false)
            .recoveryRetries(RECOVERY_RETRIES)
            .recoveryBackoffMs(0)
            .json()
            .build();

    assertRefusedAfterRequests(open, 1, "recovery off, createRetries unset");
  }

  // ---- gRPC (proto stream) ------------------------------------------------------------------

  @Test
  void protoCreateRetriesZeroMakesOneAttemptWithRecoveryOn() throws Exception {
    CompletableFuture<ZerobusProtoStream> open =
        baseBuilder()
            .recoveryRetries(RECOVERY_RETRIES)
            .recoveryBackoffMs(0)
            .createRetries(0)
            .compiledProto(DescriptorProto.newBuilder().setName("Rec").build())
            .build();

    assertRefusedAfterRequests(open, 1, "proto createRetries(0), recovery on");
  }

  // ---- Persistent streams (in development) --------------------------------------------------

  @Test
  void persistentBuildUnsetWithRecoveryOnUsesRecoveryRetries() throws Exception {
    CompletableFuture<ZerobusPersistentJsonStream> open =
        persistentBuilder().recoveryRetries(RECOVERY_RETRIES).recoveryBackoffMs(0).json().build();

    assertRefusedAfterRequests(
        open, RECOVERY_RETRIES + 1, "persistent build, unset createRetries, recovery on");
  }

  @Test
  void persistentBuildCreateRetriesZeroMakesOneAttemptWithRecoveryOn() throws Exception {
    CompletableFuture<ZerobusPersistentJsonStream> open =
        persistentBuilder()
            .recoveryRetries(RECOVERY_RETRIES)
            .recoveryBackoffMs(0)
            .createRetries(0)
            .json()
            .build();

    assertRefusedAfterRequests(open, 1, "persistent build, createRetries(0), recovery on");
  }

  @Test
  void persistentBuildCreateRetriesNWithRecoveryOffRetriesTheFirstOpen() throws Exception {
    CompletableFuture<ZerobusPersistentJsonStream> open =
        persistentBuilder()
            .recovery(false)
            .recoveryRetries(RECOVERY_RETRIES)
            .recoveryBackoffMs(0)
            .createRetries(2)
            .json()
            .build();

    assertRefusedAfterRequests(open, 3, "persistent build, createRetries(2), recovery off");
  }

  @Test
  void persistentSeededBuildStillForwardsCreateRetries() throws Exception {
    CompletableFuture<ZerobusPersistentJsonStream> open =
        persistentBuilder()
            .recovery(false)
            .recoveryBackoffMs(0)
            .offsetIdSeed(5)
            .createRetries(2)
            .json()
            .build();

    assertRefusedAfterRequests(open, 3, "seeded persistent build, createRetries(2), recovery off");
  }

  @Test
  void persistentBuildRecoveryOffUnsetMakesOneAttempt() throws Exception {
    CompletableFuture<ZerobusPersistentJsonStream> open =
        persistentBuilder()
            .recovery(false)
            .recoveryRetries(RECOVERY_RETRIES)
            .recoveryBackoffMs(0)
            .json()
            .build();

    assertRefusedAfterRequests(open, 1, "persistent build, recovery off, createRetries unset");
  }

  @Test
  void persistentResumeCreateRetriesNReplacesRecoveryRetriesWithRecoveryOn() throws Exception {
    CompletableFuture<ZerobusPersistentJsonStream> open =
        persistentBuilder()
            .recoveryRetries(RECOVERY_RETRIES)
            .recoveryBackoffMs(0)
            .createRetries(2)
            .json()
            .resume("stream-id");

    assertRefusedAfterRequests(
        open, 3, "persistent resume, createRetries(2), recovery on, recoveryRetries(4)");
  }

  @Test
  void persistentResumeCreateRetriesNWithRecoveryOffRetriesTheFirstOpen() throws Exception {
    CompletableFuture<ZerobusPersistentJsonStream> open =
        persistentBuilder()
            .recovery(false)
            .recoveryRetries(RECOVERY_RETRIES)
            .recoveryBackoffMs(0)
            .createRetries(2)
            .json()
            .resume("stream-id");

    assertRefusedAfterRequests(open, 3, "persistent resume, createRetries(2), recovery off");
  }

  @Test
  void persistentResumeCreateRetriesZeroMakesOneAttemptWithRecoveryOn() throws Exception {
    CompletableFuture<ZerobusPersistentProtoStream> open =
        persistentBuilder()
            .recoveryRetries(RECOVERY_RETRIES)
            .recoveryBackoffMs(0)
            .createRetries(0)
            .compiledProto(DescriptorProto.newBuilder().setName("Rec").build())
            .resume("stream-id");

    assertRefusedAfterRequests(open, 1, "persistent proto resume, createRetries(0), recovery on");
  }

  // ---- Reconnects of an open stream ----------------------------------------------------------

  @Test
  void reconnectsFollowRecoveryRetriesNotCreateRetriesZero() throws Exception {
    server.openFirstStreamThenDropIt();
    ZerobusJsonStream stream =
        baseBuilder()
            .recoveryRetries(2)
            .recoveryBackoffMs(0)
            .createRetries(0)
            .json()
            .build()
            .get(60, TimeUnit.SECONDS);

    awaitStreamLost(stream);

    // One successful open, then the first reconnect attempt and its two retries.
    assertEquals(1 + 3, server.requests(), "open + reconnect attempts with createRetries(0)");
  }

  @Test
  void reconnectsFollowRecoveryRetriesNotLargerCreateRetries() throws Exception {
    server.openFirstStreamThenDropIt();
    ZerobusJsonStream stream =
        baseBuilder()
            .recoveryRetries(2)
            .recoveryBackoffMs(0)
            .createRetries(7)
            .json()
            .build()
            .get(60, TimeUnit.SECONDS);

    awaitStreamLost(stream);

    assertEquals(1 + 3, server.requests(), "open + reconnect attempts with createRetries(7)");
  }

  /** Waits until the stream has given up: a flush of an unacknowledged record then fails. */
  private static void awaitStreamLost(ZerobusJsonStream stream) {
    assertThrows(
        ZerobusException.class,
        () -> {
          stream.ingestRecordOffset("{\"id\":1}");
          stream.flush();
        });
  }

  // ---- Personal access token (Private Preview) ----------------------------------------------

  @Test
  void patUnsetWithRecoveryOnUsesRecoveryRetries() throws Exception {
    CompletableFuture<ZerobusJsonStream> open =
        patBuilder().recoveryRetries(RECOVERY_RETRIES).recoveryBackoffMs(0).json().build();

    assertRefusedAfterRequests(open, RECOVERY_RETRIES + 1, "pat unset createRetries, recovery on");
  }

  @Test
  void patCreateRetriesZeroMakesOneAttemptWithRecoveryOn() throws Exception {
    CompletableFuture<ZerobusJsonStream> open =
        patBuilder()
            .recoveryRetries(RECOVERY_RETRIES)
            .recoveryBackoffMs(0)
            .createRetries(0)
            .json()
            .build();

    assertRefusedAfterRequests(open, 1, "pat createRetries(0), recovery on");
  }

  @Test
  void patCreateRetriesNWithRecoveryOffRetriesTheFirstOpen() throws Exception {
    CompletableFuture<ZerobusJsonStream> open =
        patBuilder()
            .recovery(false)
            .recoveryRetries(RECOVERY_RETRIES)
            .recoveryBackoffMs(0)
            .createRetries(2)
            .json()
            .build();

    assertRefusedAfterRequests(open, 3, "pat createRetries(2), recovery off");
  }

  @Test
  void patRecoveryOffUnsetMakesOneAttempt() throws Exception {
    CompletableFuture<ZerobusJsonStream> open =
        patBuilder()
            .recovery(false)
            .recoveryRetries(RECOVERY_RETRIES)
            .recoveryBackoffMs(0)
            .json()
            .build();

    assertRefusedAfterRequests(open, 1, "pat recovery off, createRetries unset");
  }

  // ---- Arrow Flight -------------------------------------------------------------------------

  @Test
  void arrowUnsetWithRecoveryOnUsesRecoveryRetries() throws Exception {
    CompletableFuture<ZerobusArrowStream> open =
        baseBuilder()
            .recoveryRetries(RECOVERY_RETRIES)
            .recoveryBackoffMs(0)
            .arrow(arrowSchema())
            .build();

    assertRefusedAfterRequests(open, RECOVERY_RETRIES + 1, "arrow unset, recovery on");
  }

  @Test
  void arrowCreateRetriesZeroMakesOneAttemptWithRecoveryOn() throws Exception {
    CompletableFuture<ZerobusArrowStream> open =
        baseBuilder()
            .recoveryRetries(RECOVERY_RETRIES)
            .recoveryBackoffMs(0)
            .createRetries(0)
            .arrow(arrowSchema())
            .build();

    assertRefusedAfterRequests(open, 1, "arrow createRetries(0), recovery on");
  }

  @Test
  void arrowCreateRetriesNReplacesRecoveryRetriesWithRecoveryOn() throws Exception {
    CompletableFuture<ZerobusArrowStream> open =
        baseBuilder()
            .recoveryRetries(RECOVERY_RETRIES)
            .recoveryBackoffMs(0)
            .createRetries(2)
            .arrow(arrowSchema())
            .build();

    assertRefusedAfterRequests(open, 3, "arrow createRetries(2), recovery on, recoveryRetries(4)");
  }

  @Test
  void arrowCreateRetriesNWithRecoveryOffRetriesTheFirstOpen() throws Exception {
    CompletableFuture<ZerobusArrowStream> open =
        baseBuilder()
            .recovery(false)
            .recoveryRetries(RECOVERY_RETRIES)
            .recoveryBackoffMs(0)
            .createRetries(2)
            .arrow(arrowSchema())
            .build();

    assertRefusedAfterRequests(open, 3, "arrow createRetries(2), recovery off");
  }

  @Test
  void arrowRecoveryOffUnsetMakesOneAttempt() throws Exception {
    CompletableFuture<ZerobusArrowStream> open =
        baseBuilder()
            .recovery(false)
            .recoveryRetries(RECOVERY_RETRIES)
            .recoveryBackoffMs(0)
            .arrow(arrowSchema())
            .build();

    assertRefusedAfterRequests(open, 1, "arrow recovery off, createRetries unset");
  }

  // ---- helpers ------------------------------------------------------------------------------

  private static HeadersProvider headers() {
    return () -> Collections.singletonMap("authorization", "Bearer test");
  }

  private StreamBuilder baseBuilder() {
    return sdk.streamBuilder().table(TABLE).headersProvider(headers());
  }

  private StreamBuilder patBuilder() {
    return sdk.streamBuilder().table(TABLE).personalAccessToken("dapi-create-retries-test");
  }

  private PersistentStreamBuilder persistentBuilder() {
    return sdk.persistentStreamBuilder().table(TABLE).headersProvider(headers());
  }

  private static Schema arrowSchema() {
    return new Schema(
        Collections.singletonList(
            new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), null)));
  }

  /**
   * Waits for the open to fail, then checks the error is the server's UNAVAILABLE (a retryable
   * {@link ZerobusException}, not a {@link NonRetriableException}) and that exactly {@code
   * expectedRequests} stream-open requests reached the server.
   */
  private void assertRefusedAfterRequests(
      CompletableFuture<?> open, int expectedRequests, String label) throws Exception {
    ExecutionException ex =
        assertThrows(ExecutionException.class, () -> open.get(60, TimeUnit.SECONDS), label);
    Throwable cause = ex.getCause();
    assertNotNull(cause, label);
    assertEquals(
        ZerobusException.class,
        cause.getClass(),
        label + ": the server's UNAVAILABLE must surface as a retryable ZerobusException");
    assertTrue(
        cause.getMessage().contains(SERVER_MESSAGE),
        label + ": error must carry the server status, was: " + cause.getMessage());
    assertEquals(expectedRequests, server.requests(), label + ": open requests seen by server");
  }

  /**
   * A cleartext HTTP/2 listener (h2c with prior knowledge, which the SDK uses for a plaintext
   * endpoint). It answers every client-opened stream with a trailers-only gRPC response carrying
   * {@code grpc-status: 14} (UNAVAILABLE) and counts those streams. It sends no DATA and applies
   * only connection-level flow control, so each request costs the client one round trip.
   */
  private static final class UnavailableServer implements Closeable {

    private static final byte[] PREFACE =
        "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".getBytes(StandardCharsets.US_ASCII);
    private static final int TYPE_DATA = 0x0;
    private static final int TYPE_HEADERS = 0x1;
    private static final int TYPE_SETTINGS = 0x4;
    private static final int TYPE_PING = 0x6;
    private static final int TYPE_GOAWAY = 0x7;
    private static final int TYPE_WINDOW_UPDATE = 0x8;
    private static final int FLAG_ACK = 0x1;
    private static final int FLAG_END_STREAM = 0x1;
    private static final int FLAG_END_HEADERS = 0x4;
    private static final byte[] TRAILERS_ONLY_UNAVAILABLE = trailersOnlyUnavailable();
    private static final byte[] RESPONSE_HEADERS = responseHeaders();
    private static final byte[] DROP_TRAILERS = dropTrailers();
    // gRPC frame (not compressed, 6 bytes) holding EphemeralStreamResponse{create_stream_response
    // {stream_id: "s1"}}.
    private static final byte[] CREATE_STREAM_RESPONSE = {
      0, 0, 0, 0, 6, 0x0a, 0x04, 0x0a, 0x02, 's', '1'
    };

    private final ServerSocket listener;
    private final Thread acceptor;
    private final List<Socket> connections = new CopyOnWriteArrayList<>();
    private final List<Thread> handlers = new CopyOnWriteArrayList<>();
    private final AtomicInteger requests = new AtomicInteger();
    private volatile boolean openFirstThenDrop;

    UnavailableServer() throws IOException {
      // The SDK dials the literal 127.0.0.1, so bind that address rather than the loopback
      // default, which is ::1 when IPv6 is preferred.
      listener = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
      acceptor = new Thread(this::acceptLoop, "create-retries-h2-acceptor");
      acceptor.setDaemon(true);
      acceptor.start();
    }

    int port() {
      return listener.getLocalPort();
    }

    /**
     * Makes the next first request succeed: the server answers it with a create-stream response and
     * then ends the stream with UNAVAILABLE. Every later request is refused as before.
     */
    void openFirstStreamThenDropIt() {
      openFirstThenDrop = true;
    }

    /** Stream-open requests received so far, across all connections. */
    int requests() {
      return requests.get();
    }

    private void acceptLoop() {
      while (true) {
        Socket socket;
        try {
          socket = listener.accept();
        } catch (IOException closed) {
          return;
        }
        connections.add(socket);
        Thread handler = new Thread(() -> serve(socket), "create-retries-h2-connection");
        handler.setDaemon(true);
        handlers.add(handler);
        handler.start();
      }
    }

    private void serve(Socket socket) {
      try (Socket s = socket) {
        DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
        OutputStream out = s.getOutputStream();
        byte[] preface = new byte[PREFACE.length];
        in.readFully(preface);
        if (!Arrays.equals(preface, PREFACE)) {
          return;
        }
        writeFrame(out, TYPE_SETTINGS, 0, 0, new byte[0]);
        while (true) {
          byte[] header = new byte[9];
          in.readFully(header);
          int length = ((header[0] & 0xff) << 16) | ((header[1] & 0xff) << 8) | (header[2] & 0xff);
          int type = header[3] & 0xff;
          int flags = header[4] & 0xff;
          int streamId =
              ((header[5] & 0x7f) << 24)
                  | ((header[6] & 0xff) << 16)
                  | ((header[7] & 0xff) << 8)
                  | (header[8] & 0xff);
          byte[] payload = new byte[length];
          in.readFully(payload);
          switch (type) {
            case TYPE_SETTINGS:
              if ((flags & FLAG_ACK) == 0) {
                writeFrame(out, TYPE_SETTINGS, FLAG_ACK, 0, new byte[0]);
              }
              break;
            case TYPE_PING:
              if ((flags & FLAG_ACK) == 0) {
                writeFrame(out, TYPE_PING, FLAG_ACK, 0, payload);
              }
              break;
            case TYPE_HEADERS:
              // Client-initiated streams are odd. Count before answering, so the count is final
              // by the time the client sees the failure.
              if ((streamId & 1) == 1) {
                int seen = requests.incrementAndGet();
                if (seen == 1 && openFirstThenDrop) {
                  writeFrame(out, TYPE_HEADERS, FLAG_END_HEADERS, streamId, RESPONSE_HEADERS);
                  writeFrame(out, TYPE_DATA, 0, streamId, CREATE_STREAM_RESPONSE);
                  writeFrame(
                      out,
                      TYPE_HEADERS,
                      FLAG_END_STREAM | FLAG_END_HEADERS,
                      streamId,
                      DROP_TRAILERS);
                  break;
                }
                writeFrame(
                    out,
                    TYPE_HEADERS,
                    FLAG_END_STREAM | FLAG_END_HEADERS,
                    streamId,
                    TRAILERS_ONLY_UNAVAILABLE);
              }
              break;
            case TYPE_DATA:
              // Return connection-level credit for request bodies so the client never stalls.
              if (length > 0) {
                writeWindowUpdate(out, length);
              }
              break;
            case TYPE_GOAWAY:
              return;
            default:
              // SETTINGS ACK, WINDOW_UPDATE, RST_STREAM, PRIORITY and CONTINUATION need no reply.
              break;
          }
        }
      } catch (IOException closed) {
        // The client closed the connection, or close() did.
      }
    }

    @Override
    public void close() throws IOException {
      listener.close();
      joinQuietly(acceptor);
      for (Socket connection : connections) {
        connection.close();
      }
      for (Thread handler : handlers) {
        joinQuietly(handler);
      }
    }

    private static void joinQuietly(Thread thread) {
      try {
        thread.join(TimeUnit.SECONDS.toMillis(10));
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }

    private static void writeWindowUpdate(OutputStream out, int increment) throws IOException {
      byte[] payload = {
        (byte) ((increment >>> 24) & 0x7f),
        (byte) (increment >>> 16),
        (byte) (increment >>> 8),
        (byte) increment
      };
      writeFrame(out, TYPE_WINDOW_UPDATE, 0, 0, payload);
    }

    private static void writeFrame(
        OutputStream out, int type, int flags, int streamId, byte[] payload) throws IOException {
      int length = payload.length;
      byte[] frame = new byte[9 + length];
      frame[0] = (byte) (length >>> 16);
      frame[1] = (byte) (length >>> 8);
      frame[2] = (byte) length;
      frame[3] = (byte) type;
      frame[4] = (byte) flags;
      frame[5] = (byte) ((streamId >>> 24) & 0x7f);
      frame[6] = (byte) (streamId >>> 16);
      frame[7] = (byte) (streamId >>> 8);
      frame[8] = (byte) streamId;
      System.arraycopy(payload, 0, frame, 9, length);
      out.write(frame);
      out.flush();
    }

    /**
     * Header block for a trailers-only response: {@code :status: 200} (static index 8), {@code
     * content-type: application/grpc} (name index 31), {@code grpc-status: 14} and a {@code
     * grpc-message}. Every literal is written without indexing and without Huffman coding.
     */
    private static byte[] trailersOnlyUnavailable() {
      ByteArrayOutputStream block = new ByteArrayOutputStream();
      block.write(0x88);
      // Literal without indexing, name index 31: prefix 0x0f, then 31 - 15 = 16.
      block.write(0x0f);
      block.write(0x10);
      writeHpackString(block, "application/grpc");
      // Literal without indexing, new name.
      block.write(0x00);
      writeHpackString(block, "grpc-status");
      writeHpackString(block, "14");
      block.write(0x00);
      writeHpackString(block, "grpc-message");
      writeHpackString(block, SERVER_MESSAGE);
      return block.toByteArray();
    }

    /** Header block of a response that carries a message: {@code :status: 200} and the type. */
    private static byte[] responseHeaders() {
      ByteArrayOutputStream block = new ByteArrayOutputStream();
      block.write(0x88);
      block.write(0x0f);
      block.write(0x10);
      writeHpackString(block, "application/grpc");
      return block.toByteArray();
    }

    /** Trailers that end an opened stream with UNAVAILABLE. */
    private static byte[] dropTrailers() {
      ByteArrayOutputStream block = new ByteArrayOutputStream();
      block.write(0x00);
      writeHpackString(block, "grpc-status");
      writeHpackString(block, "14");
      block.write(0x00);
      writeHpackString(block, "grpc-message");
      writeHpackString(block, SERVER_MESSAGE);
      return block.toByteArray();
    }

    private static void writeHpackString(ByteArrayOutputStream block, String value) {
      byte[] bytes = value.getBytes(StandardCharsets.US_ASCII);
      // Lengths here are below 127, so the 7-bit prefix fits and the Huffman flag stays 0.
      block.write(bytes.length);
      block.write(bytes, 0, bytes.length);
    }
  }
}
