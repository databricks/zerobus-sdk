package com.databricks.zerobus.examples.json;

import com.databricks.zerobus.*;

/**
 * JSON persistent stream example.
 *
 * <p>Creates a persistent (Eos) stream or resumes an existing one.
 *
 * <p>On the first run, leave {@code ZEROBUS_PERSISTENT_STREAM_ID} unset. The server creates a
 * durable stream, and this example prints its stream ID. Save that ID. On a later run, set
 * {@code ZEROBUS_PERSISTENT_STREAM_ID} to the saved ID to resume the same stream from the last
 * offset that the server committed.
 *
 * <p>To start a new stream at an offset other than 0, set {@code ZEROBUS_OFFSET_ID_SEED} on the
 * first run. The seed applies only to the create. Keep the variable set on later runs as well: the
 * example uses it to find where its records end, so it must match the seed the stream was created
 * with.
 *
 * <p>Persistent streams support JSON and protobuf records. Authentication uses OAuth or a custom
 * headers provider. The API is in development because the persistent stream API in the Rust core
 * is in development.
 *
 * <p>Run with: {@code java -cp <classpath> com.databricks.zerobus.examples.json.PersistentStreamExample}
 */
public class PersistentStreamExample {

    private static final int NUM_RECORDS = 100;

    public static void main(String[] args) throws Exception {
        String serverEndpoint = System.getenv("ZEROBUS_SERVER_ENDPOINT");
        String workspaceUrl = System.getenv("DATABRICKS_WORKSPACE_URL");
        String tableName = System.getenv("ZEROBUS_TABLE_NAME");
        String clientId = System.getenv("DATABRICKS_CLIENT_ID");
        String clientSecret = System.getenv("DATABRICKS_CLIENT_SECRET");
        String savedStreamId = System.getenv("ZEROBUS_PERSISTENT_STREAM_ID");
        String offsetIdSeedValue = System.getenv("ZEROBUS_OFFSET_ID_SEED");

        if (serverEndpoint == null || workspaceUrl == null || tableName == null
                || clientId == null || clientSecret == null) {
            System.err.println("Error: Required environment variables not set.");
            System.err.println("Set: ZEROBUS_SERVER_ENDPOINT, DATABRICKS_WORKSPACE_URL, ZEROBUS_TABLE_NAME,");
            System.err.println("     DATABRICKS_CLIENT_ID, DATABRICKS_CLIENT_SECRET");
            System.err.println("Optional: ZEROBUS_PERSISTENT_STREAM_ID (resume this stream)");
            System.err.println("Optional: ZEROBUS_OFFSET_ID_SEED (first offset of a new stream)");
            System.exit(1);
        }

        boolean hasSeed = offsetIdSeedValue != null && !offsetIdSeedValue.isEmpty();
        long firstOffset = hasSeed ? Long.parseLong(offsetIdSeedValue) : 0L;

        System.out.println("=== JSON Persistent Stream Example ===\n");

        try (ZerobusSdk sdk = new ZerobusSdk(serverEndpoint, workspaceUrl)) {
            PersistentStreamBuilder base = sdk.persistentStreamBuilder()
                    .table(tableName)
                    .oauth(clientId, clientSecret);

            // Closing ends this connection only. The persistent stream stays available to resume.
            try (ZerobusPersistentJsonStream stream =
                    createOrResume(base, savedStreamId, hasSeed ? firstOffset : null)) {
                // Record i is the one with offset i, numbered from the seed. The records up to the
                // committed offset are already in the table: send only the rest. An empty
                // watermark means the SDK numbers from 0, so a seed above 0 cannot be honored.
                long next = stream.getResumeWatermark().map(w -> w + 1).orElse(0L);
                if (next < firstOffset) {
                    throw new IllegalStateException("stream starts at offset " + next
                            + ", before ZEROBUS_OFFSET_ID_SEED " + firstOffset);
                }
                long end = firstOffset + NUM_RECORDS;

                // Queue the records, then flush once to confirm them.
                for (long i = next; i < end; i++) {
                    String json = String.format(
                        "{\"device_name\": \"sensor-%d\", \"temp\": %d, \"humidity\": %d}",
                        i, 20 + i % 10, 50 + i % 20
                    );
                    stream.ingestRecordOffset(json);
                }
                stream.flush();
                System.out.println(Math.max(0, end - next)
                        + " records queued and flushed. All of them are durable.");
            }
        }
    }

    /**
     * Resumes the saved stream when an ID is set. Otherwise creates a new stream, starting at
     * {@code offsetIdSeed} when it is not null.
     */
    private static ZerobusPersistentJsonStream createOrResume(
            PersistentStreamBuilder base, String savedStreamId, Long offsetIdSeed) {
        if (savedStreamId != null && !savedStreamId.isEmpty()) {
            // Use the same table and record format that the stream was created with.
            ZerobusPersistentJsonStream stream = base.json().resume(savedStreamId).join();
            System.out.println("Resumed persistent stream " + stream.getStreamId()
                    + ". Committed offset at resume: "
                    + stream.getResumeWatermark().map(String::valueOf).orElse("none"));
            return stream;
        }
        if (offsetIdSeed != null) {
            base.offsetIdSeed(offsetIdSeed);
        }
        ZerobusPersistentJsonStream stream = base.json().build().join();
        System.out.println("Created persistent stream " + stream.getStreamId()
                + ". Save this ID to resume later.");
        return stream;
    }
}
