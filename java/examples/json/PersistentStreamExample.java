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

        if (serverEndpoint == null || workspaceUrl == null || tableName == null
                || clientId == null || clientSecret == null) {
            System.err.println("Error: Required environment variables not set.");
            System.err.println("Set: ZEROBUS_SERVER_ENDPOINT, DATABRICKS_WORKSPACE_URL, ZEROBUS_TABLE_NAME,");
            System.err.println("     DATABRICKS_CLIENT_ID, DATABRICKS_CLIENT_SECRET");
            System.err.println("Optional: ZEROBUS_PERSISTENT_STREAM_ID (resume this stream)");
            System.exit(1);
        }

        System.out.println("=== JSON Persistent Stream Example ===\n");

        try (ZerobusSdk sdk = new ZerobusSdk(serverEndpoint, workspaceUrl)) {
            PersistentStreamBuilder.PersistentJsonStreamBuilder builder = sdk.persistentStreamBuilder()
                    .table(tableName)
                    .oauth(clientId, clientSecret)
                    .json();

            // Closing ends this connection only. The persistent stream stays available to resume.
            try (ZerobusPersistentJsonStream stream = createOrResume(builder, savedStreamId)) {
                // Each ingestRecordOffset() call uses one offset, so record i has offset i. The
                // records up to the committed offset are already in the table: send only the rest.
                long next = stream.getResumeWatermark().map(w -> w + 1).orElse(0L);

                // Queue the records, then flush once to confirm them.
                for (long i = next; i < NUM_RECORDS; i++) {
                    String json = String.format(
                        "{\"device_name\": \"sensor-%d\", \"temp\": %d, \"humidity\": %d}",
                        i, 20 + i % 10, 50 + i % 20
                    );
                    stream.ingestRecordOffset(json);
                }
                stream.flush();
                System.out.println((NUM_RECORDS - next) + " records queued and flushed. All of them are durable.");
            }
        }
    }

    /** Resumes the saved stream when an ID is set; otherwise creates a new stream. */
    private static ZerobusPersistentJsonStream createOrResume(
            PersistentStreamBuilder.PersistentJsonStreamBuilder builder, String savedStreamId) {
        if (savedStreamId != null && !savedStreamId.isEmpty()) {
            // Use the same table and record format that the stream was created with.
            ZerobusPersistentJsonStream stream = builder.resume(savedStreamId).join();
            System.out.println("Resumed persistent stream " + stream.getStreamId()
                    + ". Committed offset at resume: "
                    + stream.getResumeWatermark().map(String::valueOf).orElse("none"));
            return stream;
        }
        ZerobusPersistentJsonStream stream = builder.build().join();
        System.out.println("Created persistent stream " + stream.getStreamId()
                + ". Save this ID to resume later.");
        return stream;
    }
}
