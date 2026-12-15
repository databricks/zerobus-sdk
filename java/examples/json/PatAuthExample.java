package com.databricks.zerobus.examples.json;

import com.databricks.zerobus.*;
import java.util.Locale;

/**
 * Simple example: personal access token (PAT) authentication (Private Preview). Optimized for
 * readability, not throughput.
 *
 * <p>Authenticates with a Databricks personal access token instead of OAuth client credentials. PAT
 * authentication for Zerobus requires server-side enablement. Create the PAT with the {@code
 * zerobus} API scope in the workspace that the Zerobus endpoint belongs to. The SDK sends it as a
 * bearer token and never refreshes it: once it expires or is revoked, creating or recovering a
 * stream fails with {@link NonRetriableException}. Arrow Flight streams do not support PAT
 * authentication yet.
 *
 * <p>Environment variables: {@code ZEROBUS_SERVER_ENDPOINT}, {@code DATABRICKS_WORKSPACE_URL},
 * {@code ZEROBUS_TABLE_NAME}, and {@code DATABRICKS_TOKEN}.
 *
 * <p>Run with: {@code java -cp <classpath> com.databricks.zerobus.examples.json.PatAuthExample}
 */
public class PatAuthExample {

    public static void main(String[] args) throws Exception {
        String serverEndpoint = requiredEnv("ZEROBUS_SERVER_ENDPOINT");
        // Required by the constructor; PAT authentication itself does not use it.
        String workspaceUrl = requiredEnv("DATABRICKS_WORKSPACE_URL");
        String tableName = requiredEnv("ZEROBUS_TABLE_NAME");
        String token = requiredEnv("DATABRICKS_TOKEN");

        System.out.println("=== JSON Personal Access Token Example ===\n");

        try (ZerobusSdk sdk = new ZerobusSdk(serverEndpoint, workspaceUrl);
                ZerobusJsonStream stream = sdk.streamBuilder()
                        .table(tableName)
                        .personalAccessToken(token)
                        .json()
                        .build()
                        .join()) {
            for (int i = 0; i < 100; i++) {
                // Locale.ROOT keeps the digits ASCII: the default locale may localize %d.
                String json = String.format(
                        Locale.ROOT,
                        "{\"device_name\": \"sensor-%d\", \"temp\": %d, \"humidity\": %d}",
                        i % 10, 20 + (i % 15), 50 + (i % 40));
                stream.ingestRecordOffset(json);
            }
            stream.flush();
            System.out.println("100 records queued and flushed");
        }
    }

    private static String requiredEnv(String name) {
        String value = System.getenv(name);
        if (value == null || value.isEmpty()) {
            System.err.println("Error: environment variable " + name + " is not set.");
            System.exit(1);
        }
        return value;
    }
}
