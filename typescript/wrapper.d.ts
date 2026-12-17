/* tslint:disable */
/* eslint-disable */

// Public type surface. Re-exports the native binding's types; the two wrapped classes extend
// the native ones, so Arrow typings are inherited (and absent in builds without Arrow).

export * from './index'

import {
  ZerobusSdk as NativeZerobusSdk,
  ZerobusStream as NativeZerobusStream,
  TableProperties,
  StreamConfigurationOptions,
  JsHeadersProvider,
} from './index'

/**
 * Rejection from an SDK call. `isRetryable` is set when the Rust core classified the failure:
 * `true` for a transient failure, `false` for a terminal one. It is `undefined` for errors the
 * binding raises before the call reaches the core (argument/payload-shape checks, or a stream
 * that `close()` already released).
 */
export interface ZerobusSdkError extends Error {
  isRetryable?: boolean
}

/**
 * A stream for ingesting data into a Databricks Delta table.
 *
 * On an Avro stream (TableProperties.avroSchema set), a record object is encoded to Avro
 * bytes against the writer schema before ingestion; a pre-encoded Buffer and proto/JSON
 * payloads are forwarded unchanged.
 */
export declare class ZerobusStream extends NativeZerobusStream {}

/**
 * The main SDK for interacting with the Databricks Zerobus service. `createStream` and
 * `createStreamWithPersonalAccessToken` return a {@link ZerobusStream} that encodes Avro
 * record objects; Arrow Flight methods are inherited from the native binding when it is
 * built with Arrow support.
 */
export declare class ZerobusSdk extends NativeZerobusSdk {
  createStream(tableProperties: TableProperties, clientId: string, clientSecret: string, options?: StreamConfigurationOptions | undefined | null, headersProvider?: JsHeadersProvider | undefined | null): Promise<ZerobusStream>
  /**
   * Creates a stream authenticated with a Databricks personal access token (PAT).
   *
   * **Private Preview:** PAT authentication requires server-side enablement and the
   * `pat-auth` Cargo feature. Published packages and `npm run build:all` include it;
   * for a source build, use `npm run build -- --features pat-auth`.
   *
   * Create the PAT with the `zerobus` API scope in the workspace that the Zerobus endpoint
   * belongs to. The SDK sends it as a bearer token when it creates or recovers a stream; it
   * never exchanges, caches, or refreshes the token. Once the token expires or is revoked,
   * the SDK does not retry the authentication failure: stream creation rejects, or the stream
   * fails during recovery.
   *
   * Takes the same `tableProperties` and `options` as {@link ZerobusSdk.createStream}, and
   * {@link ZerobusSdk.recreateStream} reuses the token. Arrow Flight streams
   * (`createArrowStream`) do not support PAT authentication yet. The `ZerobusSdk` constructor
   * still requires the workspace URL, but this mode does not use it.
   *
   * Token rotation: the SDK cannot refresh a PAT, and `recreateStream()` reuses the original
   * token. After an authentication failure, replay a terminally failed JSON stream using a new
   * PAT. Here `failed` is the failed stream, `tableProperties` and `options` are the values used
   * to create it (including `recordType: RecordType.Json`), and `newToken` is the replacement
   * PAT. Read batches before `failed.close()`, which releases the native handle either way
   * and can reject with the failure that was just handled.
   *
   * ```typescript
   * const batches = await failed.getUnackedBatches();
   * const next = await sdk.createStreamWithPersonalAccessToken(tableProperties, newToken, options);
   * for (const batch of batches) {
   *   await next.ingestRecordsOffset(batch.map((record) => record.toString('utf8')));
   * }
   * await next.flush();
   * try {
   *   await failed.close();
   * } catch (closeError) {
   *   console.error('Failed stream released:', closeError);
   * }
   * ```
   *
   * JSON records are returned as UTF-8 Buffers and must be converted back to strings for replay.
   * For protobuf and Avro, pass each batch of Buffers directly to `ingestRecordsOffset()` instead.
   * Keep `next` open for further ingestion and close it when done. Unacknowledged records may
   * already have reached the server, so replay can duplicate them.
   *
   * @param tableProperties - The target table and optional schema, as for `createStream`.
   * @param token - The personal access token. An empty or whitespace-only token, or one that
   *   is not a valid HTTP header value (for example, one containing CR or LF), is rejected
   *   before connecting with a fixed message that omits the token. The SDK does not trim the
   *   token.
   * @param options - Optional stream configuration, as for `createStream`.
   */
  createStreamWithPersonalAccessToken(tableProperties: TableProperties, token: string, options?: StreamConfigurationOptions | undefined | null): Promise<ZerobusStream>
  recreateStream(stream: ZerobusStream): Promise<ZerobusStream>
}

/** Returned by {@link getToken}. `util.inspect` redacts `accessToken`. */
export declare class OAuthToken {
  readonly accessToken: string
  /** Measured from when the request was sent; `undefined` if the server reported no lifetime. */
  readonly expiresAt: Date | undefined
}

/**
 * Fetches the table-scoped OAuth token the SDK uses for its streams, e.g. for a Kafka
 * client's SASL/OAUTHBEARER. Every call mints a new token.
 */
export declare function getToken(workspaceUrl: string, tableName: string, clientId: string, clientSecret: string, workspaceId: string): Promise<OAuthToken>
