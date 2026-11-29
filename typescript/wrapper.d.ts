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
   * **Private Preview:** PAT authentication for Zerobus requires server-side enablement.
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
   * token. After the token expires or is revoked, collect `getUnackedBatches()` from the failed
   * stream, create a new stream with
   * `createStreamWithPersonalAccessToken(tableProperties, newToken)`, re-ingest those batches,
   * then close the old stream.
   *
   * @param tableProperties - The target table and optional schema, as for `createStream`.
   * @param token - The personal access token. An empty token, or one that is not a valid HTTP
   *   header value (for example, one containing CR or LF), is rejected before connecting with
   *   a fixed message that omits the token.
   * @param options - Optional stream configuration, as for `createStream`.
   */
  createStreamWithPersonalAccessToken(tableProperties: TableProperties, token: string, options?: StreamConfigurationOptions | undefined | null): Promise<ZerobusStream>
  recreateStream(stream: ZerobusStream): Promise<ZerobusStream>
}
