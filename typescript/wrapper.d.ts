/* tslint:disable */
/* eslint-disable */

// Public type surface. Arrow methods are present only when the native binding includes them.

export * from './index'

import {
  ZerobusSdk as NativeZerobusSdk,
  ZerobusStream as NativeZerobusStream,
  UnaryClient as NativeUnaryClient,
  OAuthCredentials,
  UnaryClientOptions,
  TableProperties,
  StreamConfigurationOptions,
  JsHeadersProvider,
} from './index'

type NativeArrowMethod<T> = T extends { createArrowStream: (...args: infer A) => infer R } ? [A, R] : never
type ArrowArguments = NativeArrowMethod<NativeZerobusSdk> extends [infer A, unknown] ? A : never
type NativeArrowProperties = ArrowArguments extends [infer P, ...unknown[]] ? P : never
type ArrowFields<T> = T extends { schemaFields?: infer F } ? NonNullable<F> : never

/**
 * Arrow table name and required scalar schema fields. Batches must match the stream schema.
 * See the README section "Option 4: Using Arrow Flight" for table compatibility rules.
 */
export interface ArrowTableProperties {
  /** Full table name in Unity Catalog (e.g., "catalog.schema.table"). */
  tableName: string
  /** Arrow schema fields for scalar types. */
  schemaFields: ArrowFields<NativeArrowProperties>
}

/** Structural schema accepted from an apache-arrow Schema, including a copy installed by the caller. */
export interface ArrowSchemaLike {
  readonly fields: readonly unknown[]
}

/**
 * Arrow table name and exactly one of `arrowSchema`, an apache-arrow Schema, or `schemaIpc`,
 * a schema-only IPC stream Buffer. Both accept nested types. Batches must match the stream
 * schema. See the README section "Option 4: Using Arrow Flight" for table compatibility rules.
 */
export type ArrowSchemaTableProperties =
  | {
      /** Full table name in Unity Catalog (e.g., "catalog.schema.table"). */
      tableName: string
      /** An apache-arrow Schema, including nested fields. */
      arrowSchema: ArrowSchemaLike
      schemaIpc?: never
    }
  | {
      /** Full table name in Unity Catalog (e.g., "catalog.schema.table"). */
      tableName: string
      /** A schema-only Arrow IPC stream Buffer, including nested fields. */
      schemaIpc: Buffer
      arrowSchema?: never
    }

type ArrowSupport<T> = T extends { createArrowStream: (...args: infer A) => infer R }
  ? A extends [unknown, ...infer Rest]
    ? {
        /**
         * Creates an Arrow Flight stream using `ArrowTableProperties` with `schemaFields`, or
         * `ArrowSchemaTableProperties` with exactly one of `arrowSchema` and `schemaIpc`.
         * `arrowSchema` requires apache-arrow. Batches must have the same schema as the stream.
         * `clientId` and `clientSecret` must be strings. Otherwise, the call rejects with
         * `<name> must be a string`, without the value.
         */
        createArrowStream(tableProperties: ArrowTableProperties | ArrowSchemaTableProperties, ...args: Rest): R
      }
    : unknown
  : unknown
type NativeSdkWithoutArrow = Omit<NativeZerobusSdk, 'createArrowStream'>
declare const SdkBase: new (...args: ConstructorParameters<typeof NativeZerobusSdk>) => Omit<NativeSdkWithoutArrow, 'createStream' | 'createStreamWithPersonalAccessToken' | 'recreateStream' | 'createUnaryClient'> & ArrowSupport<NativeZerobusSdk>

/**
 * Rejection from an SDK call. `isRetryable` is set when the Rust core classified the failure:
 * `true` for a transient failure, `false` for a terminal one. It is `undefined` for errors the
 * binding raises before the call reaches the core (argument/payload-shape checks, or a stream
 * that `close()` already released).
 */
export interface ZerobusSdkError extends Error {
  isRetryable?: boolean
  /**
   * The status of an error from the native binding, for example `StringExpected` for a
   * non-string argument or `GenericFailure`. Errors that the JavaScript layer creates may not
   * set it.
   */
  code?: string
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
 * A client that ingests JSON records into one table with one unary `InsertRecords` call per
 * batch, without opening a stream. Create it with {@link ZerobusSdk.createUnaryClient}.
 *
 * Each call waits until the server confirms the batch is durable, so one call per record is
 * slow. Collect records and send them with `ingestRecords()`; only use `ingestRecord()` for
 * very sparse single records. For continuous ingestion, use `createStream()` with
 * `ingestRecordsOffset()` and a single `flush()` instead, which keeps many records in flight.
 *
 * Nothing is buffered client-side: there are no offsets, no `flush()`, and no `close()`. The
 * client is safe to share across tasks, and concurrent calls run in parallel. With retries on
 * (the default), a retried batch can be written more than once (at-least-once); with
 * `recovery: false`, never.
 *
 * Every failure is a rejection, a bad record included: `ingestRecord()` and `ingestRecords()`
 * never throw at the call site. A rejection is a {@link ZerobusSdkError}.
 *
 * @example
 * ```typescript
 * const client = await sdk.createUnaryClient(
 *   'catalog.schema.table',
 *   { oauth: { clientId, clientSecret } }
 * );
 * // One call for the whole batch; it resolves once all records are durable.
 * await client.ingestRecords([{ id: 1, status: 'pending' }, { id: 2, status: 'shipped' }]);
 * ```
 */
export declare class UnaryClient extends NativeUnaryClient {}

/**
 * Authentication of a unary client: set exactly one of `oauth`, `headersProvider`, or
 * `personalAccessToken`.
 *
 * - `oauth`: OAuth 2.0 client credentials of a service principal. The SDK fetches the token
 *   and refreshes it before it expires.
 * - `headersProvider`: `getHeadersCallback` returns `[name, value]` string pairs, which must
 *   include `authorization` (for example `Bearer <token>`) and
 *   `x-databricks-zerobus-table-name` (the same full table name as `tableName`). Header names
 *   are lowercase; `Authorization` is rejected at create. It may be async. It runs
 *   once when the client is created, and its headers are then used for every call. They are
 *   never refreshed: once its token expires, every call fails, and you must create a new
 *   client. Prefer `oauth`.
 * - `personalAccessToken` (Private Preview): a Databricks personal access token with the
 *   `zerobus` API scope, sent as a bearer token and never refreshed. An empty or
 *   whitespace-only token is rejected at create; the SDK does not trim the token. It needs
 *   the `pat-auth` Cargo feature; without it, creating the client rejects with a message
 *   naming the feature.
 */
export type UnaryClientAuth =
  | { oauth: OAuthCredentials; headersProvider?: never; personalAccessToken?: never }
  | { headersProvider: UnaryHeadersProvider; oauth?: never; personalAccessToken?: never }
  | { personalAccessToken: string; oauth?: never; headersProvider?: never }

/**
 * Custom headers of a unary client (see {@link UnaryClientAuth}). The callback may be
 * async; it runs once when the client is created.
 */
export interface UnaryHeadersProvider {
  /**
   * Returns `[name, value]` string pairs with lowercase names, including
   * `authorization` and `x-databricks-zerobus-table-name`.
   */
  getHeadersCallback: () => Array<[string, string]> | Promise<Array<[string, string]>>
}

/**
 * The main SDK for interacting with the Databricks Zerobus service. `createStream` and
 * `createStreamWithPersonalAccessToken` return a {@link ZerobusStream} that encodes Avro
 * record objects. The wrapper exposes Arrow Flight methods when the native binding is
 * built with Arrow support.
 */
export declare class ZerobusSdk extends SdkBase {
  /**
   * `clientId` and `clientSecret` must be strings, even with a headers provider. Otherwise,
   * the call rejects with `<name> must be a string`, without the value.
   */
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
  /**
   * Recreates a failed stream and re-ingests its unacknowledged records.
   *
   * Each stream can be recreated once, so its records are not replayed twice: recreate the
   * returned stream instead. A second recreate of the same stream rejects with
   * `isRetryable: false`. A recreate that starts while another runs waits for it first. A
   * recreate whose new stream fails to open or to take the replay can be retried; a failed
   * replay may already have re-sent records, so a retry can write them twice.
   */
  recreateStream(stream: ZerobusStream): Promise<ZerobusStream>
  /**
   * Creates a client that ingests JSON records into one table with one unary
   * `InsertRecords` call per batch, without opening a stream. Each call resolves
   * once the server confirms the batch is durable, so one call per record is
   * slow: send a batch per call, and prefer `createStream()` with
   * `ingestRecordsOffset()` and a single `flush()` for continuous ingestion.
   *
   * Use it for sparse traffic, such as a few batches per minute, when keeping a
   * stream open is not worth it. Nothing is buffered: there are no offsets, no
   * `flush()`, and no `close()`. All unary clients of one SDK share one
   * connection, which opens on the first call.
   *
   * ```typescript
   * const client = await sdk.createUnaryClient(
   *   'catalog.schema.table',
   *   { oauth: { clientId, clientSecret } },
   * );
   * // One call for the whole batch; it resolves once all records are durable.
   * await client.ingestRecords([{ id: 1, status: 'pending' }, { id: 2, status: 'shipped' }]);
   * ```
   *
   * Rejects before anything is built for an empty table name, an auth object that does not
   * set exactly one variant, an empty or non-string `clientId`, `clientSecret` or token, an
   * option out of range (the message names the option), or a headers callback that throws or does not
   * return `[name, value]` string pairs with the two required headers. Creation sends
   * nothing, so wrong credentials reject the first ingest call, not this one.
   *
   * @param tableName - Full table name in Unity Catalog (e.g., "catalog.schema.table").
   * @param auth - Authentication; set exactly one of `oauth`, `headersProvider`, or
   *   `personalAccessToken` (see {@link UnaryClientAuth}).
   * @param options - Optional configuration: retries, timeouts, payload limit.
   *   Unset fields keep their defaults (listed on each field).
   */
  createUnaryClient(tableName: string, auth: UnaryClientAuth, options?: UnaryClientOptions | undefined | null): Promise<UnaryClient>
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
 * @param clientId - Must be a string, or rejects with `clientId must be a string` without the value.
 * @param clientSecret - Must be a string, or rejects with `clientSecret must be a string` without the value.
 */
export declare function getToken(workspaceUrl: string, tableName: string, clientId: string, clientSecret: string, workspaceId: string): Promise<OAuthToken>

/** The apache-arrow `Struct` DataType of a Delta VARIANT column, with non-nullable children in the order the server requires. */
export interface VariantStructTypeLike {
  readonly typeId: number
  readonly children: readonly {
    readonly name: string
    readonly type: unknown
    readonly nullable: boolean
  }[]
}

/** A built VARIANT column: an apache-arrow Vector of `Struct<metadata: Binary, value: Binary>` with non-nullable children. */
export interface VariantColumnLike {
  readonly length: number
  readonly nullCount: number
  readonly type: VariantStructTypeLike
  /** Whether the row at `index` holds a variant (false marks a SQL NULL row). */
  isValid(index: number): boolean
  /** The column's Data. `data[0]` is the child to pass to your own `makeData` call. */
  readonly data: readonly {
    readonly length: number
    readonly children: readonly {
      readonly length: number
      readonly values: Uint8Array
      readonly valueOffsets: Int32Array
    }[]
  }[]
}

/**
 * The subset of an apache-arrow module the VARIANT helpers call. Pass
 * `import * as arrow from 'apache-arrow'`. The members are typed as opaque
 * constructors so the interface also accepts apache-arrow's generic signatures.
 */
export interface ArrowModuleLike {
  Field: abstract new (...args: never[]) => unknown
  Binary: abstract new (...args: never[]) => unknown
  Struct: abstract new (...args: never[]) => unknown
  Vector: abstract new (...args: never[]) => unknown
  makeData: (...args: never[]) => unknown
}

// The native binding exposes encodeVariantJson (shadowed below) only when built with the
// `variant` Cargo feature; the helpers below are absent alongside it. The explicit local
// exports take precedence over `export * from './index'`.
type NativeVariantModule = typeof import('./index')
type VariantPresent<M> = M extends { encodeVariantJson: (...args: never) => unknown } ? true : false
type NativeVariantEncoding<M> = M extends { encodeVariantJson: (...args: never) => infer R } ? R : never
type VariantColumnBuilder<M> = VariantPresent<M> extends true
  ? (jsons: ReadonlyArray<string | null | undefined>, arrowModule: ArrowModuleLike) => VariantColumnLike
  : unknown
type VariantTypeHelper<M> = VariantPresent<M> extends true
  ? (arrowModule: ArrowModuleLike) => VariantStructTypeLike
  : unknown
type VariantJsonEncoder<M> = VariantPresent<M> extends true
  ? (jsons: ReadonlyArray<string | null | undefined>) => NativeVariantEncoding<M>
  : unknown

/**
 * Encodes an array of JSON texts as parquet VARIANT bytes in one native call, returning
 * concatenated bytes with Int32Array row offsets, a validity bitmap, and a null count.
 * Runs synchronously on the JS thread (roughly 2.4 µs per row for small objects, 49 µs
 * per row for 2.5 KB objects). See the native `encodeVariantJson` declaration for the
 * byte layout and number semantics. Throws a TypeError naming the row for an entry that is
 * not a string, null or undefined. Only present when the native binding is built with
 * the `variant` Cargo feature (`npm run build:variant`; published packages include it).
 */
export declare const encodeVariantJson: VariantJsonEncoder<NativeVariantModule>

/**
 * Builds a ready apache-arrow column for a Delta VARIANT field: a Vector of
 * `Struct<metadata: Binary, value: Binary>` with non-nullable children, whose struct
 * validity marks a JS null or undefined row as a SQL NULL. A variant null is the JSON
 * text `null` (the JS string `'null'`). Each entry must already be JSON text (call `JSON.stringify` yourself);
 * invalid JSON throws an InvalidArg error naming the row index. Fractions become
 * doubles, never decimals (unlike Databricks SQL `parse_json`); integers outside the
 * signed 64-bit range become doubles, and duplicate JSON object keys are last-wins.
 *
 * Pass your apache-arrow module as `arrowModule` (`import * as arrow from 'apache-arrow'`).
 * The column must come from the same module copy as the `makeData` and `RecordBatch` it goes
 * into; a column from a different copy (an ESM import is separate from a CommonJS `require`)
 * produces a malformed batch IPC, which the server reports as arrow-rs "refers to node not
 * found in schema". Cast `data[0]` to your arrow `Data`
 * type when passing it as a child of `makeData`. Only present when the native binding is
 * built with the `variant` Cargo feature.
 */
export declare const buildVariantColumn: VariantColumnBuilder<NativeVariantModule>

/**
 * The exact `Struct<metadata: Binary, value: Binary>` DataType for a VARIANT field, so the
 * non-nullable child layout always matches the server's rules. Pass the same `arrowModule`
 * as {@link buildVariantColumn}.
 * Only present when the native binding is built with the `variant` Cargo feature.
 */
export declare const variantStructType: VariantTypeHelper<NativeVariantModule>
