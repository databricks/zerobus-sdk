/**
 * Custom headers provider accepted by `createStream()`.
 *
 * The native adapter calls `getHeadersCallback` once during stream creation,
 * awaits it if it returns a Promise, and stores the returned tuples. If it
 * throws, rejects or returns anything other than an array of string arrays,
 * `createStream()` rejects. In each pair, elements after the first two are
 * ignored, and a pair with fewer than two elements is skipped. It
 * waits for the Promise with no time limit, so a callback that fetches a token
 * over the network needs its own timeout, for example
 * `fetch(url, { signal: AbortSignal.timeout(10_000) })`. Token refresh is not
 * currently wired through this callback. This interface types
 * the synchronous form only, so code that calls `getHeadersCallback()` itself
 * keeps working; `createStream()` takes either form.
 *
 * With the `pat-auth` Cargo feature, a personal access token (Private Preview) does not
 * need a custom provider: `createStreamWithPersonalAccessToken()` keeps it in the native layer.
 */
export interface HeadersProvider {
    /**
     * Returns headers as an array of [name, value] tuples.
     *
     * Required headers:
     * - ["authorization", "Bearer <token>"]
     * - ["x-databricks-zerobus-table-name", "<table_name>"]
     */
    getHeadersCallback: () => Array<[string, string]>;
}

/**
 * OAuth 2.0 Client Credentials headers provider.
 *
 * Do not instantiate this class or pass it to `createStream()`.
 *
 * OAuth authentication is handled automatically by the Rust SDK when you call
 * `createStream()` with clientId and clientSecret and omit the headers provider.
 *
 * How to use OAuth authentication:
 * ```typescript
 * const stream = await sdk.createStream(
 *     tableProperties,
 *     clientId,
 *     clientSecret,
 *     options
 * );
 * ```
 *
 * How to use a personal access token (Private Preview, requires the `pat-auth` feature):
 * ```typescript
 * const stream = await sdk.createStreamWithPersonalAccessToken(
 *     tableProperties,
 *     process.env.DATABRICKS_TOKEN!,
 *     options
 * );
 * ```
 *
 * How to use other custom authentication (e.g. a static token):
 * ```typescript
 * const stream = await sdk.createStream(
 *     tableProperties,
 *     '',
 *     '',
 *     options,
 *     {
 *         getHeadersCallback: () => [
 *             ["authorization", `Bearer ${myToken}`],
 *             ["x-databricks-zerobus-table-name", tableName]
 *         ]
 *     }
 * );
 * ```
 */
export class OAuthHeadersProvider {
    constructor(
        private clientId: string,
        private clientSecret: string,
        private tableName: string,
        private workspaceUrl: string
    ) {}

    async getHeaders(): Promise<Array<[string, string]>> {
        throw new Error(
            'OAuthHeadersProvider should not be instantiated directly. ' +
            'OAuth authentication is handled internally by the Rust SDK. ' +
            'To use OAuth: call createStream(tableProperties, clientId, clientSecret, options) without a headers provider. ' +
            'To use custom authentication: pass { getHeadersCallback: () => [...] } as the headers provider.'
        );
    }
}
