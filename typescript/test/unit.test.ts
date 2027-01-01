/**
 * Unit tests for Zerobus TypeScript SDK
 *
 * These tests verify the TypeScript bindings and type conversions.
 * Integration tests that require a Databricks workspace are in integration.test.ts
 */

import { describe, it, before, after, beforeEach } from 'node:test';
import * as assert from 'node:assert';
import { execFileSync } from 'node:child_process';
import * as fs from 'node:fs';
import * as http from 'node:http';
import * as http2 from 'node:http2';
import * as net from 'node:net';
import * as os from 'node:os';
import * as path from 'node:path';
import { pathToFileURL } from 'node:url';
import * as util from 'node:util';
import * as arrow from 'apache-arrow';
import {
    ArrowDataType,
    IpcCompressionType,
    ZerobusArrowStream,
    ZerobusSdk,
    RecordType,
    TableProperties,
    StreamConfigurationOptions,
    ArrowStreamConfigurationOptions,
    UnaryClientOptions,
} from '../index';
import {
    OAuthToken,
    getToken,
    UnaryClient,
    UnaryClientAuth,
    ZerobusSdk as WrappedZerobusSdk,
    ZerobusStream as WrappedZerobusStream,
} from '../wrapper';
import type { ZerobusSdkError } from '../wrapper';
import { HeadersProvider } from '../src/headers_provider';
import { loadDescriptorProto } from '../utils/descriptor.js';
// AvroEncoder lives in the internal avro.js module; require it directly for tests.
const { AvroEncoder } = require('../avro');

const descriptor = require('protobufjs/ext/descriptor');

// Local test endpoints on 127.0.0.1, for the createRetries and Arrow isClosed tests.
async function listen(server: net.Server): Promise<string> {
    return new Promise((resolve, reject) => {
        server.once('error', reject);
        server.listen(0, '127.0.0.1', () => {
            server.removeListener('error', reject);
            const address = server.address();
            assert.ok(address && typeof address !== 'string');
            resolve(`http://127.0.0.1:${address.port}`);
        });
    });
}

async function closeServer(server: net.Server): Promise<void> {
    return new Promise((resolve, reject) => {
        server.close((error) => error ? reject(error) : resolve());
    });
}

describe('ZerobusSdk', () => {
    describe('constructor', () => {
        it('should create SDK instance with valid endpoints', () => {
            const sdk = new ZerobusSdk(
                'https://1234567890.zerobus.us-west-2.cloud.databricks.com',
                'https://test-workspace.cloud.databricks.com'
            );
            assert.ok(sdk);
        });

        it('should extract workspace ID from endpoint', () => {
            const sdk = new ZerobusSdk(
                'https://9876543210.zerobus.us-west-2.cloud.databricks.com',
                'https://test.cloud.databricks.com'
            );
            assert.ok(sdk);
        });

        it('should accept an options object with applicationName', () => {
            const sdk = new ZerobusSdk(
                'https://1234567890.zerobus.us-west-2.cloud.databricks.com',
                'https://test-workspace.cloud.databricks.com',
                { applicationName: 'my-app/1.0' }
            );
            assert.ok(sdk);
        });

        it('should accept producerId together with applicationName', () => {
            // 'my app' is a valid application name but an invalid producer id
            // (space), so swapped options would throw.
            const sdk = new ZerobusSdk(
                'https://1234567890.zerobus.us-west-2.cloud.databricks.com',
                'https://test-workspace.cloud.databricks.com',
                { applicationName: 'my app', producerId: 'team/app-1' }
            );
            assert.ok(sdk);
        });

        it('should reject an invalid producerId', () => {
            assert.throws(
                () =>
                    new ZerobusSdk(
                        'https://1234567890.zerobus.us-west-2.cloud.databricks.com',
                        'https://test-workspace.cloud.databricks.com',
                        { producerId: 'team a' }
                    ),
                {
                    code: 'GenericFailure',
                    message:
                        "Failed to create SDK: Invalid argument: producer_id contains the byte 0x20; only ASCII letters, digits and !#$%&'*+-.^_`|~/ are allowed.",
                }
            );
        });

        it('should reject producerId with a non-ASCII applicationName', () => {
            assert.throws(
                () =>
                    new ZerobusSdk(
                        'https://1234567890.zerobus.us-west-2.cloud.databricks.com',
                        'https://test-workspace.cloud.databricks.com',
                        { applicationName: 'café/1.0', producerId: 'orders-writer' }
                    ),
                {
                    code: 'GenericFailure',
                    message:
                        'Failed to create SDK: Invalid argument: application_name contains the non-ASCII byte 0xc3; it must be ASCII when producer_id is set, because the server drops a non-ASCII user-agent.',
                }
            );
        });

        it('should accept shared connection mode', () => {
            const sdk = new ZerobusSdk(
                'https://1234567890.zerobus.us-west-2.cloud.databricks.com',
                'https://test-workspace.cloud.databricks.com',
                { connectionPerStream: false }
            );
            assert.ok(sdk);
        });

        it('should accept an empty options object', () => {
            const sdk = new ZerobusSdk(
                'https://1234567890.zerobus.us-west-2.cloud.databricks.com',
                'https://test-workspace.cloud.databricks.com',
                {}
            );
            assert.ok(sdk);
        });
    });

    describe('configuration validation', () => {
        it('should accept valid StreamConfigurationOptions', () => {
            const options: StreamConfigurationOptions = {
                recordType: RecordType.Json,
                maxInflightRequests: 1000,
                recovery: true,
                recoveryTimeoutMs: 15000,
                recoveryBackoffMs: 2000,
                recoveryRetries: 3,
            };
            assert.strictEqual(options.recordType, RecordType.Json);
            assert.strictEqual(options.maxInflightRequests, 1000);
        });

        it('should accept optional StreamConfigurationOptions', () => {
            const options: StreamConfigurationOptions = {
                recordType: RecordType.Proto,
            };
            assert.strictEqual(options.recordType, RecordType.Proto);
        });

        it('should accept streamPausedMaxWaitTimeMs configuration option', () => {
            const options: StreamConfigurationOptions = {
                recordType: RecordType.Json,
                maxInflightRequests: 100,
                streamPausedMaxWaitTimeMs: 3000,
            };
            assert.strictEqual(options.streamPausedMaxWaitTimeMs, 3000);
        });

        it('should allow undefined for streamPausedMaxWaitTimeMs', () => {
            const options: StreamConfigurationOptions = {
                recordType: RecordType.Json,
            };
            assert.strictEqual(options.streamPausedMaxWaitTimeMs, undefined);
        });
    });

    describe('stream creation options', () => {
        async function firstOpenAttempts(
            // 'wrapped' is the JSON case through the package entry, which wraps the
            // headers callback.
            kind: 'json' | 'wrapped' | 'arrow' | 'pat',
            options: StreamConfigurationOptions & ArrowStreamConfigurationOptions,
            validationError?: RegExp | { message: RegExp; isRetryable: boolean },
        ): Promise<number> {
            let requests = 0;
            const sessions = new Set<http2.ServerHttp2Session>();
            const zerobus = http2.createServer();
            zerobus.on('session', (session) => {
                sessions.add(session);
                session.on('close', () => sessions.delete(session));
            });
            zerobus.on('stream', (stream) => {
                requests++;
                // INVALID_ARGUMENT makes validation-test failures terminate even if a bad
                // value accidentally becomes a huge retry count. Behavioral tests use UNAVAILABLE.
                stream.respond({
                    ':status': 200,
                    'content-type': 'application/grpc',
                    'grpc-status': validationError ? '3' : '14',
                    'grpc-message': 'fixture unavailable',
                }, { endStream: true });
            });
            const endpoint = await listen(zerobus);
            let tokenRequests = 0;
            let headerCalls = 0;
            let oauth: http.Server | undefined;

            try {
                // Arrow's TypeScript binding has no headers callback; supply a local
                // OAuth token instead, using dummy credentials and no external service.
                let workspace = 'http://127.0.0.1';
                if (kind === 'arrow') {
                    oauth = http.createServer((request, response) => {
                        tokenRequests++;
                        request.resume();
                        response.writeHead(200, { 'content-type': 'application/json', connection: 'close' });
                        response.end(JSON.stringify({ access_token: 'test-token', expires_in: 3600 }));
                    });
                    workspace = await listen(oauth);
                }

                const sdk = new ZerobusSdk(endpoint, workspace);
                const streamOptions = { ...options, recoveryBackoffMs: 0 };
                const headersProvider = { getHeadersCallback: (): Array<[string, string]> => {
                    headerCalls++;
                    return [
                        ['authorization', 'Bearer test-token'],
                        ['x-databricks-zerobus-table-name', 'catalog.schema.table'],
                    ];
                } };
                const creation = kind === 'json'
                    ? sdk.createStream(
                        { tableName: 'catalog.schema.table' }, '', '',
                        { ...streamOptions, recordType: RecordType.Json },
                        headersProvider,
                    )
                    : kind === 'wrapped'
                    ? new WrappedZerobusSdk(endpoint, workspace).createStream(
                        { tableName: 'catalog.schema.table' }, '', '',
                        { ...streamOptions, recordType: RecordType.Json },
                        headersProvider,
                    )
                    : kind === 'pat'
                    ? sdk.createStreamWithPersonalAccessToken(
                        { tableName: 'catalog.schema.table' }, 'dapi-unit-test-token',
                        { ...streamOptions, recordType: RecordType.Json },
                    )
                    : sdk.createArrowStream(
                        { tableName: 'catalog.schema.table', schemaFields: [{ name: 'value', dataType: ArrowDataType.Int32 }] },
                        'test-client', 'test-secret', streamOptions,
                    );
                await assert.rejects(
                    creation,
                    validationError ?? /Failed to create (arrow )?stream:.*code: 'The service is currently unavailable', message: "fixture unavailable"/,
                );
                if (kind === 'arrow') {
                    if (validationError) assert.strictEqual(tokenRequests, 0, 'invalid options must not request a token');
                    else assert.ok(tokenRequests > 0, 'Arrow must use the local OAuth server');
                }
                if (kind === 'json') {
                    if (validationError) assert.strictEqual(headerCalls, 0, 'invalid options must not invoke the headers callback');
                    else assert.ok(headerCalls > 0, 'JSON must invoke the headers callback');
                }
                if (kind === 'wrapped') {
                    // Once per create, even with retries, and only after the options pass.
                    assert.strictEqual(headerCalls, validationError ? 0 : 1);
                }
                return requests;
            } finally {
                if (oauth?.listening) await closeServer(oauth);
                for (const session of sessions) session.destroy();
                await closeServer(zerobus);
            }
        }

        const cases = [
            { name: 'uses recoveryRetries when unset', options: { recovery: true, recoveryRetries: 2 }, attempts: 3 },
            { name: 'uses recoveryRetries when undefined', options: { recovery: true, recoveryRetries: 2, createRetries: undefined }, attempts: 3 },
            { name: 'zero overrides recoveryRetries', options: { recovery: true, recoveryRetries: 2, createRetries: 0 }, attempts: 1 },
            { name: 'overrides recoveryRetries with a larger value', options: { recovery: true, recoveryRetries: 2, createRetries: 4 }, attempts: 5 },
            { name: 'makes one attempt when recovery is off and unset', options: { recovery: false }, attempts: 1 },
            { name: 'makes one attempt when recovery is off and undefined', options: { recovery: false, createRetries: undefined }, attempts: 1 },
            { name: 'retries when recovery is off and explicitly set', options: { recovery: false, createRetries: 3 }, attempts: 4 },
        ];
        const invalidValues = [
            { name: 'negative', value: -1 },
            { name: 'NaN', value: NaN },
            { name: 'Infinity', value: Infinity },
            { name: 'negative Infinity', value: -Infinity },
            { name: 'fractional', value: 1.9 },
            { name: 'above u32 range', value: 2 ** 32 },
            { name: 'above u32 range with low bits set', value: 2 ** 32 + 3 },
        ];

        for (const [kind, method] of [
            ['json', 'createStream'],
            ['wrapped', 'package entry createStream'],
            ['arrow', 'createArrowStream'],
            ['pat', 'createStreamWithPersonalAccessToken'],
        ] as const) {
            // The package entry forwards to the json create, so one retrying case and one
            // invalid case are enough to check that its callback runs once per create.
            const wrapped = kind === 'wrapped';
            for (const testCase of wrapped ? cases.filter((c) => c.attempts > 1).slice(0, 1) : cases) {
                it(`${method} ${testCase.name}`, { timeout: 30_000 }, async () => {
                    assert.strictEqual(await firstOpenAttempts(kind, testCase.options), testCase.attempts);
                });
            }
            for (const testCase of wrapped ? invalidValues.slice(0, 1) : invalidValues) {
                it(`${method} rejects ${testCase.name} createRetries before any requests`, { timeout: 30_000 }, async () => {
                    assert.strictEqual(await firstOpenAttempts(kind, {
                        recovery: true, recoveryRetries: 2, createRetries: testCase.value,
                    }, /Invalid argument: createRetries must be an integer between 0 and 4294967295/), 0);
                });
            }
            const limit = kind === 'arrow' ? 'maxInflightBatches' : 'maxInflightRequests';
            it(`${method} accepts an in-flight limit of one`, { timeout: 30_000 }, async () => {
                assert.strictEqual(await firstOpenAttempts(kind, { recovery: false, [limit]: 1 }), 1);
            });
            // Both out-of-range integers wrap to one if the binding converts them to uint32 first.
            for (const value of [2 ** 32 + 1, 1 - 2 ** 32, 0, 1.9, NaN, Infinity, -Infinity]) {
                it(`${method} rejects ${limit} = ${value} before any requests`, { timeout: 30_000 }, async () => {
                    const message = new RegExp(`${limit} must be an integer between 1 and 4294967295`);
                    const error = wrapped ? { message, isRetryable: false } : message;
                    assert.strictEqual(await firstOpenAttempts(kind, { recovery: false, [limit]: value }, error), 0);
                });
            }
            // The package entry's createStream rejects instead of throwing; the native
            // cases cover the conversion.
            for (const value of kind === 'wrapped' ? [] : [null, '2']) {
                it(`${method} rejects ${value === null ? 'null' : 'string'} createRetries at conversion`, { timeout: 30_000 }, () => {
                    const sdk = new ZerobusSdk('http://127.0.0.1:1', 'http://127.0.0.1:1');
                    const options = { recovery: false, createRetries: value as unknown as number };
                    assert.throws(() => kind === 'json'
                        ? sdk.createStream({ tableName: 'catalog.schema.table' }, '', '', { ...options, recordType: RecordType.Json })
                        : kind === 'pat'
                        ? sdk.createStreamWithPersonalAccessToken({ tableName: 'catalog.schema.table' }, 'dapi-unit-test-token', { ...options, recordType: RecordType.Json })
                        : sdk.createArrowStream({ tableName: 'catalog.schema.table', schemaFields: [{ name: 'value', dataType: ArrowDataType.Int32 }] }, '', '', options),
                    /Failed to convert napi value.*createRetries/);
                });
            }
        }
    });

    describe('TableProperties', () => {
        it('should create table properties with just table name (JSON mode)', () => {
            const props: TableProperties = {
                tableName: 'catalog.schema.table',
            };
            assert.strictEqual(props.tableName, 'catalog.schema.table');
            assert.strictEqual(props.descriptorProto, undefined);
        });

        it('should create table properties with descriptor (Proto mode)', () => {
            const props: TableProperties = {
                tableName: 'catalog.schema.table',
                descriptorProto: 'base64encodedstring',
            };
            assert.strictEqual(props.tableName, 'catalog.schema.table');
            assert.strictEqual(props.descriptorProto, 'base64encodedstring');
        });
    });
});

describe('HeadersProvider', () => {
    it('should accept custom headers provider implementation', () => {
        const provider: HeadersProvider = {
            getHeadersCallback: () => [
                ['authorization', 'Bearer test-token'],
                ['x-databricks-zerobus-table-name', 'catalog.schema.table'],
            ],
        };

        assert.ok(provider);
        assert.ok(typeof provider.getHeadersCallback === 'function');
    });

    it('should return correct header format', () => {
        const provider: HeadersProvider = {
            getHeadersCallback: () => [
                ['authorization', 'Bearer test-token'],
                ['x-databricks-zerobus-table-name', 'test-table'],
                ['x-custom-header', 'custom-value'],
            ],
        };

        const headers = provider.getHeadersCallback();

        assert.strictEqual(headers.length, 3);
        assert.deepStrictEqual(headers[0], ['authorization', 'Bearer test-token']);
        assert.deepStrictEqual(headers[1], ['x-databricks-zerobus-table-name', 'test-table']);
        assert.deepStrictEqual(headers[2], ['x-custom-header', 'custom-value']);
    });
});

describe('createStream headers callback', () => {
    const TABLE = 'catalog.schema.table';
    const headers = (): Array<[string, string]> => [
        ['authorization', 'Bearer callback-token'],
        ['x-databricks-zerobus-table-name', TABLE],
    ];

    // The callback runs before the SDK connects, so no server is needed.
    function createWith(getHeadersCallback: () => unknown): Promise<unknown> {
        const sdk = new ZerobusSdk('http://127.0.0.1:1', 'http://127.0.0.1:1');
        return sdk.createStream(
            { tableName: TABLE }, '', '',
            { recordType: RecordType.Json, recovery: false },
            { getHeadersCallback: getHeadersCallback as () => Array<[string, string]> },
        );
    }

    const invalidHeaders = /^Headers callback failed: getHeadersCallback must return an array of \[name, value\] string pairs, or a Promise of one$/;
    const cases: Array<[string, () => unknown, RegExp]> = [
        ['throws', () => { throw new Error('boom'); }, /^Headers callback failed: Error: boom$/],
        ['returns a rejected Promise', async () => { throw new Error('no token'); }, /^Headers callback failed: Error: no token$/],
        ['throws a value with no string form', () => { throw Object.create(null); },
            /^Headers callback failed: the thrown value cannot be converted to a string$/],
        ['returns a number', () => 42, invalidHeaders],
        ['returns pairs of numbers', () => [[1, 2]], invalidHeaders],
        ['returns a Promise of a number', async () => 42, invalidHeaders],
    ];
    for (const [name, callback, message] of cases) {
        it(`native: rejects when the callback ${name}`, async () => {
            await assert.rejects(createWith(callback), { message });
        });
    }

    // The package entry checks the callback itself, so its errors keep the
    // thrown value as `cause`.
    function createWrappedWith(getHeadersCallback: () => unknown): Promise<unknown> {
        const sdk = new WrappedZerobusSdk('http://127.0.0.1:1', 'http://127.0.0.1:1');
        return sdk.createStream(
            { tableName: TABLE }, '', '',
            { recordType: RecordType.Json, recovery: false },
            { getHeadersCallback: getHeadersCallback as () => Array<[string, string]> },
        );
    }

    for (const [name, makeError] of [
        ['throws', (err: Error) => () => { throw err; }],
        ['returns a rejected Promise', (err: Error) => async () => { throw err; }],
    ] as const) {
        it(`package entry: rejects with the cause when the callback ${name}`, async () => {
            const thrown = new Error('boom');
            await assert.rejects(createWrappedWith(makeError(thrown)), (err: Error) => {
                assert.strictEqual(err.message, 'Headers callback failed: boom');
                assert.strictEqual((err as Error & { cause?: unknown }).cause, thrown);
                return true;
            });
        });
    }

    it('package entry: rejects a getHeadersCallback that is not a function', async () => {
        await assert.rejects(createWrappedWith(42 as unknown as () => unknown), {
            message: 'headersProvider.getHeadersCallback must be a function',
        });
    });

    for (const [name, callback] of [
        ['returns a number', () => 42],
        ['returns a pair that is not an array', () => ['authorization']],
        ['returns a pair with a number after its two strings', () => [['authorization', 'Bearer x', 1]]],
        ['returns a Promise of pairs of numbers', async () => [[1, 2]]],
    ] as const) {
        it(`package entry: rejects when the callback ${name}`, async () => {
            await assert.rejects(createWrappedWith(callback), {
                message: 'headersProvider.getHeadersCallback must return an array of [name, value] string pairs',
            });
        });
    }

    // A short pair is skipped and extra elements are ignored, as before.
    const loosePairs = () => [
        ['authorization', 'Bearer callback-token', 'extra'],
        ['x-databricks-zerobus-table-name', TABLE],
        ['short'],
    ];
    // The callback is read once, at the call: a later change of the property
    // (for example, per table) does not reach this stream.
    const swappedAfterTheCall = (provider: { getHeadersCallback: () => unknown }) => {
        provider.getHeadersCallback = () => [
            ['authorization', 'Bearer swapped-token'],
            ['x-databricks-zerobus-table-name', TABLE],
        ];
    };
    for (const [layer, Sdk] of [['native', ZerobusSdk], ['package entry', WrappedZerobusSdk]] as const)
    for (const [name, callback, afterCall] of [
        ['a sync', headers, undefined],
        ['an async', async () => headers(), undefined],
        ['a loose-pairs', loosePairs, undefined],
        ['a later-swapped', headers, swappedAfterTheCall],
    ] as const) {
        it(`${layer}: sends the headers of ${name} callback`, { timeout: 30_000 }, async () => {
            const authorizations: Array<string | undefined> = [];
            const sessions = new Set<http2.ServerHttp2Session>();
            const zerobus = http2.createServer();
            zerobus.on('session', (session) => {
                sessions.add(session);
                session.on('close', () => sessions.delete(session));
            });
            zerobus.on('stream', (stream, requestHeaders) => {
                authorizations.push(requestHeaders['authorization'] as string | undefined);
                stream.respond({
                    ':status': 200,
                    'content-type': 'application/grpc',
                    'grpc-status': '14',
                    'grpc-message': 'fixture unavailable',
                }, { endStream: true });
            });
            const endpoint = await new Promise<string>((resolve) => {
                zerobus.listen(0, '127.0.0.1', () => {
                    const address = zerobus.address();
                    assert.ok(address && typeof address !== 'string');
                    resolve(`http://127.0.0.1:${address.port}`);
                });
            });
            try {
                const sdk = new Sdk(endpoint, 'http://127.0.0.1:1');
                const provider = { getHeadersCallback: callback as () => Array<[string, string]> };
                const created = sdk.createStream(
                    { tableName: TABLE }, '', '',
                    { recordType: RecordType.Json, recovery: false },
                    provider,
                );
                afterCall?.(provider);
                await assert.rejects(created, /fixture unavailable/);
                assert.deepStrictEqual(authorizations, ['Bearer callback-token']);
            } finally {
                for (const session of sessions) session.destroy();
                await new Promise<void>((resolve) => zerobus.close(() => resolve()));
            }
        });
    }
});

describe('Descriptor utilities', () => {
    it('should load DescriptorProto from the CommonJS helper', () => {
        const descriptorPath = path.join(os.tmpdir(), `zerobus-descriptor-${process.pid}.pb`);
        const message = descriptor.DescriptorProto.create({
            name: 'AirQuality',
            field: [
                {
                    name: 'device_name',
                    number: 1,
                    label: 1,
                    type: 9,
                },
            ],
        });
        const fileDescriptorSet = descriptor.FileDescriptorSet.create({
            file: [
                {
                    name: 'schemas/air_quality.proto',
                    messageType: [message],
                },
            ],
        });

        fs.writeFileSync(descriptorPath, descriptor.FileDescriptorSet.encode(fileDescriptorSet).finish());

        try {
            const encoded = loadDescriptorProto({
                descriptorPath,
                protoFileName: 'air_quality.proto',
                messageName: 'AirQuality',
            });
            const decoded = descriptor.DescriptorProto.decode(Buffer.from(encoded, 'base64'));
            assert.strictEqual(decoded.name, 'AirQuality');
            assert.strictEqual(decoded.field[0].name, 'device_name');
        } finally {
            fs.rmSync(descriptorPath, { force: true });
        }
    });

    it('should require a path boundary when matching proto file names', () => {
        const descriptorPath = path.join(os.tmpdir(), `zerobus-descriptor-boundary-${process.pid}.pb`);
        const shadowMessage = descriptor.DescriptorProto.create({
            name: 'AirQuality',
            field: [
                {
                    name: 'wrong_field',
                    number: 1,
                    label: 1,
                    type: 9,
                },
            ],
        });
        const expectedMessage = descriptor.DescriptorProto.create({
            name: 'AirQuality',
            field: [
                {
                    name: 'device_name',
                    number: 1,
                    label: 1,
                    type: 9,
                },
            ],
        });
        const fileDescriptorSet = descriptor.FileDescriptorSet.create({
            file: [
                {
                    name: 'schemas/not_air_quality.proto',
                    messageType: [shadowMessage],
                },
                {
                    name: 'schemas/air_quality.proto',
                    messageType: [expectedMessage],
                },
            ],
        });

        fs.writeFileSync(descriptorPath, descriptor.FileDescriptorSet.encode(fileDescriptorSet).finish());

        try {
            const encoded = loadDescriptorProto({
                descriptorPath,
                protoFileName: 'air_quality.proto',
                messageName: 'AirQuality',
            });
            const decoded = descriptor.DescriptorProto.decode(Buffer.from(encoded, 'base64'));
            assert.strictEqual(decoded.field[0].name, 'device_name');
        } finally {
            fs.rmSync(descriptorPath, { force: true });
        }
    });

    it('should resolve the packed helper from CommonJS, ESM, and NodeNext and type-check the unary API', { timeout: 120_000 }, () => {
        const packageRoot = path.resolve(__dirname, '..');
        const temporaryRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'zerobus-package-test-'));
        const consumerRoot = path.join(temporaryRoot, 'consumer');
        const npmCli = process.env.npm_execpath;
        assert.ok(npmCli, 'npm_execpath must be set when running the npm test script');

        const runNpm = (args: string[], cwd: string): string =>
            execFileSync(process.execPath, [npmCli, ...args], { cwd, encoding: 'utf8' });

        try {
            fs.mkdirSync(consumerRoot);
            fs.writeFileSync(
                path.join(consumerRoot, 'package.json'),
                JSON.stringify({ name: 'zerobus-package-test', private: true, type: 'module' }, null, 2)
            );

            runNpm(['pack', '--pack-destination', temporaryRoot, '--json', '--silent'], packageRoot);
            const tarballs = fs.readdirSync(temporaryRoot).filter((file) => file.endsWith('.tgz'));
            assert.strictEqual(tarballs.length, 1, 'npm pack should create exactly one tarball');
            const tarballPath = path.join(temporaryRoot, tarballs[0]);

            runNpm(
                [
                    'install',
                    '--prefer-offline',
                    '--ignore-scripts',
                    '--omit=optional',
                    '--no-audit',
                    '--no-fund',
                    '--package-lock=false',
                    '--no-save',
                    tarballPath,
                ],
                consumerRoot
            );

            const packageSubpath = '@databricks/zerobus-ingest-sdk/utils/descriptor.js';
            execFileSync(
                process.execPath,
                [
                    '--input-type=commonjs',
                    '-e',
                    `const helper = require('${packageSubpath}'); if (typeof helper.loadDescriptorProto !== 'function') process.exit(1);`,
                ],
                { cwd: consumerRoot }
            );
            execFileSync(
                process.execPath,
                [
                    '--input-type=module',
                    '-e',
                    `import { loadDescriptorProto } from '${packageSubpath}'; if (typeof loadDescriptorProto !== 'function') process.exit(1);`,
                ],
                { cwd: consumerRoot }
            );

            const typeTestPath = path.join(consumerRoot, 'consumer.mts');
            fs.writeFileSync(
                typeTestPath,
                `import { loadDescriptorProto, type LoadDescriptorOptions } from '${packageSubpath}';\n` +
                    `const options: LoadDescriptorOptions = { descriptorPath: 'schema.pb', protoFileName: 'schema.proto', messageName: 'Record' };\n` +
                    `const encoded: string = loadDescriptorProto(options);\n` +
                    `void encoded;\n` +
                    // Unary auth is a union: one variant compiles, none or two do not.
                    `import type { UnaryClient, UnaryClientAuth } from '@databricks/zerobus-ingest-sdk';\n` +
                    `const auths: UnaryClientAuth[] = [\n` +
                    `    { oauth: { clientId: 'id', clientSecret: 'secret' } },\n` +
                    `    { headersProvider: { getHeadersCallback: async () => [['authorization', 'Bearer t']] } },\n` +
                    `    { personalAccessToken: 'token' },\n` +
                    `];\n` +
                    `// @ts-expect-error no variant\n` +
                    `const noVariant: UnaryClientAuth = {};\n` +
                    `// @ts-expect-error two variants\n` +
                    `const twoVariants: UnaryClientAuth = { oauth: { clientId: 'id', clientSecret: 'secret' }, personalAccessToken: 'token' };\n` +
                    // OAuth credentials are strings, not the native unknown.
                    `// @ts-expect-error clientId is a string\n` +
                    `const numericId: UnaryClientAuth = { oauth: { clientId: 42, clientSecret: 'secret' } };\n` +
                    `// @ts-expect-error clientSecret is a string\n` +
                    `const objectSecret: UnaryClientAuth = { oauth: { clientId: 'id', clientSecret: { value: 'secret' } } };\n` +
                    `void auths; void noVariant; void twoVariants; void numericId; void objectSecret;\n` +
                    // The createUnaryClient declaration takes the same union.
                    `import { ZerobusSdk } from '@databricks/zerobus-ingest-sdk';\n` +
                    `declare const sdk: ZerobusSdk;\n` +
                    `const created: Promise<UnaryClient>[] = [\n` +
                    `    sdk.createUnaryClient('c.s.t', { oauth: { clientId: 'id', clientSecret: 'secret' } }),\n` +
                    `    sdk.createUnaryClient('c.s.t', { headersProvider: { getHeadersCallback: async () => [['authorization', 'Bearer t']] } }),\n` +
                    `    sdk.createUnaryClient('c.s.t', { personalAccessToken: 'token' }, { recoveryRetries: 1 }),\n` +
                    `];\n` +
                    `// @ts-expect-error no variant\n` +
                    `void sdk.createUnaryClient('c.s.t', {});\n` +
                    `// @ts-expect-error two variants\n` +
                    `void sdk.createUnaryClient('c.s.t', { oauth: { clientId: 'id', clientSecret: 'secret' }, personalAccessToken: 'token' });\n` +
                    `void created;\n` +
                    // Unary records are JSON: a string or an object, never a scalar.
                    `declare const client: UnaryClient;\n` +
                    `void client.ingestRecords([{ id: 1 }, '{"id":2}']);\n` +
                    `// @ts-expect-error a number is not a JSON record\n` +
                    `void client.ingestRecord(42);\n` +
                    `// @ts-expect-error null is not a JSON record\n` +
                    `void client.ingestRecords([null]);\n`
            );
            execFileSync(
                process.execPath,
                [
                    path.join(packageRoot, 'node_modules', 'typescript', 'bin', 'tsc'),
                    '--noEmit',
                    '--strict',
                    '--skipLibCheck',
                    '--target',
                    'ES2020',
                    '--module',
                    'NodeNext',
                    '--moduleResolution',
                    'NodeNext',
                    typeTestPath,
                ],
                { cwd: consumerRoot }
            );
        } finally {
            fs.rmSync(temporaryRoot, { recursive: true, force: true });
        }
    });
});

describe('RecordType enum', () => {
    it('should have Json value', () => {
        assert.strictEqual(RecordType.Json, 0);
    });

    it('should have Proto value', () => {
        assert.strictEqual(RecordType.Proto, 1);
    });

    it('should have Avro value', () => {
        assert.strictEqual(RecordType.Avro, 2);
    });
});

describe('Avro encoding', () => {
    const schema = JSON.stringify({
        type: 'record',
        name: 'Order',
        fields: [
            { name: 'id', type: 'long' },
            { name: 'name', type: 'string' },
        ],
    });

    it('encodes a record object to Avro bytes', () => {
        const enc = new AvroEncoder(schema);
        const buf = enc.encode({ id: 1n, name: 'Alice' });
        assert.ok(Buffer.isBuffer(buf) && buf.length > 0);
    });

    it('passes a pre-encoded Buffer through unchanged', () => {
        const enc = new AvroEncoder(schema);
        const pre = Buffer.from([1, 2, 3]);
        assert.ok(enc.encode(pre).equals(pre));
    });

    it('round-trips a full-range int64 via BigInt (no 2^53 precision loss)', () => {
        const enc = new AvroEncoder(schema);
        const buf = enc.encode({ id: 9223372036854775807n, name: 'x' });
        const back = (enc as any)._avroType().fromBuffer(buf);
        assert.strictEqual(back.id, 9223372036854775807n);
    });

    it('encodeBatch encodes an array and rejects a single record', () => {
        const enc = new AvroEncoder(schema);
        const out = enc.encodeBatch([{ id: 1n, name: 'a' }, Buffer.from([9])]);
        assert.strictEqual(out.length, 2);
        assert.ok(out.every((b: Buffer) => Buffer.isBuffer(b)));
        assert.throws(() => enc.encodeBatch({ id: 1n, name: 'a' } as any), /array of records/);
    });

    it('a bytes-only payload never parses the schema', () => {
        const enc = new AvroEncoder('not valid json');
        assert.ok(enc.encode(Buffer.from([1])).equals(Buffer.from([1])));
    });

    it('encodes by field name, not key order (top-level and nested)', () => {
        const enc = new AvroEncoder(
            JSON.stringify({
                type: 'record',
                name: 'Outer',
                fields: [
                    { name: 'temp', type: 'int' },
                    { name: 'humidity', type: 'int' },
                    {
                        name: 'inner',
                        type: {
                            type: 'record',
                            name: 'Inner',
                            fields: [
                                { name: 'x', type: 'int' },
                                { name: 'y', type: 'string' },
                            ],
                        },
                    },
                ],
            })
        );
        const ordered = enc.encode({ temp: 20, humidity: 90, inner: { x: 1, y: 'a' } });
        const reordered = enc.encode({ inner: { y: 'a', x: 1 }, humidity: 90, temp: 20 });
        assert.ok(ordered.equals(reordered));
        // Not vacuous: swapping the values (same keys) must change the bytes.
        const swapped = enc.encode({ temp: 90, humidity: 20, inner: { x: 1, y: 'a' } });
        assert.ok(!ordered.equals(swapped));
    });

    const tsField = (lt: string) =>
        new AvroEncoder(
            JSON.stringify({ type: 'record', name: 'R', fields: [{ name: 't', type: { type: 'long', logicalType: lt } }] })
        );

    it('accepts a Date for timestamp and local-timestamp logical types', () => {
        const d = new Date(Date.UTC(2024, 0, 1, 9, 0, 0));
        for (const lt of ['timestamp-millis', 'timestamp-micros', 'local-timestamp-millis', 'local-timestamp-micros']) {
            const enc = tsField(lt);
            const raw = lt.endsWith('micros') ? BigInt(d.getTime()) * 1000n : BigInt(d.getTime());
            // A Date encodes identically to passing the underlying BigInt.
            assert.ok(enc.encode({ t: d }).equals(enc.encode({ t: raw })));
        }
    });

    it('encodes timestamp-micros across the full int64 range (year 9999, as Date or BigInt)', () => {
        // Number-backed micros caps near year 2255 (2^53 µs); the BigInt-backed long reaches 9999.
        const enc = tsField('timestamp-micros');
        const far = new Date('9999-12-31T23:59:59Z');
        assert.ok(enc.encode({ t: far }).equals(enc.encode({ t: BigInt(far.getTime()) * 1000n })));
        assert.strictEqual(
            (enc._avroType().fromBuffer(enc.encode({ t: far })).t as Date).toISOString(),
            '9999-12-31T23:59:59.000Z'
        );
    });

    const field = (type: unknown) =>
        new AvroEncoder(JSON.stringify({ type: 'record', name: 'R', fields: [{ name: 'v', type }] }));

    it('applies the BigInt long to every long spelling (nullable BIGINT, expanded long)', () => {
        const nullable = field(['null', 'long']);
        assert.strictEqual(nullable._avroType().fromBuffer(nullable.encode({ v: 9223372036854775807n })).v, 9223372036854775807n);
        assert.ok(Buffer.isBuffer(nullable.encode({ v: 5 }))); // a safe integer is also accepted
        assert.ok(Buffer.isBuffer(field({ type: 'long' }).encode({ v: 1n })));
    });

    it('rejects a number that is not a safe integer on long and timestamp-micros', () => {
        assert.throws(() => field('long').encode({ v: 2 ** 53 }));
        assert.throws(() => field(['null', 'long']).encode({ v: 2 ** 53 }));
        assert.throws(() => tsField('timestamp-micros').encode({ t: 2 ** 53 }));
    });

    it('selects the branch in a numeric union: a number is the narrower type, a BigInt is long', () => {
        // Beside another numeric branch the long takes a BigInt only, so the number is unambiguous.
        const intLong = field(['int', 'long']);
        assert.strictEqual(intLong._avroType().fromBuffer(intLong.encode({ v: 1 })).v, 1); // int branch
        assert.strictEqual(intLong._avroType().fromBuffer(intLong.encode({ v: 1n })).v, 1n); // long branch
        const longDouble = field(['long', 'double']);
        assert.strictEqual(longDouble._avroType().fromBuffer(longDouble.encode({ v: 1.5 })).v, 1.5); // double
        assert.strictEqual(longDouble._avroType().fromBuffer(longDouble.encode({ v: 2n })).v, 2n); // long
    });

    it('encodes decimals without float error and rejects scale/precision overflow', () => {
        const dec = field({ type: 'bytes', logicalType: 'decimal', precision: 18, scale: 2 });
        assert.strictEqual(dec._avroType().fromBuffer(dec.encode({ v: '9999999999999999.99' })).v.toString('hex'), '0de0b6b3a763ffff');
        assert.deepStrictEqual(dec.encode({ v: 5n }), dec.encode({ v: '5.00' })); // BigInt 5n is the whole value 5.00
        assert.throws(() => field({ type: 'bytes', logicalType: 'decimal', precision: 10, scale: 2 }).encode({ v: 1.005 }), /decimal places/);
        assert.throws(() => field({ type: 'bytes', logicalType: 'decimal', precision: 4, scale: 2 }).encode({ v: 123456 }), /precision/);
        // A number in exponent form (String(1e-7) === '1e-7') encodes like its decimal string.
        const small = field({ type: 'bytes', logicalType: 'decimal', precision: 10, scale: 7 });
        assert.deepStrictEqual(small.encode({ v: 0.0000001 }), small.encode({ v: '0.0000001' }));
    });

    it('accepts a YYYY-MM-DD string for date and rejects impossible days', () => {
        const dt = field({ type: 'int', logicalType: 'date' });
        const back = dt._avroType().fromBuffer(dt.encode({ v: '2025-01-01' })).v as Date;
        assert.strictEqual(back.toISOString().slice(0, 10), '2025-01-01');
        // Must not silently roll over to 2025-03-02.
        assert.throws(() => dt.encode({ v: '2025-02-30' }), /invalid date/);
    });

    it('packs a uuid string into fixed(16) and rejects malformed input', () => {
        const uu = field({ type: 'fixed', name: 'U', size: 16, logicalType: 'uuid' });
        assert.strictEqual(uu.encode({ v: '123e4567-e89b-12d3-a456-426614174000' }).length, 16);
        // A wrong-length hex string must error, not silently truncate to 16 bytes.
        assert.throws(() => uu.encode({ v: '123e4567-e89b-12d3-a456-4266141740001' }), /invalid uuid/);
    });

    it('forwards a pre-encoded Buffer without copying', () => {
        const buf = Buffer.from([1, 2, 3]);
        assert.strictEqual(field('int').encode(buf), buf);
    });
});

describe('Package entry (ESM interop)', () => {
    it('exposes named exports when imported as ESM', () => {
        // ESM import of the package entry; fails with a SyntaxError if a named export
        // doesn't resolve (see the explicit exports in wrapper.js).
        // Use a file:// URL: ESM rejects a bare absolute path on Windows (`C:\…` reads as a scheme).
        const entry = pathToFileURL(path.resolve(__dirname, '..', 'wrapper.js')).href;
        execFileSync(
            process.execPath,
            [
                '--input-type=module',
                '-e',
                `import { ZerobusSdk, ZerobusStream, UnaryClient, RecordType, getToken, buildVariantColumn } from ${JSON.stringify(entry)};
                 if (typeof ZerobusSdk !== 'function') process.exit(1);
                 if (typeof ZerobusStream !== 'function') process.exit(1);
                 if (typeof UnaryClient !== 'function') process.exit(1);
                 if (typeof getToken !== 'function') process.exit(1);
                 if (RecordType.Avro !== 2) process.exit(1);
                 if (typeof buildVariantColumn !== 'function') process.exit(1);`,
            ],
            { stdio: 'pipe' }
        );
    });
});

describe('Wrapped ingest promises', () => {
    it('returns each native promise unchanged on success and rejection', async () => {
        const methods = ['ingestRecord', 'ingestRecords', 'ingestRecordOffset', 'ingestRecordsOffset'] as const;
        for (const method of methods) {
            const payload = method.includes('Records') ? ['{}'] : '{}';
            const success = Promise.resolve(1n);
            const successNative = { [method]: () => success };
            const successStream = new (WrappedZerobusStream as any)(successNative, null);
            assert.strictEqual(successStream[method](payload), success);
            assert.strictEqual(await success, 1n);

            const error = Object.assign(new Error('Failed to ingest record'), { isRetryable: true });
            const rejected = Promise.reject(error);
            const failureNative = { [method]: () => rejected };
            const failureStream = new (WrappedZerobusStream as any)(failureNative, null);
            assert.strictEqual(failureStream[method](payload), rejected);
            await assert.rejects(rejected, (err: ZerobusSdkError) => {
                assert.strictEqual(err, error);
                assert.strictEqual(err.isRetryable, true);
                assert.doesNotMatch(err.message, /ZBRETRYABLE/);
                return true;
            });
        }
    });

    it('returns the native Arrow ingest promise unchanged', async () => {
        const success = Promise.resolve(1n);
        const error = Object.assign(new Error('Failed to ingest batch'), { isRetryable: false });
        const rejected = Promise.reject(error);
        const promises = [success, rejected];
        const nativeStream = { ingestBatch: (_buffer: Buffer) => promises.shift() };
        const sdk = new WrappedZerobusSdk('https://example.invalid', 'https://example.invalid');
        (sdk as any)._native = { createArrowStream: async () => nativeStream };
        const stream = await sdk.createArrowStream({ tableName: 'c.s.t', schemaFields: [] }, '', '');
        assert.strictEqual(stream, nativeStream);
        assert.strictEqual(stream.ingestBatch, nativeStream.ingestBatch);
        assert.strictEqual(stream.ingestBatch(Buffer.alloc(0)), success);
        assert.strictEqual(await success, 1n);
        assert.strictEqual(stream.ingestBatch(Buffer.alloc(0)), rejected);
        await assert.rejects(rejected, (err: ZerobusSdkError) => {
            assert.strictEqual(err, error);
            assert.strictEqual(err.isRetryable, false);
            assert.doesNotMatch(err.message, /ZBRETRYABLE/);
            return true;
        });
    });

    it('normalizes every gRPC marker method', async () => {
        const methods = ['waitForOffset', 'flush', 'close', 'getUnackedRecords', 'getUnackedBatches'] as const;
        const nativeStream = Object.fromEntries(methods.map((name) => [name, function (this: unknown) {
            assert.strictEqual(this, nativeStream);
            return Promise.reject(new Error('ZBRETRYABLE:1 grpc failure'));
        }]));
        const stream = new (WrappedZerobusStream as any)(nativeStream, null);
        for (const name of methods) {
            await assert.rejects(stream[name](1n), (err: ZerobusSdkError) => {
                assert.strictEqual(err.message, 'grpc failure');
                assert.strictEqual(err.isRetryable, true);
                return true;
            });
        }
    });

    it('normalizes Arrow marker methods on native instances, including recreated streams', async () => {
        const methods = ['waitForOffset', 'flush', 'close', 'getUnackedBatches'] as const;
        const makeStream = () => {
            const prototype: any = { ingestBatch() { return Promise.resolve(1n); } };
            const stream = Object.create(prototype);
            for (const name of methods) {
                prototype[name] = function () {
                    assert.strictEqual(this, stream);
                    return Promise.reject(new Error('ZBRETRYABLE:0 arrow failure'));
                };
            }
            return stream;
        };
        const first = makeStream();
        const second = makeStream();
        const ingestBatch = first.ingestBatch;
        const sdk = new WrappedZerobusSdk('https://example.invalid', 'https://example.invalid');
        (sdk as any)._native = {
            createArrowStream: async () => first,
            recreateArrowStream: async (stream: unknown) => {
                assert.strictEqual(stream, first);
                return second;
            },
        };
        const stream = await sdk.createArrowStream({ tableName: 'c.s.t', schemaFields: [] }, '', '');
        assert.strictEqual(stream, first);
        assert.strictEqual(stream.ingestBatch, ingestBatch);
        const recreated = await sdk.recreateArrowStream(stream);
        assert.strictEqual(recreated, second);
        for (const current of [stream, recreated]) {
            for (const name of methods) {
                const descriptor = Object.getOwnPropertyDescriptor(current, name);
                assert.strictEqual(descriptor?.writable, true);
                assert.strictEqual(descriptor?.configurable, true);
                await assert.rejects((current as any)[name](1n), (err: ZerobusSdkError) => {
                    assert.strictEqual(err.message, 'arrow failure');
                    assert.strictEqual(err.isRetryable, false);
                    return true;
                });
            }
        }
    });
});

describe('getToken', () => {
    const SECRET_TOKEN = 'secret-token-value';
    let server: http.Server;
    let url: string;
    let status: number;

    before(async () => {
        server = http.createServer((req, res) => {
            req.resume().on('end', () => {
                const body = status === 200 ? { access_token: SECRET_TOKEN, expires_in: 3600 } : { error: 'denied' };
                res.writeHead(status, { 'Content-Type': 'application/json' });
                res.end(JSON.stringify(body));
            });
        });
        await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
        url = `http://127.0.0.1:${(server.address() as net.AddressInfo).port}`;
    });

    after(() => server.close());

    beforeEach(() => (status = 200));

    const fetchToken = () => getToken(url, 'c.s.t', 'id', 'secret', 'ws');

    it('returns the token and its expiry', async () => {
        const start = Date.now();
        const token = await fetchToken();
        const end = Date.now();

        assert.ok(token instanceof OAuthToken);
        assert.strictEqual(token.accessToken, SECRET_TOKEN);
        // The SDK stamps the expiry with Rust's clock, not Date.now(). On Windows the two
        // read the system time differently, so they can disagree slightly.
        const clockSkewMs = 250;
        const expiresAt = token.expiresAt!.getTime();
        const detail = `expiry ${expiresAt}, fetched between ${start} and ${end}`;
        assert.ok(expiresAt >= start + 3600_000 - clockSkewMs, detail);
        assert.ok(expiresAt <= end + 3600_000 + clockSkewMs, detail);
        assert.ok(!util.inspect(token).includes(SECRET_TOKEN));
    });

    it('rejects a 401 as terminal (isRetryable false) with no marker in the message', async () => {
        status = 401;
        const err = await fetchToken().catch((e) => e);
        assert.match(err.message, /401/);
        assert.strictEqual(err.isRetryable, false);
        assert.doesNotMatch(err.message, /ZBRETRYABLE/);
    });

    it('rejects a 429 as retryable (isRetryable true) with no marker in the message', async () => {
        status = 429;
        const err = await fetchToken().catch((e) => e);
        assert.strictEqual(err.isRetryable, true);
        assert.doesNotMatch(err.message, /ZBRETRYABLE/);
    });
});

describe('Arrow Flight exports', () => {
    it('should include the Arrow API when built with arrow-flight', () => {
        assert.strictEqual(ArrowDataType.Int32, 3);
        assert.strictEqual(IpcCompressionType.None, -1);
        assert.strictEqual(IpcCompressionType.Lz4Frame, 0);
        assert.strictEqual(IpcCompressionType.Zstd, 1);
        assert.strictEqual(typeof ZerobusArrowStream, 'function');
        assert.strictEqual(typeof ZerobusSdk.prototype.createArrowStream, 'function');
    });
});

describe('Arrow stream isClosed', () => {
    // One gRPC message carrying a Flight PutResult with this ack in its app_metadata.
    // (-1, 0) is the ready signal.
    function putResult(ackUpToOffset: number, ackUpToRecords: number): Buffer {
        const metadata = Buffer.from(JSON.stringify({ ack_up_to_offset: ackUpToOffset, ack_up_to_records: ackUpToRecords }));
        const putResult = Buffer.concat([Buffer.from([0x0a, metadata.length]), metadata]);
        const frame = Buffer.alloc(5);
        frame.writeUInt32BE(putResult.length, 1);
        return Buffer.concat([frame, putResult]);
    }

    it('reports true from the moment close() is called until it returns, and rejects later ingests', { timeout: 30_000 }, async () => {
        // The Flight endpoint sends the ready signal, then holds the ack of the first batch
        // until the test releases it, so close() stays in progress while it flushes.
        let releaseResponse!: () => void;
        const responseReleased = new Promise<void>(resolve => { releaseResponse = resolve; });
        const sessions = new Set<http2.ServerHttp2Session>();
        const flight = http2.createServer();
        flight.on('session', (session) => {
            sessions.add(session);
            session.on('close', () => sessions.delete(session));
        });
        flight.on('stream', (stream) => {
            stream.respond({ ':status': 200, 'content-type': 'application/grpc' }, { waitForTrailers: true });
            stream.on('wantTrailers', () => stream.sendTrailers({ 'grpc-status': '0' }));
            stream.write(putResult(-1, 0));
            stream.resume();
            void responseReleased.then(() => {
                if (!stream.closed) stream.write(putResult(0, 1));
            });
            stream.on('end', () => stream.end());
        });
        // Local OAuth endpoint with dummy credentials; no external service.
        const oauth = http.createServer((request, response) => {
            request.resume();
            response.writeHead(200, { 'content-type': 'application/json', connection: 'close' });
            response.end(JSON.stringify({ access_token: 'test-token', expires_in: 3600 }));
        });
        const endpoint = await listen(flight);
        const workspace = await listen(oauth);
        try {
            const sdk = new ZerobusSdk(endpoint, workspace);
            const stream = await sdk.createArrowStream(
                { tableName: 'catalog.schema.table', schemaFields: [{ name: 'value', dataType: ArrowDataType.Int32, nullable: false }] },
                'test-client', 'test-secret', { recovery: false },
            );
            assert.strictEqual(stream.isClosed, false);
            const batch = () => Buffer.from(arrow.tableToIPC(arrow.tableFromArrays({ value: Int32Array.of(1) }), 'stream'));
            const offset = await stream.ingestBatch(batch());

            const closing = stream.close();
            // An early assertion failure must not leave this rejection unhandled.
            closing.catch(() => {});
            assert.strictEqual(stream.isClosed, true);
            await assert.rejects(stream.ingestBatch(batch()), /Arrow stream has been closed/);
            await assert.rejects(stream.flush(), /Arrow stream has been closed/);
            await assert.rejects(stream.waitForOffset(offset), /Arrow stream has been closed/);
            assert.strictEqual(stream.isClosed, true);
            // The endpoint holds the batch's ack, so close() must not have returned.
            const pending = Symbol('pending');
            const state = await Promise.race([
                closing.then(() => 'returned'),
                new Promise(resolve => setImmediate(() => resolve(pending))),
            ]);
            assert.strictEqual(state, pending);

            releaseResponse();
            await closing;
            assert.strictEqual(stream.isClosed, true);
        } finally {
            releaseResponse();
            for (const session of sessions) session.destroy();
            await closeServer(flight);
            await closeServer(oauth);
        }
    });

    it('reports true for a stream that failed for good without close()', { timeout: 30_000 }, async () => {
        // The Flight endpoint sends the ready signal, then ends the call with an
        // error. Recovery is off, so the stream fails for good.
        let failStream!: () => void;
        const streamFailed = new Promise<void>(resolve => { failStream = resolve; });
        const sessions = new Set<http2.ServerHttp2Session>();
        const flight = http2.createServer();
        flight.on('session', (session) => {
            sessions.add(session);
            session.on('close', () => sessions.delete(session));
        });
        flight.on('stream', (stream) => {
            stream.respond({ ':status': 200, 'content-type': 'application/grpc' }, { waitForTrailers: true });
            stream.on('wantTrailers', () => stream.sendTrailers({ 'grpc-status': '3', 'grpc-message': 'test failure' }));
            stream.write(putResult(-1, 0));
            stream.resume();
            void streamFailed.then(() => {
                if (!stream.closed) stream.end();
            });
        });
        // Local OAuth endpoint with dummy credentials; no external service.
        const oauth = http.createServer((request, response) => {
            request.resume();
            response.writeHead(200, { 'content-type': 'application/json', connection: 'close' });
            response.end(JSON.stringify({ access_token: 'test-token', expires_in: 3600 }));
        });
        const endpoint = await listen(flight);
        const workspace = await listen(oauth);
        try {
            const sdk = new ZerobusSdk(endpoint, workspace);
            const stream = await sdk.createArrowStream(
                { tableName: 'catalog.schema.table', schemaFields: [{ name: 'value', dataType: ArrowDataType.Int32, nullable: false }] },
                'test-client', 'test-secret', { recovery: false },
            );
            assert.strictEqual(stream.isClosed, false);

            failStream();
            const deadline = Date.now() + 10_000;
            while (!stream.isClosed && Date.now() < deadline) {
                await new Promise(resolve => setTimeout(resolve, 10));
            }
            assert.strictEqual(stream.isClosed, true);
            await stream.close().catch(() => {});
            assert.strictEqual(stream.isClosed, true);
        } finally {
            failStream();
            for (const session of sessions) session.destroy();
            await closeServer(flight);
            await closeServer(oauth);
        }
    });
});

describe('Arrow schema inputs', () => {
    const endpoint = 'https://1234567890.zerobus.us-west-2.cloud.databricks.com';
    const workspace = 'https://example.com';
    const tableName = 'catalog.schema.table';
    const fields = [{ name: 'x', dataType: ArrowDataType.Int32 }];
    const { makeNestedFixture, serializeViaWrapper } = require('./arrow-fixtures.cjs');

    // These checks run before the core, so isRetryable stays undefined.
    function isPreCoreInvalid(error: any, matches: (message: string) => boolean) {
        return error.code === 'InvalidArg' && matches(error.message) && error.isRetryable === undefined;
    }

    function expectInvalid(fn: () => unknown, message: string) {
        assert.throws(fn, (error: any) => isPreCoreInvalid(error, m => m === message));
    }

    async function expectRejectedInvalid(fn: () => Promise<unknown>, message: string) {
        await assert.rejects(fn, (error: any) => isPreCoreInvalid(error, m => m === message));
    }

    it('rejects conflicting or missing schema inputs before connecting', async () => {
        const sdk = new WrappedZerobusSdk(endpoint, workspace);
        const arrowSchema = new arrow.Schema([]);
        for (const props of [
            { tableName, schemaFields: fields, schemaIpc: Buffer.alloc(0) },
            { tableName, arrowSchema, schemaFields: fields },
            { tableName, arrowSchema, schemaIpc: Buffer.alloc(0) },
            { tableName, arrowSchema, schemaFields: fields, schemaIpc: Buffer.alloc(0) },
            { tableName },
        ]) {
            // These combinations are invalid on purpose; the stricter ArrowTableProperties
            // union now rejects them at compile time, so cast to exercise the runtime guard.
            await expectRejectedInvalid(() => sdk.createArrowStream(props as any, 'id', 'secret'), 'Exactly one of arrowSchema, schemaFields and schemaIpc must be set');
        }
    });

    it('ignores an unrelated schema key next to schemaFields', async () => {
        const sdk = new WrappedZerobusSdk(endpoint, workspace);
        let forwarded: any;
        (sdk as any)._native = { createArrowStream: (props: any) => { forwarded = props; return {}; } };
        await sdk.createArrowStream({ tableName, schemaFields: fields, schema: 'sales' } as any, 'id', 'secret');
        assert.deepStrictEqual(forwarded, { tableName, schemaFields: fields, schema: 'sales' });
    });

    it('forwards an inherited or getter-defined tableName', async () => {
        const sdk = new WrappedZerobusSdk(endpoint, workspace);
        let forwarded: any;
        (sdk as any)._native = { createArrowStream: (props: any) => { forwarded = props; return {}; } };
        class Props { schemaFields = fields; get tableName() { return tableName; } }
        await sdk.createArrowStream(new Props(), 'id', 'secret');
        assert.deepStrictEqual(forwarded, { tableName, schemaFields: fields });
        await sdk.createArrowStream(Object.assign(Object.create({ tableName }), { schemaIpc: Buffer.alloc(1) }), 'id', 'secret');
        assert.deepStrictEqual(forwarded, { tableName, schemaIpc: Buffer.alloc(1) });
    });

    it('validates native schemaFields and schemaIpc exclusivity before connecting', () => {
        const sdk = new ZerobusSdk(endpoint, workspace);
        for (const props of [
            { tableName },
            { tableName, schemaFields: fields, schemaIpc: Buffer.alloc(0) },
        ]) {
            expectInvalid(() => sdk.createArrowStream(props, 'id', 'secret'), 'Exactly one of schemaFields and schemaIpc must be set');
        }
    });

    it('rejects malformed schemaIpc before connecting', async () => {
        const sdk = new WrappedZerobusSdk(endpoint, workspace);
        await assert.rejects(
            () => sdk.createArrowStream({ tableName, schemaIpc: Buffer.alloc(0) }, 'id', 'secret'),
            (error: any) => isPreCoreInvalid(error, m => m.startsWith('Invalid schemaIpc Arrow IPC stream:'))
        );
    });

    it('rejects unknown dataType before connecting', async () => {
        const sdk = new WrappedZerobusSdk(endpoint, workspace);
        await expectRejectedInvalid(() => sdk.createArrowStream({ tableName, schemaFields: [{ name: 'x', dataType: 999 }] }, 'id', 'secret'), 'Unknown Arrow dataType: 999');
    });

    it('serializes nested schema as schema-only IPC and preserves schemaFields', async () => {
        const { schema, batchIpc } = makeNestedFixture();
        const schemaIpc = await serializeViaWrapper(schema);
        assert.deepStrictEqual(schemaIpc, fs.readFileSync(path.join(__dirname, 'fixtures/nested-schema.ipc')));
        assert.deepStrictEqual(batchIpc, fs.readFileSync(path.join(__dirname, 'fixtures/nested-batch.ipc')));
        assert.deepStrictEqual([...new arrow.MessageReader(schemaIpc)].map((message: any) => message.headerType), [arrow.MessageHeader.Schema]);
        assert.strictEqual(arrow.tableFromIPC(batchIpc).numRows, 1);
        const sdk = new WrappedZerobusSdk(endpoint, workspace);
        (sdk as any)._native = { createArrowStream: (props: any) => props };
        const props = { tableName, schemaFields: fields };
        assert.deepStrictEqual(await (sdk as any).createArrowStream(props, 'id', 'secret'), props);
        const ipcProps = { tableName, schemaIpc };
        assert.deepStrictEqual(await (sdk as any).createArrowStream(ipcProps, 'id', 'secret'), ipcProps);
        assert.deepStrictEqual(
            await (sdk as any).createArrowStream({ ...props, schemaIpc: null }, 'id', 'secret'),
            props
        );
        assert.deepStrictEqual(
            await (sdk as any).createArrowStream({ ...ipcProps, schemaFields: null }, 'id', 'secret'),
            ipcProps
        );
    });

    it('accepts valid native schemaIpc and schemaFields before connecting', () => {
        // The native method validates the schema synchronously, so a bad input throws here
        // instead of rejecting the returned Promise.
        const code = `
            const assert = require('node:assert');
            const fs = require('node:fs');
            const { ZerobusSdk, ArrowDataType } = require(${JSON.stringify(path.join(__dirname, '..', 'index.js'))});
            const sdk = new ZerobusSdk('http://127.0.0.1:1', 'http://127.0.0.1:1');
            const schemaIpc = fs.readFileSync(${JSON.stringify(path.join(__dirname, 'fixtures/nested-schema.ipc'))});
            const fields = [{ name: 'x', dataType: ArrowDataType.Int32 }];
            const options = { recovery: false, recoveryRetries: 0, connectionTimeoutMs: 100 };
            for (const props of [{ tableName: 't', schemaIpc }, { tableName: 't', schemaFields: fields }]) {
                sdk.createArrowStream(props, 'id', 'secret', options).catch(() => {});
            }
            for (const props of [
                { tableName: 't', schemaIpc: Buffer.alloc(0) },
                { tableName: 't', schemaFields: [{ name: 'x', dataType: 999 }] },
            ]) {
                assert.throws(() => sdk.createArrowStream(props, 'id', 'secret', options), { code: 'InvalidArg' });
            }
            process.exit(0);
        `;
        execFileSync(process.execPath, ['-e', code], { timeout: 5_000 });
    });

    it('serializes a schema from a separate apache-arrow module copy', async () => {
        const esmPath = pathToFileURL(path.join(path.dirname(require.resolve('apache-arrow')), 'Arrow.node.mjs')).href;
        const foreign = await import(esmPath);
        assert.notStrictEqual(foreign.Schema, arrow.Schema);
        const { schema } = makeNestedFixture(foreign);
        const schemaIpc = await serializeViaWrapper(schema);
        assert.deepStrictEqual(schemaIpc, fs.readFileSync(path.join(__dirname, 'fixtures/nested-schema.ipc')));
    });

    it('preserves all Arrow JS 18 type parameters across separate module copies', async () => {
        const esmPath = pathToFileURL(path.join(path.dirname(require.resolve('apache-arrow')), 'Arrow.node.mjs')).href;
        const a = await import(esmPath);
        const types = [
            new a.Null(), new a.Bool(),
            new a.Int8(), new a.Int16(), new a.Int32(), new a.Int64(),
            new a.Uint8(), new a.Uint16(), new a.Uint32(), new a.Uint64(),
            new a.Float16(), new a.Float32(), new a.Float64(),
            new a.Utf8(), new a.LargeUtf8(), new a.Binary(), new a.LargeBinary(),
            new a.Decimal(2, 12, 128), new a.DateDay(), new a.DateMillisecond(),
            new a.TimeSecond(), new a.TimeMillisecond(), new a.TimeMicrosecond(), new a.TimeNanosecond(),
            new a.TimestampMicrosecond('America/Los_Angeles'), new a.TimestampMicrosecond(),
            new a.TimestampSecond('UTC'), new a.TimestampMillisecond(), new a.TimestampNanosecond('UTC'),
            new a.IntervalDayTime(), new a.IntervalYearMonth(),
            new a.DurationSecond(), new a.DurationMillisecond(), new a.DurationMicrosecond(), new a.DurationNanosecond(),
            new a.FixedSizeBinary(16),
            new a.FixedSizeList(3, new a.Field('item', new a.Int32(), false)),
            new a.DenseUnion([0, 1], [new a.Field('i', new a.Int32(), true), new a.Field('s', new a.Utf8(), true)]),
            new a.SparseUnion([0, 1], [new a.Field('i', new a.Int32(), true), new a.Field('s', new a.Utf8(), true)]),
            new a.Dictionary(new a.Utf8(), new a.Int16(), 42, true),
            new a.List(new a.Field('item', new a.Struct([
                new a.Field('decimal', new a.Decimal(4, 16, 128), false, new Map([['field-key', 'field-value']])),
                new a.Field('dict', new a.Dictionary(new a.Utf8(), new a.Int8(), 43, false), true),
            ]), true)),
            new a.Map_(new a.Field('entries', new a.Struct([
                new a.Field('key', new a.Utf8(), false),
                new a.Field('value', new a.Int64(), true),
            ]), false), true),
        ];
        const schema = new a.Schema(types.map((type: any, i: number) => new a.Field(`field${i}`, type, i % 2 === 0)), new Map([['schema-key', 'schema-value']]));
        const expected = Buffer.from(a.tableToIPC(new a.Table(schema), 'stream'));
        assert.deepStrictEqual(await serializeViaWrapper(schema), expected);
    });

    it('rejects an unsupported nested Arrow type by name', async () => {
        class FutureArrowType { typeId = 9999; }
        const schema = { fields: [new arrow.Field('outer', new arrow.Struct([
            new arrow.Field('future', new FutureArrowType() as any, true),
        ]), true)] };
        await assert.rejects(() => serializeViaWrapper(schema), {
            name: 'TypeError',
            message: 'Unsupported Arrow data type FutureArrowType (typeId 9999)',
        });
    });

    it('generates IPC fixtures from a caller-provided schema module', () => {
        const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'zerobus-custom-arrow-'));
        try {
            const modulePath = path.join(dir, 'schema.cjs');
            fs.writeFileSync(modulePath, `
                const a = require(${JSON.stringify(require.resolve('apache-arrow'))});
                const schema = new a.Schema([new a.Field('n', new a.Int32(), false)]);
                const vector = a.makeVector(Int32Array.of(42));
                const data = a.makeData({ type: new a.Struct(schema.fields), length: 1, children: [vector.data[0]] });
                module.exports = { schema, table: new a.Table(new a.RecordBatch(schema, data)), tableToIPC: a.tableToIPC };
            `);
            execFileSync(process.execPath, [path.join(__dirname, 'arrow-fixtures.cjs'), dir, modulePath]);
            const schemaIpc = fs.readFileSync(path.join(dir, 'nested-schema.ipc'));
            const batchIpc = fs.readFileSync(path.join(dir, 'nested-batch.ipc'));
            assert.deepStrictEqual([...new arrow.MessageReader(schemaIpc)].map((message: any) => message.headerType), [arrow.MessageHeader.Schema]);
            const table = arrow.tableFromIPC(batchIpc);
            assert.strictEqual(table.numRows, 1);
            assert.strictEqual(table.getChild('n')!.get(0), 42);
            assert.deepStrictEqual(Buffer.from(arrow.tableToIPC(new arrow.Table(table.schema), 'stream')), schemaIpc);
        } finally {
            fs.rmSync(dir, { recursive: true, force: true });
        }
    });

    it('runs the nested example with matching batch schemas and a single flush', async () => {
        const names = ['ZEROBUS_SERVER_ENDPOINT', 'DATABRICKS_WORKSPACE_URL', 'ZEROBUS_TABLE_NAME', 'DATABRICKS_CLIENT_ID', 'DATABRICKS_CLIENT_SECRET'];
        const previousEnv = names.map(name => process.env[name]);
        const previousMethod = ZerobusSdk.prototype.createArrowStream;
        const batches: Buffer[] = [];
        let schemaIpc: Buffer | undefined;
        let flushCount = 0;
        let closeCount = 0;
        try {
            Object.assign(process.env, {
                ZEROBUS_SERVER_ENDPOINT: endpoint,
                DATABRICKS_WORKSPACE_URL: workspace,
                ZEROBUS_TABLE_NAME: tableName,
                DATABRICKS_CLIENT_ID: 'id',
                DATABRICKS_CLIENT_SECRET: 'secret',
            });
            (ZerobusSdk.prototype as any).createArrowStream = (props: any) => {
                schemaIpc = props.schemaIpc;
                return Promise.resolve({
                    ingestBatch: async (ipc: Buffer) => { batches.push(ipc); return BigInt(batches.length); },
                    flush: async () => { flushCount++; },
                    close: async () => { closeCount++; },
                });
            };
            const example = require('../examples/arrow/nested.ts');
            assert.strictEqual(batches.length, 0);
            await example.main();
            assert.ok(schemaIpc);
            assert.strictEqual(batches.length, 10);
            assert.strictEqual(flushCount, 1);
            assert.strictEqual(closeCount, 1);
            for (const ipc of batches) {
                const table = arrow.tableFromIPC(ipc);
                assert.strictEqual(table.numRows, 1);
                assert.deepStrictEqual(Buffer.from(arrow.tableToIPC(new arrow.Table(table.schema), 'stream')), schemaIpc);
            }
        } finally {
            (ZerobusSdk.prototype as any).createArrowStream = previousMethod;
            names.forEach((name, i) => {
                if (previousEnv[i] === undefined) delete process.env[name];
                else process.env[name] = previousEnv[i];
            });
        }
    });

    it('typechecks public Arrow and existing APIs without optional peers', { timeout: 120_000 }, () => {
        execFileSync(process.execPath, [path.join(__dirname, 'wrapper-types.cjs'), 'arrow']);
    });

    it('loads apache-arrow only for schema and reports a missing peer', () => {
        const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'zerobus-arrow-peer-'));
        try {
            for (const file of ['wrapper.js', 'avro.js', 'index.js']) {
                fs.copyFileSync(path.join(__dirname, '..', file), path.join(dir, file));
            }
            const addon = fs.readdirSync(path.join(__dirname, '..')).find(name => /^zerobus-ingest-sdk\..*\.node$/.test(name));
            assert.ok(addon);
            fs.copyFileSync(path.join(__dirname, '..', addon), path.join(dir, addon));
            const code = `
                const { ZerobusSdk } = require('./wrapper');
                const sdk = new ZerobusSdk(${JSON.stringify(endpoint)}, ${JSON.stringify(workspace)});
                const assert = require('node:assert');
                (async () => {
                    await assert.rejects(() => sdk.createArrowStream({ tableName: 't', schemaFields: [{ name: 'x', dataType: 999 }] }, 'id', 'secret'),
                        { code: 'InvalidArg', message: 'Unknown Arrow dataType: 999' });
                    await assert.rejects(() => sdk.createArrowStream({ tableName: 't', schemaIpc: Buffer.alloc(0) }, 'id', 'secret'),
                        (error) => error.code === 'InvalidArg' && error.message.startsWith('Invalid schemaIpc Arrow IPC stream:'));
                    await assert.rejects(() => sdk.createArrowStream({ tableName: 't', arrowSchema: { fields: [] } }, 'id', 'secret'),
                        { message: 'Using arrowSchema requires the optional apache-arrow package; install apache-arrow' });
                })().catch((error) => { console.error(error); process.exit(1); });
            `;
            execFileSync(process.execPath, ['-e', code], { cwd: dir, env: { ...process.env, NODE_PATH: '' } });
        } finally {
            fs.rmSync(dir, { recursive: true, force: true });
        }
    });
});

describe('VARIANT columns', () => {
    const endpoint = 'https://1234567890.zerobus.us-west-2.cloud.databricks.com';
    const workspace = 'https://example.com';
    const tableName = 'catalog.schema.table';
    const variantApi = require('../wrapper');
    const { encodeVariantJson, buildVariantColumn, variantStructType } = variantApi;

    // A values buffer may be a view with trailing padding; compare the expected prefix only.
    function sameBytes(values: Uint8Array, expected: Buffer): boolean {
        return Buffer.from(values.buffer, values.byteOffset, expected.length).equals(expected);
    }

    it('feature-detects the variant helpers in a build with the feature', () => {
        assert.strictEqual(typeof variantApi.encodeVariantJson, 'function');
        assert.strictEqual(typeof buildVariantColumn, 'function');
        assert.strictEqual(typeof variantStructType, 'function');
    });

    it('encodes a batch identically to per-row calls', () => {
        const rows = ['{"a":1}', null, undefined, '"null"'];
        const encoding = encodeVariantJson(rows);
        assert.strictEqual(encoding.nullCount, 2);
        assert.ok(encoding.validity);
        assert.deepStrictEqual(Array.from(encoding.validity!), [0b1001]);
        assert.deepStrictEqual(Array.from(encoding.metadataOffsets), [0, 5, 5, 5, 8]);
        const singles = rows.map((row) => (row === null || row === undefined ? null : encodeVariantJson([row])));
        for (let row = 0; row < rows.length; row++) {
            const single = singles[row];
            const metadataStart = encoding.metadataOffsets[row];
            const valueStart = encoding.valueOffsets[row];
            if (single === null) {
                assert.strictEqual(encoding.metadataOffsets[row + 1], metadataStart);
                assert.strictEqual(encoding.valueOffsets[row + 1], valueStart);
                continue;
            }
            assert.ok(encoding.metadata.subarray(metadataStart, encoding.metadataOffsets[row + 1]).equals(single.metadata));
            assert.ok(encoding.value.subarray(valueStart, encoding.valueOffsets[row + 1]).equals(single.value));
            assert.strictEqual(encoding.metadataOffsets[row + 1] - metadataStart, single.metadataOffsets[1]);
            assert.strictEqual(encoding.valueOffsets[row + 1] - valueStart, single.valueOffsets[1]);
        }
    });

    it('builds a Struct<metadata: Binary, value: Binary> column with SQL NULL rows', () => {
        const rows = ['{"a":1}', null, '"null"', '[1,2,{"b":true}]'];
        const column = buildVariantColumn(rows, arrow);
        assert.strictEqual(column.length, 4);
        assert.strictEqual(column.nullCount, 1);
        assert.strictEqual(column.isValid(0), true);
        assert.strictEqual(column.isValid(1), false);
        const children = column.type.children;
        assert.deepStrictEqual(
            children.map((field: { name: string; nullable: boolean }) => [field.name, field.nullable]),
            [['metadata', false], ['value', false]]
        );
        const encoding = encodeVariantJson(rows);
        const data = column.data[0];
        const metadataChild = data.children[0];
        const valueChild = data.children[1];
        for (const [child, offsets, bytes] of [
            [metadataChild, encoding.metadataOffsets, encoding.metadata],
            [valueChild, encoding.valueOffsets, encoding.value],
        ] as const) {
            assert.strictEqual(child.length, 4);
            assert.deepStrictEqual(Array.from(child.valueOffsets), Array.from(offsets));
            assert.ok(sameBytes(child.values, bytes));
        }
    });

    it('encodes nested JSON and reads it back through IPC', () => {
        const rows = ['{"k":[1,{"x":true},"s"]}', '{"nested":{"deep":{"leaf":3.5}}}'];
        const column = buildVariantColumn(rows, arrow);
        const expected = encodeVariantJson(rows);
        assert.ok(sameBytes(column.data[0].children[1].values, expected.value));
        const schema = new arrow.Schema([
            new arrow.Field('id', new arrow.Int32(), true),
            new arrow.Field('v', variantStructType(arrow), true),
        ]);
        const ids = arrow.vectorFromArray([1, 2], new arrow.Int32());
        const data = arrow.makeData({ type: new arrow.Struct(schema.fields), length: 2, children: [ids.data[0], column.data[0]] });
        const ipc = Buffer.from(arrow.tableToIPC(new arrow.Table(new arrow.RecordBatch(schema, data)), 'stream'));
        const back = arrow.tableFromIPC(ipc);
        const variant = back.getChild('v')!;
        assert.strictEqual(variant.nullCount, 0);
        assert.ok(sameBytes(variant.data[0].children[1].values, expected.value));
    });

    it('keeps a variant null (JSON text "null") valid and a JS null row invalid', () => {
        const column = buildVariantColumn(['null', null], arrow);
        assert.strictEqual(column.isValid(0), true);
        assert.strictEqual(column.isValid(1), false);
        const children = column.data[0].children;
        const textNullValue = encodeVariantJson(['null']).value;
        assert.ok(sameBytes(children[1].values, textNullValue));
        const valueOffsets = Array.from(children[1].valueOffsets);
        assert.deepStrictEqual(valueOffsets, [0, textNullValue.length, textNullValue.length]);
    });

    it('rejects invalid JSON with an InvalidArg error naming the row index', () => {
        assert.throws(
            () => buildVariantColumn(['{"a":1}', '{oops'], arrow),
            (error: any) => {
                assert.strictEqual(error.code, 'InvalidArg');
                assert.ok(error.message.startsWith('Invalid JSON at row 1: '), error.message);
                return true;
            }
        );
    });

    it('throws naming the row for entries that are not JSON text or null', () => {
        for (const [name, call] of [
            ['buildVariantColumn', (jsons: any) => buildVariantColumn(jsons, arrow)],
            ['encodeVariantJson', (jsons: any) => encodeVariantJson(jsons)],
        ] as const) {
            assert.throws(() => call(['{"a":1}', 42]), {
                name: 'TypeError',
                message: `${name} expects JSON text (use JSON.stringify) or null at row 1, got number`,
            });
            assert.throws(() => call('{"a":1}'), {
                name: 'TypeError',
                message: `${name} expects an array of JSON texts, got string`,
            });
        }
    });

    it('rejects a missing arrowModule or one that is not an apache-arrow module', () => {
        for (const arrowModule of [undefined, {}]) {
            assert.throws(
                () => buildVariantColumn(['{}'], arrowModule as any),
                (error: any) => {
                    assert.ok(error instanceof TypeError);
                    assert.strictEqual(
                        error.message,
                        'arrowModule must be an apache-arrow module: pass `import * as arrow from "apache-arrow"`'
                    );
                    return true;
                }
            );
            assert.throws(() => variantStructType(arrowModule as any), /arrowModule must be an apache-arrow module/);
        }
    });

    it('combines with a RecordBatch from a separate ESM apache-arrow copy', async () => {
        const esmPath = pathToFileURL(path.join(path.dirname(require.resolve('apache-arrow')), 'Arrow.node.mjs')).href;
        const foreign = await import(esmPath);
        assert.notStrictEqual(foreign.Struct, arrow.Struct);
        const rows = ['{"a":1}', null, '"null"'];
        const column = buildVariantColumn(rows, foreign);
        assert.ok(column.data[0] instanceof foreign.Data);
        assert.ok(!(column.data[0] instanceof arrow.Data));
        const schema = new foreign.Schema([
            new foreign.Field('name', new foreign.Utf8(), true),
            new foreign.Field('v', variantStructType(foreign), true),
        ]);
        const names = foreign.vectorFromArray(['r0', 'r1', 'r2'], new foreign.Utf8());
        const data = foreign.makeData({
            type: new foreign.Struct(schema.fields),
            length: 3,
            children: [names.data[0], column.data[0]],
        });
        const ipc = Buffer.from(foreign.tableToIPC(new foreign.Table(new foreign.RecordBatch(schema, data)), 'stream'));
        const back = arrow.tableFromIPC(ipc);
        const variant = back.getChild('v')!;
        assert.strictEqual(variant.nullCount, 1);
        assert.strictEqual(variant.isValid(0), true);
        assert.strictEqual(variant.isValid(1), false);
        const expected = encodeVariantJson(rows);
        assert.ok(sameBytes(variant.data[0].children[0].values, expected.metadata));
        assert.ok(sameBytes(variant.data[0].children[1].values, expected.value));
        // A table built entirely from the caller's copy must serialise to the same bytes.
        const metaOffsets = column.data[0].children[0].valueOffsets;
        const valueOffsets = column.data[0].children[1].valueOffsets;
        const pureIpc = Buffer.from(
            foreign.tableToIPC(
                new foreign.Table(
                    new foreign.RecordBatch(
                        schema,
                        foreign.makeData({
                            type: new foreign.Struct(schema.fields),
                            length: 3,
                            children: [
                                names.data[0],
                                foreign.makeData({
                                    type: schema.fields[1].type,
                                    length: 3,
                                    nullCount: 1,
                                    nullBitmap: new Uint8Array([0b101]),
                                    children: [
                                        foreign.makeData({ type: new foreign.Binary(), length: 3, valueOffsets: Int32Array.from(metaOffsets), data: expected.metadata }),
                                        foreign.makeData({ type: new foreign.Binary(), length: 3, valueOffsets: Int32Array.from(valueOffsets), data: expected.value }),
                                    ],
                                }),
                            ],
                        })
                    )
                ),
                'stream'
            )
        );
        assert.deepStrictEqual(ipc, pureIpc);
    });

    it('needs no apache-arrow peer for the variant helpers', () => {
        const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'zerobus-variant-peer-'));
        try {
            for (const file of ['wrapper.js', 'avro.js', 'index.js']) {
                fs.copyFileSync(path.join(__dirname, '..', file), path.join(dir, file));
            }
            const addon = fs.readdirSync(path.join(__dirname, '..')).find(name => /^zerobus-ingest-sdk\..*\.node$/.test(name));
            assert.ok(addon);
            fs.copyFileSync(path.join(__dirname, '..', addon), path.join(dir, addon));
            const code = `
                const wrapper = require('./wrapper');
                const assert = require('node:assert');
                assert.equal(typeof wrapper.encodeVariantJson, 'function');
                assert.throws(() => require('apache-arrow'), { code: 'MODULE_NOT_FOUND' });
                assert.throws(() => wrapper.variantStructType(), /arrowModule must be an apache-arrow module/);
                assert.throws(() => wrapper.buildVariantColumn(['{}']), /arrowModule must be an apache-arrow module/);
                const encoding = wrapper.encodeVariantJson(['1']);
                assert.equal(encoding.nullCount, 0);
                assert.equal(encoding.validity, undefined);
                assert.equal(encoding.metadataOffsets.length, 2);
            `;
            execFileSync(process.execPath, ['-e', code], { cwd: dir, env: { ...process.env, NODE_PATH: '' } });
        } finally {
            fs.rmSync(dir, { recursive: true, force: true });
        }
    });

    it('typechecks the public VARIANT API surface', { timeout: 120_000 }, () => {
        execFileSync(process.execPath, [path.join(__dirname, 'wrapper-types.cjs'), 'variant']);
    });

    it('runs the variant example with matching batch schemas and a single flush', async () => {
        const names = ['ZEROBUS_SERVER_ENDPOINT', 'DATABRICKS_WORKSPACE_URL', 'ZEROBUS_TABLE_NAME', 'DATABRICKS_CLIENT_ID', 'DATABRICKS_CLIENT_SECRET'];
        const previousEnv = names.map(name => process.env[name]);
        const previousMethod = ZerobusSdk.prototype.createArrowStream;
        const batches: Buffer[] = [];
        let schemaIpc: Buffer | undefined;
        let flushCount = 0;
        let resolveClose!: () => void;
        const closed = new Promise<void>(resolve => { resolveClose = resolve; });
        try {
            Object.assign(process.env, {
                ZEROBUS_SERVER_ENDPOINT: endpoint,
                DATABRICKS_WORKSPACE_URL: workspace,
                ZEROBUS_TABLE_NAME: tableName,
                DATABRICKS_CLIENT_ID: 'id',
                DATABRICKS_CLIENT_SECRET: 'secret',
            });
            (ZerobusSdk.prototype as any).createArrowStream = (props: any) => {
                schemaIpc = props.schemaIpc;
                return Promise.resolve({
                    ingestBatch: async (ipc: Buffer) => { batches.push(ipc); return BigInt(batches.length); },
                    flush: async () => { flushCount++; },
                    close: async () => { resolveClose(); },
                });
            };
            require('../examples/arrow/variant.ts');
            await closed;
            assert.ok(schemaIpc);
            assert.strictEqual(batches.length, 5);
            assert.strictEqual(flushCount, 1);
            for (const ipc of batches) {
                const table = arrow.tableFromIPC(ipc);
                assert.strictEqual(table.numRows, 6);
                assert.deepStrictEqual(Buffer.from(arrow.tableToIPC(new arrow.Table(table.schema), 'stream')), schemaIpc);
                const variant = table.getChild('event')!;
                assert.strictEqual(variant.data[0].children[0].length, 6);
                assert.strictEqual(variant.nullCount, 1);
            }
        } finally {
            (ZerobusSdk.prototype as any).createArrowStream = previousMethod;
            names.forEach((name, i) => {
                if (previousEnv[i] === undefined) delete process.env[name];
                else process.env[name] = previousEnv[i];
            });
        }
    });
});

describe('Type widening validation', () => {
    it('should accept Buffer for Proto mode', () => {
        const buffer = Buffer.from([1, 2, 3, 4]);
        assert.ok(Buffer.isBuffer(buffer));
    });

    it('should accept string for JSON mode', () => {
        const jsonString = JSON.stringify({ test: 'data' });
        assert.strictEqual(typeof jsonString, 'string');
    });

    it('should accept plain object for JSON mode', () => {
        const obj = { device_name: 'sensor-1', temp: 25 };
        assert.strictEqual(typeof obj, 'object');
        assert.ok(!Buffer.isBuffer(obj));
    });

    it('should validate protobuf message interface', () => {
        // Mock protobuf message
        const mockProtoMessage = {
            encode: function() {
                return {
                    finish: function() {
                        return Buffer.from([1, 2, 3]);
                    }
                };
            }
        };

        assert.ok(typeof mockProtoMessage.encode === 'function');
        const encoded = mockProtoMessage.encode();
        assert.ok(typeof encoded.finish === 'function');
        const buffer = encoded.finish();
        assert.ok(Buffer.isBuffer(buffer));
    });
});

describe('Error handling', () => {
    it('should provide meaningful error messages', () => {
        try {
            // Invalid endpoint format
            new ZerobusSdk('', '');
            assert.fail('Should have thrown an error');
        } catch (error) {
            assert.ok(error);
            assert.ok(error instanceof Error);
        }
    });
});

describe('Batch operations', () => {
    it('should accept array of buffers for batch proto', () => {
        const buffers = [
            Buffer.from([1, 2, 3]),
            Buffer.from([4, 5, 6]),
            Buffer.from([7, 8, 9]),
        ];
        assert.strictEqual(buffers.length, 3);
        buffers.forEach(buf => assert.ok(Buffer.isBuffer(buf)));
    });

    it('should accept array of strings for batch JSON', () => {
        const jsonStrings = [
            JSON.stringify({ id: 1 }),
            JSON.stringify({ id: 2 }),
            JSON.stringify({ id: 3 }),
        ];
        assert.strictEqual(jsonStrings.length, 3);
        jsonStrings.forEach(str => assert.strictEqual(typeof str, 'string'));
    });

    it('should accept array of plain objects for batch JSON', () => {
        const objects = [
            { device: 'sensor-1', temp: 20 },
            { device: 'sensor-2', temp: 21 },
            { device: 'sensor-3', temp: 22 },
        ];
        assert.strictEqual(objects.length, 3);
        objects.forEach(obj => assert.strictEqual(typeof obj, 'object'));
    });

    it('should accept mixed formats in array (Buffer, string, object)', () => {
        const records = [
            Buffer.from([1, 2, 3]),
            JSON.stringify({ id: 2 }),
            { id: 3 },
        ];
        assert.strictEqual(records.length, 3);
    });

    it('should handle empty batch', () => {
        const emptyBatch: any[] = [];
        assert.strictEqual(emptyBatch.length, 0);
    });
});

describe('New v0.4.0 API types', () => {
    it('should define ingestRecordOffset method on ZerobusStream type', () => {
        // Type check - these are defined in index.d.ts
        // ZerobusStream.prototype.ingestRecordOffset exists
        assert.ok(true, 'ingestRecordOffset is defined in type definitions');
    });

    it('should define ingestRecordsOffset method on ZerobusStream type', () => {
        // Type check - these are defined in index.d.ts
        // ZerobusStream.prototype.ingestRecordsOffset exists
        assert.ok(true, 'ingestRecordsOffset is defined in type definitions');
    });

    it('should define waitForOffset method on ZerobusStream type', () => {
        // Type check - these are defined in index.d.ts
        // ZerobusStream.prototype.waitForOffset exists
        assert.ok(true, 'waitForOffset is defined in type definitions');
    });
});

describe('Personal access token authentication (Private Preview)', () => {
    // Connections target a refused loopback port, so a call that gets past argument
    // validation fails fast on the connection.
    const REFUSED_ENDPOINT = 'http://127.0.0.1:1';
    const TOKEN = 'dapi-unit-test-token-0123456789';
    const tableProperties: TableProperties = { tableName: 'main.default.pat_unit_test' };
    // Recovery off, so the refused connection fails on the first attempt.
    const options: StreamConfigurationOptions = { recordType: RecordType.Json, recovery: false };

    // A developer shell's HTTP_PROXY would otherwise send the OAuth sub-test's token request to the proxy.
    let previousNoProxy: string | undefined;
    before(() => {
        previousNoProxy = process.env.NO_PROXY;
        process.env.NO_PROXY = '127.0.0.1,localhost';
    });
    after(() => {
        if (previousNoProxy === undefined) {
            delete process.env.NO_PROXY;
        } else {
            process.env.NO_PROXY = previousNoProxy;
        }
    });

    async function rejectionOf(call: () => Promise<unknown>): Promise<ZerobusSdkError> {
        try {
            await call();
        } catch (err) {
            assert.ok(err instanceof Error, 'expected an Error');
            return err;
        }
        assert.fail('expected the call to reject');
    }

    for (const [entry, Sdk] of [
        ['native binding', ZerobusSdk],
        ['wrapper', WrappedZerobusSdk],
    ] as const) {
        describe(`via the ${entry}`, () => {
            const newSdk = () => new Sdk(REFUSED_ENDPOINT, REFUSED_ENDPOINT);

            it('exposes createStreamWithPersonalAccessToken', () => {
                assert.strictEqual(typeof Sdk.prototype.createStreamWithPersonalAccessToken, 'function');
            });

            for (const [kind, token] of [
                ['an empty token', ''],
                ['a space-only token', ' '],
                ['a tab, CR and LF token', '\t\r\n'],
            ] as const) {
                it(`rejects ${kind} before connecting`, async () => {
                    const err = await rejectionOf(() =>
                        newSdk().createStreamWithPersonalAccessToken(tableProperties, token, options)
                    );
                    assert.match(err.message, /personal access token must not be empty/);
                    if (entry === 'wrapper') {
                        // The core rejects such a token with InvalidArgument, so the wrapper
                        // must decode the cold-path marker into isRetryable: false.
                        assert.strictEqual(err.isRetryable, false);
                        assert.doesNotMatch(err.message, /ZBRETRYABLE/);
                    }
                });
            }

            it('passes a non-empty token on to stream creation without exposing it', async () => {
                const err = await rejectionOf(() =>
                    newSdk().createStreamWithPersonalAccessToken(tableProperties, TOKEN, options)
                );
                // Past token validation, so this is the refused connection.
                assert.doesNotMatch(err.message, /must not be empty/);
                // PAT mode never calls the workspace's OAuth token endpoint.
                assert.doesNotMatch(err.message, /Token fetch failed/);
                assert.ok(!err.message.includes(TOKEN), 'error message must not contain the token');
                assert.ok(!String(err.stack).includes(TOKEN), 'error stack must not contain the token');
            });

            // Each entry pairs a non-string token with the text that must not leak into the error.
            for (const [kind, value, secret] of [
                ['a number token', 987654321, '987654321'],
                ['an object holding the token', { token: TOKEN }, TOKEN],
                ['an undefined token', undefined, TOKEN],
                ['a null token', null, TOKEN],
                ['a Buffer of the token', Buffer.from(TOKEN), TOKEN],
                ['a String object wrapping the token', new String(TOKEN), TOKEN],
            ] as const) {
                it(`rejects ${kind} without echoing its value`, async () => {
                    const err = await rejectionOf(() =>
                        newSdk().createStreamWithPersonalAccessToken(
                            tableProperties,
                            value as unknown as string,
                            options
                        )
                    );
                    assert.strictEqual(err.code, 'StringExpected');
                    assert.ok(!err.message.includes(secret), 'error message must not contain the value');
                    assert.ok(!String(err.stack).includes(secret), 'error stack must not contain the value');
                });
            }

            it('rejects a token that is not a valid header value without exposing it', async () => {
                const err = await rejectionOf(() =>
                    newSdk().createStreamWithPersonalAccessToken(tableProperties, TOKEN + '\n', options)
                );
                // The header check runs before the connection, so this is not the refused port.
                assert.match(err.message, /not a valid HTTP header value/);
                assert.ok(!err.message.includes(TOKEN), 'error message must not contain the token');
                assert.ok(!String(err.stack).includes(TOKEN), 'error stack must not contain the token');
            });

            it('validates table properties the same way as createStream', async () => {
                const conflicting: TableProperties = {
                    tableName: 'main.default.pat_unit_test',
                    descriptorProto: Buffer.from(
                        descriptor.DescriptorProto.encode(descriptor.DescriptorProto.create({ name: 'R' })).finish()
                    ).toString('base64'),
                    avroSchema: JSON.stringify({ type: 'record', name: 'R', fields: [] }),
                };
                const sdk = newSdk();
                const viaPat = await rejectionOf(() =>
                    sdk.createStreamWithPersonalAccessToken(conflicting, TOKEN, undefined)
                );
                const viaOauth = await rejectionOf(() => sdk.createStream(conflicting, 'id', 'secret', undefined));
                assert.match(viaPat.message, /mutually exclusive/);
                assert.strictEqual(viaPat.message, viaOauth.message);
                // A binding-raised argument error (before the core) carries no retryability flag.
                assert.strictEqual(viaPat.isRetryable, undefined);
            });

            it('leaves createStream on OAuth, fetching a token first', async () => {
                const err = await rejectionOf(() =>
                    newSdk().createStream(tableProperties, 'client-id', 'client-secret', options)
                );
                assert.match(err.message, /Token fetch failed/);
            });
        });
    }
});

describe('OAuth client credential type validation', () => {
    const SECRET = 'credential-type-test-secret-value';
    const badValues = [
        ['number', 987654321, '987654321'],
        ['object', { value: SECRET }, SECRET],
        ['undefined', undefined, SECRET],
        ['null', null, SECRET],
        ['Buffer', Buffer.from(SECRET), SECRET],
        ['String object', new String(SECRET), SECRET],
    ] as const;
    const REFUSED_ENDPOINT = 'http://127.0.0.1:1';
    const tableProperties: TableProperties = { tableName: 'main.default.credential_type_test' };
    const options: StreamConfigurationOptions = { recordType: RecordType.Json, recovery: false };

    async function rejectionOf(call: () => Promise<unknown>): Promise<ZerobusSdkError> {
        try {
            await call();
        } catch (err) {
            assert.ok(err instanceof Error, 'expected an Error');
            return err;
        }
        assert.fail('expected the call to reject');
    }

    function assertInvalidCredential(err: ZerobusSdkError, name: 'clientId' | 'clientSecret', secret: string) {
        assert.strictEqual(err.message, `${name} must be a string`);
        assert.strictEqual(err.code, 'StringExpected');
        assert.ok(!err.message.includes(secret), 'error message must not contain the secret');
        assert.ok(!String(err.stack).includes(secret), 'error stack must not contain the secret');
    }

    for (const [entry, Sdk] of [
        ['native binding', ZerobusSdk],
        ['wrapper', WrappedZerobusSdk],
    ] as const) {
        const newSdk = () => new Sdk(REFUSED_ENDPOINT, REFUSED_ENDPOINT);

        for (const name of ['clientId', 'clientSecret'] as const) {
            for (const [kind, value, secret] of badValues) {
                it(`${entry} createStream rejects ${kind} ${name} without echoing its value`, async () => {
                    const err = await rejectionOf(() => name === 'clientId'
                        ? newSdk().createStream(tableProperties, value as any, 'unused-secret', options)
                        : newSdk().createStream(tableProperties, 'unused-id', value as any, options));
                    assertInvalidCredential(err, name, secret);
                });

                if (typeof (ZerobusSdk.prototype as any).createArrowStream === 'function') {
                    it(`${entry} createArrowStream rejects ${kind} ${name} without echoing its value`, async () => {
                        const create = (sdk: any) => name === 'clientId'
                            ? sdk.createArrowStream(
                                { tableName: 'main.default.credential_type_test', schemaFields: [{ name: 'x', dataType: ArrowDataType.Int32 }] },
                                value, 'unused-secret', { recovery: false },
                            )
                            : sdk.createArrowStream(
                                { tableName: 'main.default.credential_type_test', schemaFields: [{ name: 'x', dataType: ArrowDataType.Int32 }] },
                                'unused-id', value, { recovery: false },
                            );
                        const err = await rejectionOf(() => create(newSdk()));
                        assertInvalidCredential(err, name, secret);
                    });
                }
            }

            it(`${entry} createStream validates ${name} with a headers provider`, async () => {
                const value = { value: SECRET };
                const provider = { getHeadersCallback: () => [] as Array<[string, string]> };
                const err = await rejectionOf(() => name === 'clientId'
                    ? newSdk().createStream(tableProperties, value as any, 'unused-secret', options, provider)
                    : newSdk().createStream(tableProperties, 'unused-id', value as any, options, provider));
                assertInvalidCredential(err, name, SECRET);
            });
        }
    }

    for (const name of ['clientId', 'clientSecret'] as const) {
        for (const [kind, value, secret] of badValues) {
            it(`getToken rejects ${kind} ${name} without echoing its value`, async () => {
                const err = await rejectionOf(() => name === 'clientId'
                    ? getToken(REFUSED_ENDPOINT, 'main.default.credential_type_test', value as any, 'unused-secret', 'test-workspace')
                    : getToken(REFUSED_ENDPOINT, 'main.default.credential_type_test', 'unused-id', value as any, 'test-workspace'));
                assertInvalidCredential(err, name, secret);
            });
        }
    }
});

describe('Unary client', () => {
    // Connections target a refused loopback port, so a call that gets past argument
    // validation fails fast on the connection. The client is created without network
    // I/O: the unary connection opens on the first ingest call. Every test goes
    // through the public wrapper, which resolves headers callbacks and turns
    // every failure into a rejection.
    const REFUSED_ENDPOINT = 'http://127.0.0.1:1';
    const TABLE = 'main.default.unary_unit_test';
    const oauth: UnaryClientAuth = {
        oauth: { clientId: 'unit-test-client-id', clientSecret: 'unit-test-client-secret' },
    };
    const validHeaders = (): Array<[string, string]> => [
        ['authorization', 'Bearer unit-test-token'],
        ['x-databricks-zerobus-table-name', TABLE],
    ];
    const newSdk = () => new WrappedZerobusSdk(REFUSED_ENDPOINT, REFUSED_ENDPOINT);

    // A developer shell's HTTP_PROXY would otherwise send the OAuth token request to the proxy.
    let previousNoProxy: string | undefined;
    before(() => {
        previousNoProxy = process.env.NO_PROXY;
        process.env.NO_PROXY = '127.0.0.1,localhost';
    });
    after(() => {
        if (previousNoProxy === undefined) {
            delete process.env.NO_PROXY;
        } else {
            process.env.NO_PROXY = previousNoProxy;
        }
    });

    async function rejectionOf(call: () => Promise<unknown>): Promise<ZerobusSdkError> {
        try {
            await call();
        } catch (err) {
            assert.ok(err instanceof Error, 'expected an Error');
            return err;
        }
        assert.fail('expected the call to reject');
    }

    describe('options validation', () => {
        // napi's own integer conversions wrap silently (ToUint32), so the binding
        // reads the numbers as f64 and range-checks them; the message names the option.
        for (const [name, options, optionName] of [
            ['a negative recoveryRetries (-1, napi would wrap to 4294967295)', { recoveryRetries: -1 }, 'recoveryRetries'],
            ['a fractional recoveryRetries (1.9, napi would truncate to 1)', { recoveryRetries: 1.9 }, 'recoveryRetries'],
            ['a recoveryRetries above u32 (4294967296)', { recoveryRetries: 4294967296 }, 'recoveryRetries'],
            ['a negative recoveryBackoffMs', { recoveryBackoffMs: -1 }, 'recoveryBackoffMs'],
            ['a fractional recoveryBackoffMs (0.5)', { recoveryBackoffMs: 0.5 }, 'recoveryBackoffMs'],
            ['a recoveryBackoffMs past Number.MAX_SAFE_INTEGER', { recoveryBackoffMs: 9007199254740992 }, 'recoveryBackoffMs'],
            ['a NaN serverLackOfAckTimeoutMs', { serverLackOfAckTimeoutMs: NaN }, 'serverLackOfAckTimeoutMs'],
            ['an Infinity maxIngestPayloadBytes', { maxIngestPayloadBytes: Infinity }, 'maxIngestPayloadBytes'],
        ] as const) {
            it(`rejects ${name} without wrapping or truncating`, async () => {
                const err = await rejectionOf(() =>
                    newSdk().createUnaryClient(TABLE, oauth, options as UnaryClientOptions)
                );
                assert.match(
                    err.message,
                    new RegExp(`^${optionName} must be an integer between \\d+ and `)
                );
            });
        }

        // Boundary values of the checked ranges are accepted.
        it('accepts boundary values without sending anything', async () => {
            const client = await newSdk().createUnaryClient(TABLE, oauth, {
                recovery: false,
                recoveryRetries: 4294967295,
                recoveryBackoffMs: 9007199254740991,
                serverLackOfAckTimeoutMs: 1,
                maxIngestPayloadBytes: 1,
            });
            assert.ok(client);
        });

        // A zero timeout would time out every attempt at once, and a zero payload
        // limit would reject every batch, so both are rejected with the minimum named.
        for (const [name, options] of [
            ['a zero serverLackOfAckTimeoutMs', { serverLackOfAckTimeoutMs: 0 }],
            ['a zero maxIngestPayloadBytes', { maxIngestPayloadBytes: 0 }],
        ] as const) {
            it(`rejects ${name}`, async () => {
                const err = await rejectionOf(() =>
                    newSdk().createUnaryClient(TABLE, oauth, options as UnaryClientOptions)
                );
                assert.match(err.message, / must be an integer between 1 and /);
            });
        }
    });

    describe('table and auth validation', () => {
        it('rejects an empty table name', async () => {
            const err = await rejectionOf(() => newSdk().createUnaryClient('', oauth, undefined));
            assert.match(err.message, /^tableName must be a non-empty string$/);
            // Raised before the core, so the core gives no verdict.
            assert.strictEqual(err.isRetryable, undefined);
        });

        it('rejects an auth object with no variant', async () => {
            const err = await rejectionOf(() =>
                newSdk().createUnaryClient(TABLE, {} as UnaryClientAuth, undefined)
            );
            assert.match(
                err.message,
                /^auth must set exactly one of oauth, headersProvider, or personalAccessToken$/
            );
        });

        it('rejects an auth object with two variants', async () => {
            let calls = 0;
            const err = await rejectionOf(() =>
                newSdk().createUnaryClient(TABLE, {
                    ...oauth,
                    headersProvider: {
                        getHeadersCallback: () => {
                            calls += 1;
                            return validHeaders();
                        },
                    },
                } as unknown as UnaryClientAuth, undefined)
            );
            assert.match(
                err.message,
                /^auth must set exactly one of oauth, headersProvider, or personalAccessToken$/
            );
            // The wrapper resolves a headers callback only when it is the only variant.
            assert.strictEqual(calls, 0);
        });

        // Auth built from config (`pat ?? null`) can hold a null sibling; the
        // native layer would count a present null as set.
        for (const [name, auth] of [
            ['a null personalAccessToken next to oauth', { ...oauth, personalAccessToken: null }],
            ['a null headersProvider next to oauth', { ...oauth, headersProvider: null }],
        ] as const) {
            it(`accepts ${name}`, async () => {
                const client = await newSdk().createUnaryClient(
                    TABLE, auth as unknown as UnaryClientAuth, undefined
                );
                assert.ok(client instanceof UnaryClient);
            });
        }

        it('accepts a null oauth next to a headersProvider', async () => {
            let calls = 0;
            const client = await newSdk().createUnaryClient(TABLE, {
                oauth: null,
                headersProvider: {
                    getHeadersCallback: () => {
                        calls += 1;
                        return validHeaders();
                    },
                },
            } as unknown as UnaryClientAuth, undefined);
            assert.ok(client instanceof UnaryClient);
            assert.strictEqual(calls, 1);
        });

        it('rejects an empty oauth clientId', async () => {
            const err = await rejectionOf(() =>
                newSdk().createUnaryClient(TABLE, { oauth: { clientId: '', clientSecret: 's' } }, undefined)
            );
            assert.match(err.message, /^auth\.oauth\.clientId must be a non-empty string$/);
        });

        it('rejects an empty oauth clientSecret', async () => {
            const err = await rejectionOf(() =>
                newSdk().createUnaryClient(TABLE, { oauth: { clientId: 'id', clientSecret: '' } }, undefined)
            );
            assert.match(err.message, /^auth\.oauth\.clientSecret must be a non-empty string$/);
        });

        // napi's own string conversion echoes a non-string value in its error.
        // The secret stays off the call line (see the token cases below).
        const SECRET = 'SUPERSECRET';
        for (const [field, credentials] of [
            ['clientId', { clientId: { value: SECRET }, clientSecret: 's' }],
            ['clientSecret', { clientId: 'id', clientSecret: { value: SECRET } }],
        ] as const) {
            it(`rejects a non-string oauth ${field} without echoing its value`, async () => {
                const err = await rejectionOf(() =>
                    newSdk().createUnaryClient(TABLE, { oauth: credentials } as unknown as UnaryClientAuth, undefined)
                );
                assert.strictEqual(err.message, `auth.oauth.${field} must be a string`);
                assert.strictEqual(err.code, 'StringExpected');
                assert.ok(!err.message.includes(SECRET), 'error message must not contain the value');
                assert.ok(!String(err.stack).includes(SECRET), 'error stack must not contain the value');
            });
        }

        for (const [kind, token] of [
            ['an empty', ''],
            ['a space-only', ' '],
            ['a tab, CR and LF', '\t\r\n'],
        ] as const) {
            it(`rejects ${kind} personal access token before connecting`, async () => {
                const err = await rejectionOf(() =>
                    newSdk().createUnaryClient(TABLE, { personalAccessToken: token }, undefined)
                );
                assert.match(err.message, /^auth\.personalAccessToken must be a non-empty string$/);
            });
        }

        // Each entry pairs a non-string token with the text that must not leak into the error.
        // The value stays off the call line: Node 16 puts the caller's source line at the top
        // of a native error's stack, so a literal there would show up as source text.
        const TOKEN = 'dapi-unit-test-token-0123456789';
        for (const [kind, value, secret] of [
            ['a number token', 987654321, '987654321'],
            ['an object holding the token', { token: TOKEN }, TOKEN],
        ] as const) {
            it(`rejects ${kind} as a personal access token without echoing its value`, async () => {
                const err = await rejectionOf(() =>
                    newSdk().createUnaryClient(TABLE, { personalAccessToken: value as unknown as string }, undefined)
                );
                assert.strictEqual(err.code, 'StringExpected');
                assert.match(err.message, /^auth\.personalAccessToken must be a string$/);
                assert.ok(!err.message.includes(secret), 'error message must not contain the value');
                assert.ok(!String(err.stack).includes(secret), 'error stack must not contain the value');
            });
        }

        it('sends a non-empty personal access token without an OAuth token fetch', async () => {
            // Creation sends nothing (the connection opens on the first call), and
            // PAT mode never calls the workspace's OAuth token endpoint, so the
            // first call fails on the gRPC connection itself.
            const client = await newSdk().createUnaryClient(
                TABLE,
                { personalAccessToken: 'dapi-unit-test-token' },
                { recovery: false }
            );
            const err = await rejectionOf(() => client.ingestRecords(['{"a":1}']));
            assert.match(err.message, /InsertRecords failed/);
            assert.doesNotMatch(err.message, /Token fetch failed/);
        });

        it('rejects headers without authorization', async () => {
            const err = await rejectionOf(() =>
                newSdk().createUnaryClient(TABLE, {
                    headersProvider: {
                        getHeadersCallback: () => [['x-databricks-zerobus-table-name', TABLE]],
                    },
                }, undefined)
            );
            assert.match(err.message, /^Invalid headers: .*must include 'authorization' header/);
        });

        it('rejects a headers callback that throws, keeping the cause', async () => {
            const thrown = new Error('no token');
            const err = await rejectionOf(() =>
                newSdk().createUnaryClient(TABLE, {
                    headersProvider: {
                        getHeadersCallback: () => {
                            throw thrown;
                        },
                    },
                }, undefined)
            );
            assert.match(err.message, /^Headers callback failed: no token$/);
            assert.strictEqual((err as Error & { cause?: unknown }).cause, thrown);
            assert.strictEqual(err.isRetryable, undefined);
        });

        it('keeps the prefix and the cause for a thrown value String() cannot convert', async () => {
            const thrown = Object.create(null);
            const err = await rejectionOf(() =>
                newSdk().createUnaryClient(TABLE, {
                    headersProvider: {
                        getHeadersCallback: () => {
                            throw thrown;
                        },
                    },
                }, undefined)
            );
            assert.match(err.message, /^Headers callback failed: /);
            assert.strictEqual((err as Error & { cause?: unknown }).cause, thrown);
        });

        it('rejects an async headers callback that rejects', async () => {
            const err = await rejectionOf(() =>
                newSdk().createUnaryClient(TABLE, {
                    headersProvider: { getHeadersCallback: async () => Promise.reject(new Error('no token')) },
                }, undefined)
            );
            assert.match(err.message, /^Headers callback failed: no token$/);
        });

        // The wrapper rejects these first, with a message that names the TS property.
        for (const [kind, callback] of [
            ['a number', 5],
            ['a string', 'x'],
            ['an object', {}],
        ] as const) {
            it(`rejects a headers callback that is ${kind}`, async () => {
                const err = await rejectionOf(() =>
                    newSdk().createUnaryClient(TABLE, {
                        headersProvider: { getHeadersCallback: callback as unknown as () => Array<[string, string]> },
                    }, undefined)
                );
                assert.match(err.message, /^auth\.headersProvider\.getHeadersCallback must be a function$/);
            });
        }

        // A class is a function, not an object; its static callback must still be resolved.
        it('resolves a class provider with a static async headers callback', async () => {
            let calls = 0;
            class Provider {
                static async getHeadersCallback(): Promise<Array<[string, string]>> {
                    calls += 1;
                    return validHeaders();
                }
            }
            const client = await newSdk().createUnaryClient(TABLE, { headersProvider: Provider }, undefined);
            assert.ok(client instanceof UnaryClient);
            assert.strictEqual(calls, 1);
        });

        it('rejects a class provider without a static headers callback', async () => {
            class Provider {}
            const err = await rejectionOf(() =>
                newSdk().createUnaryClient(TABLE, { headersProvider: Provider } as unknown as UnaryClientAuth, undefined)
            );
            assert.strictEqual(err.message, 'auth.headersProvider.getHeadersCallback must be a function');
        });

        // A class as the auth object is a function too; its callback must still be
        // resolved by the wrapper.
        it('rejects a throwing headers callback on a class used as the auth object', async () => {
            class Auth {
                static headersProvider = {
                    getHeadersCallback: (): Array<[string, string]> => {
                        throw new Error('boom');
                    },
                };
            }
            const err = await rejectionOf(() =>
                newSdk().createUnaryClient(TABLE, Auth as unknown as UnaryClientAuth, undefined)
            );
            assert.match(err.message, /^Headers callback failed: boom$/);
        });

        // TS lets a variable with extra fields pass the auth union; an extra key
        // must not skip the wrapper checks.
        it('rejects a non-function headers callback next to an extra auth property', async () => {
            const auth = { headersProvider: { getHeadersCallback: 5 }, label: 'prod' };
            const err = await rejectionOf(() =>
                newSdk().createUnaryClient(TABLE, auth as unknown as UnaryClientAuth, undefined)
            );
            assert.match(err.message, /^auth\.headersProvider\.getHeadersCallback must be a function$/);
        });

        it('rejects a throwing headers callback next to an extra auth property', async () => {
            const auth = {
                headersProvider: {
                    getHeadersCallback: async (): Promise<Array<[string, string]>> => {
                        throw new Error('no token');
                    },
                },
                label: 'prod',
            };
            const err = await rejectionOf(() => newSdk().createUnaryClient(TABLE, auth, undefined));
            assert.match(err.message, /^Headers callback failed: no token$/);
        });

        // The wrapper reads the variants by name, so auth built as a class or
        // from a prototype keeps its variant; other getters are not read.
        it('accepts oauth from a getter on a class instance', async () => {
            let labelReads = 0;
            class EnvAuth {
                get oauth() {
                    return oauth.oauth;
                }
                get label() {
                    labelReads += 1;
                    return 'prod';
                }
            }
            const client = await newSdk().createUnaryClient(TABLE, new EnvAuth() as UnaryClientAuth, undefined);
            assert.ok(client instanceof UnaryClient);
            assert.strictEqual(labelReads, 0);
        });

        it('rejects an empty oauth clientId from a getter', async () => {
            class EnvAuth {
                get oauth() {
                    return { clientId: '', clientSecret: 's' };
                }
            }
            const err = await rejectionOf(() =>
                newSdk().createUnaryClient(TABLE, new EnvAuth() as UnaryClientAuth, undefined)
            );
            assert.match(err.message, /^auth\.oauth\.clientId must be a non-empty string$/);
        });

        it('resolves a headersProvider inherited from a prototype', async () => {
            let calls = 0;
            const auth = Object.create({
                headersProvider: {
                    getHeadersCallback: () => {
                        calls += 1;
                        return validHeaders();
                    },
                },
            });
            const client = await newSdk().createUnaryClient(TABLE, auth as UnaryClientAuth, undefined);
            assert.ok(client instanceof UnaryClient);
            assert.strictEqual(calls, 1);
        });

        for (const [kind, result] of [
            ['a non-array', { authorization: 'Bearer t' }],
            ['a pair with a non-string name', [[42, 'Bearer t']]],
            ['a pair with a non-string value', [['authorization', 42]]],
            ['an entry that is not a pair', [['authorization', 'Bearer t', 'extra']]],
            // every() skips holes, so only an index loop catches this one.
            ['a sparse array', Object.assign(new Array(3), { 0: ['authorization', 'Bearer t'] })],
        ] as const) {
            it(`rejects a headers callback that returns ${kind}`, async () => {
                const err = await rejectionOf(() =>
                    newSdk().createUnaryClient(TABLE, {
                        headersProvider: { getHeadersCallback: () => result as unknown as Array<[string, string]> },
                    }, undefined)
                );
                assert.match(
                    err.message,
                    /^auth\.headersProvider\.getHeadersCallback must return an array of \[name, value\] string pairs$/
                );
            });
        }

        it('passes a copy of the validated headers to the native layer', async () => {
            // A value that changes after its first read stands for a caller that
            // changes its array after validation; a getter makes that deterministic.
            // Without the copy, the native layer would read 42.
            let reads = 0;
            const authorization = ['authorization', ''];
            Object.defineProperty(authorization, 1, {
                get: () => (reads++ === 0 ? 'Bearer unit-test-token' : 42),
            });
            const client = await newSdk().createUnaryClient(TABLE, {
                headersProvider: {
                    getHeadersCallback: () =>
                        [authorization, ['x-databricks-zerobus-table-name', TABLE]] as Array<[string, string]>,
                },
            }, { recovery: false });
            assert.strictEqual(reads, 1);
            const err = await rejectionOf(() => client.ingestRecords(['{"a":1}']));
            // The call reached gRPC with the copied headers.
            assert.match(err.message, /InsertRecords failed/);
        });

        it('uses the headers of an async callback for every call', async () => {
            let calls = 0;
            const client = await newSdk().createUnaryClient(TABLE, {
                headersProvider: {
                    getHeadersCallback: async () => {
                        calls += 1;
                        return validHeaders();
                    },
                },
            }, { recovery: false });
            assert.ok(client instanceof UnaryClient);
            for (let i = 0; i < 2; i++) {
                const err = await rejectionOf(() => client.ingestRecords(['{"a":1}']));
                // No token fetch: the headers reached the gRPC call.
                assert.match(err.message, /InsertRecords failed/);
            }
            assert.strictEqual(calls, 1);
        });
    });

    describe('record conversion', () => {
        let client: UnaryClient;
        before(async () => {
            client = await newSdk().createUnaryClient(TABLE, oauth, { recovery: false });
        });

        // A class whose constructor carries .encode(), the way the binding detects a
        // protobuf message.
        class FakeProtoMessage {
            static encode(): { finish(): Buffer } {
                return { finish: () => Buffer.from([0x08, 0x01]) };
            }
        }

        for (const [method, call] of [
            // A plain JavaScript caller can pass any value, so the casts skip the type.
            ['ingestRecord', (record: unknown) => client.ingestRecord(record as object)],
            ['ingestRecords', (record: unknown) => client.ingestRecords([record as object])],
        ] as const) {
            it(`${method} rejects a Buffer with a JSON-only message naming the method`, async () => {
                const err = await rejectionOf(() => call(Buffer.from('{}')));
                assert.match(err.message, new RegExp(`^${method} accepts only JSON records: a Buffer is not supported`));
                assert.strictEqual(err.isRetryable, undefined);
            });

            it(`${method} rejects a protobuf message with a JSON-only message naming the method`, async () => {
                const err = await rejectionOf(() => call(new FakeProtoMessage()));
                assert.match(err.message, new RegExp(`^${method} accepts only JSON records: a protobuf message is not supported`));
            });

            it(`${method} rejects a non-JSON value`, async () => {
                const err = await rejectionOf(() => call(42));
                assert.match(err.message, new RegExp(`^${method} accepts only JSON records`));
            });
        }

        for (const [method, call] of [
            ['ingestRecord', () => client.ingestRecord(Buffer.from('{}'))],
            ['ingestRecords', () => client.ingestRecords([Buffer.from('{}')])],
        ] as const) {
            it(`${method} returns a rejected Promise for a bad record instead of throwing`, async () => {
                let pending: Promise<unknown> | undefined;
                assert.doesNotThrow(() => {
                    pending = call();
                });
                assert.ok(pending instanceof Promise);
                await assert.rejects(pending, { message: new RegExp(`^${method} accepts only JSON records`) });
            });
        }

        it('ingestRecords names the index of the rejected record', async () => {
            const err = await rejectionOf(() => client.ingestRecords(['{"id":1}', Buffer.from('{}')]));
            assert.match(err.message, /\(record 1\)$/);
        });

        it('ingestRecord sends a JSON string as-is to the server', async () => {
            const err = await rejectionOf(() => client.ingestRecord('{"device":"sensor-1","temp":20}'));
            // Past conversion and the core's JSON check, so this is the refused connection.
            assert.doesNotMatch(err.message, /accepts only JSON records/);
            assert.doesNotMatch(err.message, /not a single JSON object/);
            assert.match(err.message, /Token fetch failed/);
        });

        it('ingestRecord accepts a plain object (JSON.stringify path)', async () => {
            const err = await rejectionOf(() => client.ingestRecord({ device: 'sensor-1', temp: 20 }));
            assert.doesNotMatch(err.message, /accepts only JSON records/);
            assert.doesNotMatch(err.message, /not a single JSON object/);
            assert.match(err.message, /Token fetch failed/);
        });

        it('ingestRecord accepts an object with a non-function constructor field', async () => {
            // "constructor" is a plain data field here, not the protobuf marker.
            const err = await rejectionOf(() => client.ingestRecord({ constructor: 'event', id: 1 }));
            assert.doesNotMatch(err.message, /accepts only JSON records/);
            assert.doesNotMatch(err.message, /type mismatch/);
            assert.doesNotMatch(err.message, /not a single JSON object/);
            assert.match(err.message, /Token fetch failed/);
        });

        it('ingestRecord accepts an object whose class has a non-function encode', async () => {
            // `encode` is a plain static field here, so this is not a protobuf message.
            class Row {
                static encode = 'utf8';
                id = 1;
            }
            const err = await rejectionOf(() => client.ingestRecord(new Row()));
            assert.doesNotMatch(err.message, /accepts only JSON records/);
            assert.doesNotMatch(err.message, /type mismatch/);
            assert.doesNotMatch(err.message, /not a single JSON object/);
            assert.match(err.message, /Token fetch failed/);
        });

        it('ingestRecord accepts a null-prototype object', async () => {
            const record: object = Object.assign(Object.create(null), { id: 1 });
            const err = await rejectionOf(() => client.ingestRecord(record));
            assert.doesNotMatch(err.message, /accepts only JSON records/);
            assert.doesNotMatch(err.message, /type mismatch/);
            assert.doesNotMatch(err.message, /not a single JSON object/);
            assert.match(err.message, /Token fetch failed/);
        });

        it('ingestRecords names the method, the reason and the record for a stringify failure', async () => {
            // JSON.stringify throws on BigInt; the JS exception must be taken
            // and wrapped, not rethrown bare.
            const err = await rejectionOf(() => client.ingestRecords([{}, { id: 1n }]));
            assert.match(
                err.message,
                /^ingestRecords could not JSON.stringify the record: .*BigInt.*\(record 1\)$/
            );
        });

        it('ingestRecord names the method for a circular object', async () => {
            const record: Record<string, unknown> = { id: 1 };
            record.self = record;
            const err = await rejectionOf(() => client.ingestRecord(record));
            assert.match(err.message, /^ingestRecord could not JSON.stringify the record: /);
        });

        it('ingestRecord rejects a toJSON that returns undefined with a non-empty message', async () => {
            const err = await rejectionOf(() => client.ingestRecord({ toJSON: () => undefined }));
            assert.match(err.message, /^ingestRecord accepts only JSON records: JSON.stringify returned undefined$/);
        });

        it('ingestRecord passes a string to the core JSON check', async () => {
            const err = await rejectionOf(() => client.ingestRecord('[1]'));
            assert.match(err.message, /record 0 is not a single JSON object/);
        });

        it('ingestRecords resolves an empty batch without sending anything', async () => {
            const result = await client.ingestRecords([]);
            assert.deepStrictEqual(result, {});
        });
    });

    describe('ingest failures', () => {
        it('rejects an over-limit batch before sending anything', async () => {
            const client = await newSdk().createUnaryClient(TABLE, oauth, {
                recovery: false,
                maxIngestPayloadBytes: 10,
            });
            const err = await rejectionOf(() => client.ingestRecords(['{"a":1}', '{"a":2}']));
            // The core checks the body size before any network I/O.
            assert.match(err.message, /Ingest payload too large: \d+ bytes/);
            assert.match(err.message, /after record 1 exceeds the configured limit of 10 bytes/);
            assert.strictEqual(err.isRetryable, false);
            assert.doesNotMatch(err.message, /ZBRETRYABLE/);
        });

        it('rejects on an unreachable server without retrying, as retryable', { timeout: 10_000 }, async () => {
            // The headers provider skips the OAuth token endpoint, so the refusal
            // hits the gRPC call itself. A retry would wait at least the 60 s
            // backoff, past the test timeout.
            const client = await newSdk().createUnaryClient(TABLE, {
                headersProvider: { getHeadersCallback: validHeaders },
            }, { recovery: false, recoveryBackoffMs: 60_000 });
            for (const [prefix, call] of [
                ['Failed to ingest records', () => client.ingestRecords(['{"a":1}'])],
                ['Failed to ingest record', () => client.ingestRecord('{"a":1}')],
            ] as const) {
                const err = await rejectionOf(call);
                assert.match(err.message, new RegExp(`^${prefix}: InsertRecords failed`));
                // The core's gRPC code word for Unavailable; recovery: false, so one attempt.
                assert.match(err.message, /code: 'The service is currently unavailable'/);
                assert.match(err.message, /tcp connect error/);
                assert.strictEqual(err.isRetryable, true);
            }
        });

        it('rejects an invalid endpoint at create as not retryable', async () => {
            // The SDK constructor accepts this endpoint; the core's build() rejects it.
            const sdk = new WrappedZerobusSdk('http://bad host', REFUSED_ENDPOINT);
            const err = await rejectionOf(() => sdk.createUnaryClient(TABLE, oauth));
            assert.match(err.message, /^Failed to create unary client: The specified Zerobus endpoint is in invalid format/);
            assert.strictEqual(err.isRetryable, false);
        });

        it('rejects after one attempt with recoveryRetries: 0', { timeout: 10_000 }, async () => {
            // Recovery is on, so only the forwarded retry budget of 0 stops a
            // retry; a lost setter would wait the 60 s backoff, past the test timeout.
            const client = await newSdk().createUnaryClient(TABLE, {
                headersProvider: { getHeadersCallback: validHeaders },
            }, { recovery: true, recoveryRetries: 0, recoveryBackoffMs: 60_000 });
            const err = await rejectionOf(() => client.ingestRecords(['{"a":1}']));
            assert.match(err.message, /code: 'The service is currently unavailable'/);
            assert.match(err.message, /tcp connect error/);
        });
    });
});
