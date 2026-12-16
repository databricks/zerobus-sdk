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
import {
    ArrowDataType,
    IpcCompressionType,
    ZerobusArrowStream,
    ZerobusSdk,
    RecordType,
    TableProperties,
    StreamConfigurationOptions,
    ArrowStreamConfigurationOptions,
} from '../index';
import { OAuthToken, getToken, ZerobusSdk as WrappedZerobusSdk, ZerobusStream as WrappedZerobusStream } from '../wrapper';
import type { ZerobusSdkError } from '../wrapper';
import { HeadersProvider } from '../src/headers_provider';
import { loadDescriptorProto } from '../utils/descriptor.js';
// AvroEncoder lives in the internal avro.js module; require it directly for tests.
const { AvroEncoder } = require('../avro');

const descriptor = require('protobufjs/ext/descriptor');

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

    describe('createRetries first-open attempts', () => {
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

        async function close(server: net.Server): Promise<void> {
            return new Promise((resolve, reject) => {
                server.close((error) => error ? reject(error) : resolve());
            });
        }

        async function firstOpenAttempts(
            kind: 'json' | 'arrow' | 'pat',
            options: StreamConfigurationOptions & ArrowStreamConfigurationOptions,
            invalidValue = false,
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
                    'grpc-status': invalidValue ? '3' : '14',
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
                const creation = kind === 'json'
                    ? sdk.createStream(
                        { tableName: 'catalog.schema.table' }, '', '',
                        { ...streamOptions, recordType: RecordType.Json },
                        { getHeadersCallback: () => {
                            headerCalls++;
                            return [
                                ['authorization', 'Bearer test-token'],
                                ['x-databricks-zerobus-table-name', 'catalog.schema.table'],
                            ];
                        } },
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
                    invalidValue
                        ? /Invalid argument: createRetries must be an integer between 0 and 4294967295/
                        : /Failed to create (arrow )?stream:.*code: 'The service is currently unavailable', message: "fixture unavailable"/,
                );
                if (kind === 'arrow') {
                    if (invalidValue) assert.strictEqual(tokenRequests, 0, 'invalid options must not request a token');
                    else assert.ok(tokenRequests > 0, 'Arrow must use the local OAuth server');
                }
                if (kind === 'json') {
                    if (invalidValue) assert.strictEqual(headerCalls, 0, 'invalid options must not invoke the headers callback');
                    else assert.ok(headerCalls > 0, 'JSON must invoke the headers callback');
                }
                return requests;
            } finally {
                if (oauth?.listening) await close(oauth);
                for (const session of sessions) session.destroy();
                await close(zerobus);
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
            ['arrow', 'createArrowStream'],
            ['pat', 'createStreamWithPersonalAccessToken'],
        ] as const) {
            for (const testCase of cases) {
                it(`${method} ${testCase.name}`, { timeout: 30_000 }, async () => {
                    assert.strictEqual(await firstOpenAttempts(kind, testCase.options), testCase.attempts);
                });
            }
            for (const testCase of invalidValues) {
                it(`${method} rejects ${testCase.name} createRetries before any requests`, { timeout: 30_000 }, async () => {
                    assert.strictEqual(await firstOpenAttempts(kind, {
                        recovery: true, recoveryRetries: 2, createRetries: testCase.value,
                    }, true), 0);
                });
            }
            for (const value of [null, '2']) {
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

    it('should resolve the packed helper from CommonJS, ESM, and NodeNext', { timeout: 120_000 }, () => {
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
                    `void encoded;\n`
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
                `import { ZerobusSdk, ZerobusStream, RecordType, getToken } from ${JSON.stringify(entry)};
                 if (typeof ZerobusSdk !== 'function') process.exit(1);
                 if (typeof ZerobusStream !== 'function') process.exit(1);
                 if (typeof getToken !== 'function') process.exit(1);
                 if (RecordType.Avro !== 2) process.exit(1);`,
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
        assert.ok(token.expiresAt!.getTime() >= start + 3600_000);
        assert.ok(token.expiresAt!.getTime() <= end + 3600_000);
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

    async function rejectionOf(call: () => Promise<unknown>): Promise<ZerobusSdkError & { code?: string }> {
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

            it('rejects an empty token before connecting', async () => {
                const err = await rejectionOf(() =>
                    newSdk().createStreamWithPersonalAccessToken(tableProperties, '', options)
                );
                assert.match(err.message, /personal access token must not be empty/);
                if (entry === 'wrapper') {
                    // The core rejects an empty token with InvalidArgument, so the wrapper
                    // must decode the cold-path marker into isRetryable: false.
                    assert.strictEqual(err.isRetryable, false);
                    assert.doesNotMatch(err.message, /ZBRETRYABLE/);
                }
            });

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
