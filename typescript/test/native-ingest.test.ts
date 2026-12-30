import { describe, it } from 'node:test';
import * as assert from 'node:assert';
import * as http2 from 'node:http2';
import type { AddressInfo } from 'node:net';
import { RecordType, ZerobusSdk } from '../index';
import { ZerobusSdk as WrappedZerobusSdk } from '../wrapper';
import type { ZerobusSdkError } from '../wrapper';

describe('Native ingest errors', () => {
    it('keeps the Avro batch limit equal to the core default', () => {
        const native = require('../index');
        assert.strictEqual(typeof native.testingDefaultMaxIngestPayloadBytes, 'function', 'native ingest tests require a testing build');
        assert.strictEqual(require('../avro').MAX_INGEST_PAYLOAD_BYTES, native.testingDefaultMaxIngestPayloadBytes());
    });

    it('carries core retryability on all ingest methods', { timeout: 15_000 }, async () => {
        assert.strictEqual(typeof require('../index').testingBuild, 'function', 'native ingest tests require a testing build');
        const server = http2.createServer();
        const sessions = new Set<http2.ServerHttp2Session>();
        server.on('session', (session) => {
            sessions.add(session);
            session.on('close', () => sessions.delete(session));
        });
        server.on('stream', (call) => {
            call.respond({ ':status': 200, 'content-type': 'application/grpc' }, { waitForTrailers: true });
            call.once('data', () => {
                // gRPC create-stream response with stream ID "test".
                call.write(Buffer.from([0, 0, 0, 0, 8, 10, 6, 10, 4, 116, 101, 115, 116]));
                call.resume();
            });
            call.on('wantTrailers', () => call.sendTrailers({ 'grpc-status': '0' }));
            call.on('end', () => call.end());
        });
        await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
        const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
        try {
            for (const Sdk of [ZerobusSdk, WrappedZerobusSdk]) {
                const sdk = new Sdk(url, url, { noTls: true } as any);
                const stream = await sdk.createStream(
                    { tableName: 'c.s.t' }, '', '',
                    { recordType: RecordType.Json, noAuth: true, recovery: false } as any
                );
                try {
                    for (const method of ['ingestRecord', 'ingestRecords', 'ingestRecordOffset', 'ingestRecordsOffset'] as const) {
                        const payload = Buffer.from([1]); // Proto bytes on a JSON stream fail in the core.
                        const result = method.includes('Records')
                            ? stream[method]([payload] as any)
                            : stream[method](payload as any);
                        await assert.rejects(result, (err: ZerobusSdkError & { code?: string }) => {
                            assert.strictEqual(err.code, 'GenericFailure');
                            assert.strictEqual(err.isRetryable, false);
                            assert.match(err.message, /[Rr]ecord type/);
                            assert.doesNotMatch(err.message, /ZBRETRYABLE/);
                            return true;
                        });
                    }
                } finally {
                    await stream.close();
                }
            }
        } finally {
            for (const session of sessions) session.destroy();
            server.close();
        }
    });

    it('marks ingest on a failed stream retryable', { timeout: 15_000 }, async () => {
        assert.strictEqual(typeof require('../index').testingBuild, 'function', 'native ingest tests require a testing build');
        const server = http2.createServer();
        const sessions = new Set<http2.ServerHttp2Session>();
        server.on('session', (session) => {
            sessions.add(session);
            session.on('close', () => sessions.delete(session));
        });
        server.on('stream', (call) => {
            call.respond({ ':status': 200, 'content-type': 'application/grpc' }, { waitForTrailers: true });
            let created = false;
            let failed = false;
            let pending = Buffer.alloc(0);
            call.on('data', (chunk: Buffer) => {
                if (failed) return;
                pending = Buffer.concat([pending, chunk]);
                while (pending.length >= 5) {
                    const frameLength = 5 + pending.readUInt32BE(1);
                    if (pending.length < frameLength) break;
                    pending = pending.subarray(frameLength);
                    if (!created) {
                        created = true;
                        call.write(Buffer.from([0, 0, 0, 0, 8, 10, 6, 10, 4, 116, 101, 115, 116]));
                    } else {
                        failed = true;
                        call.end();
                        break;
                    }
                }
            });
            call.on('wantTrailers', () => call.sendTrailers({ 'grpc-status': '14' }));
        });
        await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
        const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
        try {
            const sdk = new ZerobusSdk(url, url, { noTls: true } as any);
            const stream = await sdk.createStream(
                { tableName: 'c.s.t' }, '', '',
                { recordType: RecordType.Json, noAuth: true, recovery: false } as any
            );
            try {
                await stream.ingestRecordOffset('{}');
                await assert.rejects(stream.flush());
                await assert.rejects(stream.ingestRecordOffset('{}'), (err: ZerobusSdkError & { code?: string }) => {
                    assert.strictEqual(err.code, 'GenericFailure');
                    assert.strictEqual(err.isRetryable, true);
                    assert.doesNotMatch(err.message, /ZBRETRYABLE/);
                    return true;
                });
            } finally {
                await stream.close().catch(() => {});
            }
        } finally {
            for (const session of sessions) session.destroy();
            server.close();
        }
    });

    it('stops converting a batch at the first record over the payload limit', { timeout: 15_000 }, async () => {
        assert.strictEqual(typeof require('../index').testingBuild, 'function', 'native ingest tests require a testing build');
        const server = http2.createServer();
        const sessions = new Set<http2.ServerHttp2Session>();
        server.on('session', (session) => {
            sessions.add(session);
            session.on('close', () => sessions.delete(session));
        });
        server.on('stream', (call) => {
            call.respond({ ':status': 200, 'content-type': 'application/grpc' }, { waitForTrailers: true });
            call.once('data', () => {
                // gRPC create-stream response with stream ID "test".
                call.write(Buffer.from([0, 0, 0, 0, 8, 10, 6, 10, 4, 116, 101, 115, 116]));
                call.resume();
            });
            call.on('wantTrailers', () => call.sendTrailers({ 'grpc-status': '0' }));
            call.on('end', () => call.end());
        });
        await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
        const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
        try {
            const sdk = new ZerobusSdk(url, url, { noTls: true } as any);
            const stream = await sdk.createStream(
                { tableName: 'c.s.t' }, '', '',
                { recordType: RecordType.Json, noAuth: true, recovery: false } as any
            );
            try {
                // Each record is 1,048,587 bytes of JSON. The core's default limit is
                // 10,420,224 bytes, so record 9 takes the batch over it.
                const big = { data: 'x'.repeat(1024 * 1024) };
                for (const method of ['ingestRecordsOffset', 'ingestRecords'] as const) {
                    let conversions = 0;
                    const record = { toJSON: () => { conversions += 1; return big; } };
                    const records = Array.from({ length: 20 }, () => record);
                    await assert.rejects(stream[method](records as any), (err: ZerobusSdkError) => {
                        assert.match(
                            err.message,
                            /Ingest payload too large: 10485870 bytes after record 9 exceeds the configured limit of 10420224 bytes/
                        );
                        assert.strictEqual(err.isRetryable, false);
                        return true;
                    });
                    assert.strictEqual(conversions, 10, method);
                }
            } finally {
                await stream.close();
            }
        } finally {
            for (const session of sessions) session.destroy();
            server.close();
        }
    });
});
