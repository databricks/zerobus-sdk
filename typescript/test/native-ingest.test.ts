import { describe, it } from 'node:test';
import * as assert from 'node:assert';
import * as http2 from 'node:http2';
import type { AddressInfo } from 'node:net';
import { RecordType, ZerobusSdk } from '../index';
import { ZerobusSdk as WrappedZerobusSdk } from '../wrapper';
import type { ZerobusSdkError } from '../wrapper';

const descriptor = require('protobufjs/ext/descriptor');

function readVarint(buf: Buffer, position: number): [number, number] {
    let value = 0;
    let shift = 0;
    let byte: number;
    do {
        byte = buf[position++];
        value += (byte & 0x7f) * 2 ** shift;
        shift += 7;
    } while (byte & 0x80);
    return [value, position];
}

function grpcFrame(message: Buffer): Buffer {
    const header = Buffer.alloc(5);
    header.writeUInt32BE(message.length, 1);
    return Buffer.concat([header, message]);
}

function ackUpTo(offset: number): Buffer {
    const offsetBytes = Buffer.from([0x08, offset]);
    return grpcFrame(Buffer.concat([Buffer.from([0x12, offsetBytes.length]), offsetBytes]));
}

type WireField = { field: number; value: number | Buffer };
type Ingest = { offset: number; kind: 'proto' | 'json'; records: Buffer[]; batch: boolean };

function decodeFields(message: Buffer): WireField[] {
    const fields: WireField[] = [];
    let position = 0;
    while (position < message.length) {
        const [tag, next] = readVarint(message, position);
        position = next;
        if ((tag & 7) === 0) {
            const [value, end] = readVarint(message, position);
            fields.push({ field: tag >> 3, value });
            position = end;
        } else if ((tag & 7) === 2) {
            const [length, start] = readVarint(message, position);
            fields.push({ field: tag >> 3, value: message.subarray(start, start + length) });
            position = start + length;
        } else {
            throw new Error(`Unexpected wire type ${tag & 7}`);
        }
    }
    return fields;
}

function decodeIngest(message: Buffer): Ingest | undefined {
    const outer = decodeFields(message)[0];
    if (!outer || (outer.field !== 2 && outer.field !== 3) || !Buffer.isBuffer(outer.value)) return undefined;
    const batch = outer.field === 3;
    const fields = decodeFields(outer.value);
    const offset = fields.find(({ field }) => field === 1)?.value;
    const record = fields.find(({ field }) => field === 2 || field === 3);
    if (typeof offset !== 'number' || !record || !Buffer.isBuffer(record.value)) return undefined;
    const records = batch
        ? decodeFields(record.value).filter(({ field }) => field === 1).map(({ value }) => {
            assert.ok(Buffer.isBuffer(value));
            return value;
        })
        : [record.value];
    return { offset, kind: record.field === 2 ? 'proto' : 'json', records, batch };
}

async function startAckingMock() {
    const server = http2.createServer();
    const sessions = new Set<http2.ServerHttp2Session>();
    const received: Ingest[][] = [];
    server.on('session', (session) => {
        sessions.add(session);
        session.on('close', () => sessions.delete(session));
    });
    server.on('stream', (call) => {
        const ingests: Ingest[] = [];
        received.push(ingests);
        let pending = Buffer.alloc(0);
        call.respond({ ':status': 200, 'content-type': 'application/grpc' }, { waitForTrailers: true });
        call.on('wantTrailers', () => call.sendTrailers({ 'grpc-status': '0' }));
        call.on('data', (chunk: Buffer) => {
            pending = Buffer.concat([pending, chunk]);
            while (pending.length >= 5) {
                const frameLength = 5 + pending.readUInt32BE(1);
                if (pending.length < frameLength) break;
                const message = pending.subarray(5, frameLength);
                pending = pending.subarray(frameLength);
                if (message[0] === 0x0a) {
                    call.write(Buffer.from([0, 0, 0, 0, 8, 10, 6, 10, 4, 116, 101, 115, 116]));
                    continue;
                }
                const ingest = decodeIngest(message);
                if (ingest) {
                    ingests.push(ingest);
                    call.write(ackUpTo(ingest.offset));
                }
            }
        });
        call.on('end', () => call.end());
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    return {
        url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
        received,
        close() {
            for (const session of sessions) session.destroy();
            server.close();
        },
    };
}

describe('Native ingest errors', () => {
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
                        await assert.rejects(result, (err: ZerobusSdkError) => {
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
                await assert.rejects(stream.ingestRecordOffset('{}'), (err: ZerobusSdkError) => {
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

    it('ingests JSON records with a constructor field, a null prototype, a non-function encode and multibyte text', { timeout: 15_000 }, async () => {
        assert.strictEqual(typeof require('../index').testingBuild, 'function', 'native ingest tests require a testing build');
        const mock = await startAckingMock();
        const constructorRecord = { id: 1, constructor: 'x' };
        const nullPrototypeRecord = Object.assign(Object.create(null) as Record<string, unknown>, { id: 2 });
        const rawJson = ' { "text": "雪😀" } ';
        const textRecord = { text: '雪😀' };
        // A class whose `encode` is not a function is not a protobuf message class.
        class EncodeFieldRow {
            static encode = 'utf8';
            id = 3;
        }
        const encodeFieldRecord = new EncodeFieldRow();
        const expected: Ingest[] = [
            { offset: 0, kind: 'json', records: [Buffer.from(JSON.stringify(constructorRecord))], batch: false },
            { offset: 1, kind: 'json', records: [Buffer.from(JSON.stringify(nullPrototypeRecord))], batch: false },
            { offset: 2, kind: 'json', records: [Buffer.from(rawJson)], batch: false },
            { offset: 3, kind: 'json', records: [Buffer.from(JSON.stringify(textRecord))], batch: false },
            { offset: 4, kind: 'json', records: [Buffer.from(JSON.stringify(constructorRecord)), Buffer.from(JSON.stringify(nullPrototypeRecord))], batch: true },
            { offset: 5, kind: 'json', records: [Buffer.from(JSON.stringify(encodeFieldRecord))], batch: false },
            { offset: 6, kind: 'json', records: [Buffer.from(JSON.stringify(encodeFieldRecord)), Buffer.from(JSON.stringify(constructorRecord))], batch: true },
        ];
        try {
            for (const Sdk of [ZerobusSdk, WrappedZerobusSdk]) {
                const sdk = new Sdk(mock.url, mock.url, { noTls: true } as any);
                const stream = await sdk.createStream(
                    { tableName: 'c.s.t' }, '', '',
                    { recordType: RecordType.Json, noAuth: true, recovery: false } as any
                );
                try {
                    const offsets = [
                        await stream.ingestRecordOffset(constructorRecord),
                        await stream.ingestRecordOffset(nullPrototypeRecord),
                        await stream.ingestRecordOffset(rawJson),
                        await stream.ingestRecordOffset(textRecord),
                        await stream.ingestRecordsOffset([constructorRecord, nullPrototypeRecord]),
                        await stream.ingestRecordOffset(encodeFieldRecord),
                        await stream.ingestRecordsOffset([encodeFieldRecord, constructorRecord]),
                    ];
                    assert.deepStrictEqual(offsets, [0n, 1n, 2n, 3n, 4n, 5n, 6n]);
                    await stream.flush();
                } finally {
                    await stream.close();
                }
            }
            assert.deepStrictEqual(mock.received, [expected, expected]);
        } finally {
            mock.close();
        }
    });

    it('ingests a protobuf message object as encoded bytes', { timeout: 15_000 }, async () => {
        assert.strictEqual(typeof require('../index').testingBuild, 'function', 'native ingest tests require a testing build');
        const mock = await startAckingMock();
        const bytes = Buffer.from([0x08, 0x2a]);
        class Message {
            id = 42;
            static encode(message: Message) {
                assert.strictEqual(this, Message);
                assert.strictEqual(message.id, 42);
                return { finish: () => bytes };
            }
        }
        const descriptorProto = Buffer.from(descriptor.DescriptorProto.encode(descriptor.DescriptorProto.create({
            name: 'Message',
            field: [{ name: 'id', number: 1, label: 1, type: 5 }],
        })).finish()).toString('base64');
        const expected: Ingest[] = [{ offset: 0, kind: 'proto', records: [bytes], batch: false }];
        try {
            for (const Sdk of [ZerobusSdk, WrappedZerobusSdk]) {
                const sdk = new Sdk(mock.url, mock.url, { noTls: true } as any);
                const stream = await sdk.createStream(
                    { tableName: 'c.s.t', descriptorProto }, '', '',
                    { recordType: RecordType.Proto, noAuth: true, recovery: false } as any
                );
                try {
                    assert.strictEqual(await stream.ingestRecordOffset(new Message()), 0n);
                    await stream.flush();
                } finally {
                    await stream.close();
                }
            }
            assert.deepStrictEqual(mock.received, [expected, expected]);
        } finally {
            mock.close();
        }
    });
});
