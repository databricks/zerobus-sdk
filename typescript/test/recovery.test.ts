import { describe, it } from 'node:test';
import * as assert from 'node:assert';
import * as http2 from 'node:http2';
import type { AddressInfo } from 'node:net';
import { RecordType, ZerobusSdk } from '../wrapper';
import type { StreamConfigurationOptions, ZerobusSdkError, ZerobusSdkOptions } from '../wrapper';
import { ingestWithRecovery } from '../examples/json/recovery';

// Drives the real SDK through ingestWithRecovery() against a mock gRPC server that injects
// the failures a real endpoint never would. This verifies the SDK-boundary behavior the
// recovery relies on (flush() surfacing the real cause, a failed stream reporting retryable,
// recreateStream() replaying onto a fresh stream), not just the control flow.

// gRPC frame: 1 byte flag (0) + 4 byte BE length + message bytes.
function grpcFrame(msg: Buffer): Buffer {
    const head = Buffer.alloc(5);
    head.writeUInt32BE(msg.length, 1);
    return Buffer.concat([head, msg]);
}
function varint(n: number): Buffer {
    const out: number[] = [];
    let v = n;
    do {
        let b = v & 0x7f;
        v = Math.floor(v / 128);
        if (v) b |= 0x80;
        out.push(b);
    } while (v);
    return Buffer.from(out);
}
// EphemeralStreamResponse{ ingest_record_response{ durability_ack_up_to_offset: n } }
function ackUpTo(n: number): Buffer {
    const inner = Buffer.concat([Buffer.from([0x08]), varint(n)]);
    const outer = Buffer.concat([Buffer.from([0x12]), varint(inner.length), inner]);
    return grpcFrame(outer);
}
// EphemeralStreamResponse{ create_stream_response{ stream_id: "test" } }
const CREATE_RESP = Buffer.from([0, 0, 0, 0, 8, 10, 6, 10, 4, 116, 101, 115, 116]);

function readVarint(buf: Buffer, pos: number): [number, number] {
    let shift = 0;
    let val = 0;
    let b: number;
    do {
        b = buf[pos++];
        val += (b & 0x7f) * Math.pow(2, shift);
        shift += 7;
    } while (b & 0x80);
    return [val, pos];
}
// EphemeralStreamRequest{ ingest_record (field 2): IngestRecordRequest{ offset_id (field 1) } }.
function parseIngestOffset(msg: Buffer): number | null {
    if (msg[0] !== 0x12) return null;
    const [innerLen, start] = readVarint(msg, 1);
    const end = start + innerLen;
    let pos = start;
    while (pos < end) {
        const tag = msg[pos++];
        const field = tag >> 3;
        const wire = tag & 7;
        if (field === 1 && wire === 0) return readVarint(msg, pos)[0];
        if (wire === 0) pos = readVarint(msg, pos)[1];
        else if (wire === 2) {
            const [len, p] = readVarint(msg, pos);
            pos = p + len;
        } else return null;
    }
    return null;
}

type Decision = 'ack' | 'hang' | { fail: string };

interface Mock {
    url: string;
    callCount: () => number;
    received: (callIndex: number) => number[]; // offset_ids the given call received
    userAgent: (callIndex: number) => string | undefined; // the given call's user-agent header
    stop: () => void;
}

// plan(callIndex) decides, per gRPC call (stream), what each ingest frame does.
async function startMock(plan: (callIndex: number) => (ingestIndex: number) => Decision): Promise<Mock> {
    const server = http2.createServer();
    const sessions = new Set<http2.ServerHttp2Session>();
    server.on('session', (s) => {
        sessions.add(s);
        s.on('close', () => sessions.delete(s));
    });
    const received: number[][] = [];
    const userAgents: (string | undefined)[] = [];
    let calls = 0;
    server.on('stream', (call, headers) => {
        const callIndex = calls++;
        received[callIndex] = [];
        userAgents[callIndex] = headers['user-agent'];
        const onIngest = plan(callIndex);
        let status = '0';
        let ingestIndex = 0;
        let ended = false;
        let pending = Buffer.alloc(0);
        call.respond({ ':status': 200, 'content-type': 'application/grpc' }, { waitForTrailers: true });
        call.on('wantTrailers', () => call.sendTrailers({ 'grpc-status': status }));
        call.on('data', (chunk: Buffer) => {
            if (ended) return;
            pending = Buffer.concat([pending, chunk]);
            while (pending.length >= 5) {
                const frameLen = 5 + pending.readUInt32BE(1);
                if (pending.length < frameLen) break;
                const msg = pending.subarray(5, frameLen);
                pending = pending.subarray(frameLen);
                if (msg[0] === 0x0a) {
                    call.write(CREATE_RESP);
                    continue;
                }
                const offset = parseIngestOffset(msg);
                if (offset !== null) received[callIndex].push(offset);
                const decision = onIngest(ingestIndex++);
                if (decision === 'ack') call.write(ackUpTo(offset ?? 0));
                else if (decision === 'hang') continue; // accept, never ack: flush times out
                else {
                    status = decision.fail;
                    ended = true;
                    call.end();
                    break;
                }
            }
        });
        call.on('end', () => {
            if (!ended) call.end();
        });
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    return {
        url,
        callCount: () => calls,
        received: (i) => received[i] ?? [],
        userAgent: (i) => userAgents[i],
        stop: () => {
            for (const s of sessions) s.destroy();
            server.close();
        },
    };
}

function newStream(mock: Mock, extraOptions: Record<string, unknown> = {}) {
    const sdk = new ZerobusSdk(mock.url, mock.url, { noTls: true } as any);
    return sdk
        .createStream({ tableName: 'c.s.t' }, '', '', {
            recordType: RecordType.Json,
            noAuth: true,
            recovery: false,
            ...extraOptions,
        } as any)
        .then((stream) => ({ sdk, stream }));
}

const RECORDS = ['{"a":1}', '{"b":2}', '{"c":3}'];

describe('applicationName', () => {
    it('is appended to the user-agent header the server receives', { timeout: 15_000 }, async () => {
        const mock = await startMock(() => () => 'ack');
        try {
            // `noTls` and `noAuth` exist only in the testing build, so they extend the public
            // option types; `applicationName` is checked against `ZerobusSdkOptions`.
            const sdkOptions: ZerobusSdkOptions & { noTls: boolean } = {
                noTls: true,
                applicationName: 'my-app/1.0',
            };
            const sdk = new ZerobusSdk(mock.url, mock.url, sdkOptions);
            const streamOptions: StreamConfigurationOptions & { noAuth: boolean } = {
                recordType: RecordType.Json,
                noAuth: true,
                recovery: false,
            };
            const stream = await sdk.createStream({ tableName: 'c.s.t' }, '', '', streamOptions);
            await stream.close();
            const userAgent = mock.userAgent(0) ?? '';
            assert.match(userAgent, /^zerobus-sdk-ts\/\S+ my-app\/1\.0( |$)/, userAgent);
        } finally {
            mock.stop();
        }
    });
});

describe('ingestWithRecovery against a mock gRPC server', () => {
    it('requires a testing build', () => {
        assert.strictEqual(require('../index').testingBuild(), true, 'run against the testing build');
    });

    it('recovers a transient failure and delivers every record to the replacement', { timeout: 15_000 }, async () => {
        // Call 0 fails with UNAVAILABLE (retryable); the recreated call acks everything.
        const mock = await startMock((call) => (call === 0 ? () => ({ fail: '14' }) : () => 'ack'));
        try {
            const { sdk, stream } = await newStream(mock);
            await ingestWithRecovery(sdk, stream, RECORDS);
            assert.strictEqual(mock.callCount(), 2, 'recovery opens exactly one replacement');
            // recreateStream() replays the unacked prefix and the loop resumes for the rest,
            // so the replacement must receive all three records with no gap or duplicate.
            assert.deepStrictEqual([...mock.received(1)].sort((a, b) => a - b), [0, 1, 2]);
        } finally {
            mock.stop();
        }
    });

    it('throws a terminal failure without recovering', { timeout: 15_000 }, async () => {
        const mock = await startMock(() => () => ({ fail: '3' })); // INVALID_ARGUMENT, terminal
        try {
            const { sdk, stream } = await newStream(mock);
            const err = await ingestWithRecovery(sdk, stream, RECORDS).then(
                () => assert.fail('expected a terminal rejection'),
                (e) => e as ZerobusSdkError,
            );
            assert.strictEqual(err.isRetryable, false);
            assert.strictEqual(mock.callCount(), 1, 'must not recreate on a terminal failure');
        } finally {
            mock.stop();
        }
    });

    it('a later ingest on a failed stream rejects with its terminal cause', { timeout: 15_000 }, async () => {
        // Fail the stream terminally first. The helper's first ingest then rejects with the
        // stored terminal cause (non-retryable) and throws without reaching flush().
        const mock = await startMock(() => () => ({ fail: '3' }));
        try {
            const { sdk, stream } = await newStream(mock);
            await stream.ingestRecordOffset('{"x":0}');
            await assert.rejects(stream.flush());
            const err = await ingestWithRecovery(sdk, stream, RECORDS).then(
                () => assert.fail('expected a terminal rejection'),
                (e) => e as ZerobusSdkError,
            );
            assert.strictEqual(err.isRetryable, false);
            assert.strictEqual(mock.callCount(), 1);
        } finally {
            mock.stop();
        }
    });

    it('reports unconfirmed after exhausting recovery attempts', { timeout: 20_000 }, async () => {
        const mock = await startMock(() => () => ({ fail: '14' })); // every stream fails, retryable
        try {
            const { sdk, stream } = await newStream(mock);
            const err = await ingestWithRecovery(sdk, stream, ['{"a":1}']).then(
                () => assert.fail('expected a retryable rejection'),
                (e) => e as ZerobusSdkError,
            );
            assert.strictEqual(err.isRetryable, true);
            // 1 original stream + MAX_RECOVERY_ATTEMPTS (5) recreations.
            assert.strictEqual(mock.callCount(), 6);
        } finally {
            mock.stop();
        }
    });

    it('rejects a second recreate of the same stream without opening one', { timeout: 15_000 }, async () => {
        // Call 0 fails with UNAVAILABLE; the recreated call acks everything.
        const mock = await startMock((call) => (call === 0 ? () => ({ fail: '14' }) : () => 'ack'));
        try {
            const { sdk, stream } = await newStream(mock);
            await stream.ingestRecordOffset('{"a":1}');
            await assert.rejects(stream.flush());
            const recreated = await sdk.recreateStream(stream);
            await recreated.flush();
            // A second recreate would replay the same record again.
            const err = await sdk.recreateStream(stream).then(
                () => assert.fail('expected the second recreate to reject'),
                (e) => e as ZerobusSdkError,
            );
            assert.strictEqual(err.isRetryable, false);
            assert.match(
                err.message,
                /the stream was already recreated; recreate the stream that recreate returned instead/,
            );
            assert.strictEqual(mock.callCount(), 2, 'the rejected recreate must not open a stream');
            assert.deepStrictEqual(mock.received(1), [0]);
            await recreated.close();
        } finally {
            mock.stop();
        }
    });

    it('reports unconfirmed on a flush timeout without recreating the active stream', { timeout: 15_000 }, async () => {
        const mock = await startMock(() => () => 'hang'); // accept, never ack -> flush times out
        try {
            const { sdk, stream } = await newStream(mock, { flushTimeoutMs: 300 });
            const err = await ingestWithRecovery(sdk, stream, ['{"a":1}']).then(
                () => assert.fail('expected a retryable rejection'),
                (e) => e as ZerobusSdkError,
            );
            assert.strictEqual(err.isRetryable, true);
            assert.strictEqual(mock.callCount(), 1, 'a still-active stream is not recreated');
        } finally {
            mock.stop();
        }
    });
});
