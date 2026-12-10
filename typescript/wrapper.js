/* tslint:disable */
/* eslint-disable */
'use strict';

// Public entry point: a thin JS wrapper over the native NAPI binding that encodes Avro
// record objects before ingest and forwards everything else unchanged.

const native = require('./index.js');
const { makeEncoder } = require('./avro.js');

// An SDK error's message is tagged by the native layer with "ZBRETRYABLE:<0|1> " encoding the
// Rust core's is_retryable() verdict (see `sdk_error`/`RETRYABLE_MARKER_PREFIX` in src/lib.rs).
// napi can only carry a message and a status code across an async rejection, so retryability
// rides the message; here we strip the marker, restore the original message, and expose the
// flag as `err.isRetryable`. Keep this literal in sync with src/lib.rs. Errors without the
// marker (argument/shape errors, a closed stream, SDK construction) are left untouched.
const RETRYABLE_MARKER = /^ZBRETRYABLE:([01]) ([\s\S]*)$/;
const NATIVE_STREAM = Symbol('zerobusNativeStream');

function normalizeSdkError(err) {
  if (err instanceof Error && typeof err.message === 'string') {
    const match = RETRYABLE_MARKER.exec(err.message);
    if (match) {
      err.message = match[2];
      err.isRetryable = match[1] === '1';
    }
  }
  return err;
}

// Attach retryability to a native call's rejection without changing its resolved value. The
// reject handler is hoisted (not a per-call closure) so a successful ingest adds only the `.then`;
// building the flagged error at the native reject site would avoid even that, but napi cannot
// carry a property across an async rejection.
function rethrowSdkError(err) {
  throw normalizeSdkError(err);
}
function withRetryable(promise) {
  return promise.then(undefined, rethrowSdkError);
}

// Wrap a native stream so every method's rejection carries `isRetryable`. A Proxy keeps the
// native prototype, so `instanceof` and the synchronous getters (isClosed, tableName) still
// work; each method is bound to the native object and its promise is normalized. `recreate*`
// reads NATIVE_STREAM to pass the native handle back to the binding.
function wrapStreamErrors(nativeStream) {
  return new Proxy(nativeStream, {
    get(target, prop) {
      if (prop === NATIVE_STREAM) return target;
      const value = Reflect.get(target, prop, target);
      if (typeof value !== 'function') return value;
      return function (...args) {
        const result = value.apply(target, args);
        return result && typeof result.then === 'function' ? withRetryable(result) : result;
      };
    },
  });
}

class ZerobusStream {
  constructor(nativeStream, avroEncoder) {
    this._native = nativeStream;
    this._avro = avroEncoder || null;
  }
  _encode(payload) {
    return this._avro === null ? payload : this._avro.encode(payload);
  }
  _encodeBatch(payloads) {
    return this._avro === null ? payloads : this._avro.encodeBatch(payloads);
  }
  /** @deprecated Use ingestRecordOffset(). */
  ingestRecord(payload) { return withRetryable(this._native.ingestRecord(this._encode(payload))); }
  /** @deprecated Use ingestRecordsOffset(). */
  ingestRecords(records) { return withRetryable(this._native.ingestRecords(this._encodeBatch(records))); }
  ingestRecordOffset(payload) { return withRetryable(this._native.ingestRecordOffset(this._encode(payload))); }
  ingestRecordsOffset(records) { return withRetryable(this._native.ingestRecordsOffset(this._encodeBatch(records))); }
  waitForOffset(offsetId) { return withRetryable(this._native.waitForOffset(offsetId)); }
  flush() { return withRetryable(this._native.flush()); }
  close() { return withRetryable(this._native.close()); }
  getUnackedRecords() { return withRetryable(this._native.getUnackedRecords()); }
  getUnackedBatches() { return withRetryable(this._native.getUnackedBatches()); }
}

class ZerobusSdk {
  constructor(zerobusEndpoint, unityCatalogUrl, options) {
    this._native = new native.ZerobusSdk(zerobusEndpoint, unityCatalogUrl, options);
  }
  // The Avro writer schema comes from tableProperties.avroSchema (the native layer also
  // forwards it to the server); makeEncoder returns null for non-Avro streams.
  async createStream(tableProperties, clientId, clientSecret, options, headersProvider) {
    const encoder = makeEncoder(tableProperties && tableProperties.avroSchema);
    try {
      const nativeStream = await this._native.createStream(
        tableProperties, clientId, clientSecret, options, headersProvider
      );
      return new ZerobusStream(nativeStream, encoder);
    } catch (err) {
      throw normalizeSdkError(err);
    }
  }
  async recreateStream(stream) {
    try {
      const nativeStream = await this._native.recreateStream(stream._native);
      return new ZerobusStream(nativeStream, stream._avro);
    } catch (err) {
      throw normalizeSdkError(err);
    }
  }
}

class OAuthToken {
  constructor(accessToken, expiresAt) {
    this.accessToken = accessToken;
    this.expiresAt = expiresAt;
  }
  [Symbol.for('nodejs.util.inspect.custom')]() {
    const expiresAt = this.expiresAt === undefined ? 'undefined' : this.expiresAt.toISOString();
    return `OAuthToken { accessToken: '<redacted>', expiresAt: ${expiresAt} }`;
  }
}

async function getToken(workspaceUrl, tableName, clientId, clientSecret, workspaceId) {
  let raw;
  try {
    raw = await native.getToken(workspaceUrl, tableName, clientId, clientSecret, workspaceId);
  } catch (err) {
    throw normalizeSdkError(err);
  }
  const expiresAt = raw.expiresAtMs == null ? undefined : new Date(raw.expiresAtMs);
  return new OAuthToken(raw.accessToken, expiresAt);
}

// Personal access token streams (Private Preview; contract in wrapper.d.ts) are forwarded
// only when the native binding defines the method. A binding built without the `pat-auth`
// Cargo feature defines one that throws an error naming the feature.
if (typeof native.ZerobusSdk.prototype.createStreamWithPersonalAccessToken === 'function') {
  ZerobusSdk.prototype.createStreamWithPersonalAccessToken = async function (tableProperties, token, options) {
    const encoder = makeEncoder(tableProperties && tableProperties.avroSchema);
    try {
      const nativeStream = await this._native.createStreamWithPersonalAccessToken(
        tableProperties, token, options
      );
      return new ZerobusStream(nativeStream, encoder);
    } catch (err) {
      throw normalizeSdkError(err);
    }
  };
}

// Forward Arrow Flight only when the native binding was built with it, so feature
// detection on the wrapper matches the native surface. The returned stream is wrapped so its
// rejections carry `isRetryable` too; recreateArrowStream unwraps to the native handle.
if (typeof native.ZerobusSdk.prototype.createArrowStream === 'function') {
  ZerobusSdk.prototype.createArrowStream = async function (tableProperties, clientId, clientSecret, options) {
    try {
      const nativeStream = await this._native.createArrowStream(tableProperties, clientId, clientSecret, options);
      return wrapStreamErrors(nativeStream);
    } catch (err) {
      throw normalizeSdkError(err);
    }
  };
  ZerobusSdk.prototype.recreateArrowStream = async function (stream) {
    const inner = stream && stream[NATIVE_STREAM] ? stream[NATIVE_STREAM] : stream;
    try {
      const nativeStream = await this._native.recreateArrowStream(inner);
      return wrapStreamErrors(nativeStream);
    } catch (err) {
      throw normalizeSdkError(err);
    }
  };
}

// Explicit named exports: Node's ESM interop finds a CommonJS module's named exports by
// scanning for `module.exports.X = ...`, which it cannot do through `Object.assign`.
module.exports.RecordType = native.RecordType;
module.exports.ZerobusError = native.ZerobusError;
module.exports.IpcCompressionType = native.IpcCompressionType;
module.exports.ArrowDataType = native.ArrowDataType;
module.exports.ZerobusArrowStream = native.ZerobusArrowStream;
module.exports.ZerobusSdk = ZerobusSdk;
module.exports.ZerobusStream = ZerobusStream;
module.exports.OAuthToken = OAuthToken;
module.exports.getToken = getToken;
