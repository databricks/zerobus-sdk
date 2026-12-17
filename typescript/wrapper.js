/* tslint:disable */
/* eslint-disable */
'use strict';

// Public entry point: a thin JS wrapper over the native NAPI binding that encodes Avro
// record objects before ingest and forwards everything else unchanged.

const native = require('./index.js');
const { makeEncoder } = require('./avro.js');

// Some native async paths tag SDK errors with "ZBRETRYABLE:<0|1> ".
// Strip that marker and expose the core verdict as `err.isRetryable`. Keep this literal in
// sync with src/lib.rs. Errors without the marker are left untouched.
const RETRYABLE_MARKER = /^ZBRETRYABLE:([01]) ([\s\S]*)$/;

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

// Attach retryability to marker-based native rejections without changing resolved values.
function rethrowSdkError(err) {
  throw normalizeSdkError(err);
}
function withRetryable(promise) {
  return promise.then(undefined, rethrowSdkError);
}

// Arrow ingest already attaches retryability natively; patch only marker-based methods.
function wrapStreamErrors(stream) {
  for (const name of ['waitForOffset', 'flush', 'close', 'getUnackedBatches']) {
    const method = stream[name];
    Object.defineProperty(stream, name, {
      value: (...args) => withRetryable(method.apply(stream, args)),
      writable: true,
      configurable: true,
    });
  }
  return stream;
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
  ingestRecord(payload) { return this._native.ingestRecord(this._encode(payload)); }
  /** @deprecated Use ingestRecordsOffset(). */
  ingestRecords(records) { return this._native.ingestRecords(this._encodeBatch(records)); }
  ingestRecordOffset(payload) { return this._native.ingestRecordOffset(this._encode(payload)); }
  ingestRecordsOffset(records) { return this._native.ingestRecordsOffset(this._encodeBatch(records)); }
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
// detection on the wrapper matches the native surface. Normalize cold stream methods in place.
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
    try {
      const nativeStream = await this._native.recreateArrowStream(stream);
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
