/* tslint:disable */
/* eslint-disable */
'use strict';

// Public entry point: a thin JS wrapper over the native NAPI binding. For createStream()
// and a unary client, it resolves a headersProvider callback once at create; for a unary
// client, it also turns every throw into a rejection.

const native = require('./index.js');
const { makeEncoder } = require('./avro.js');

// Some native async paths tag SDK errors with "ZBRETRYABLE:<0|1> ".
// Strip that marker and expose the core verdict as `err.isRetryable`. Keep this literal in
// sync with src/lib.rs. Errors without the marker are left untouched.
const RETRYABLE_MARKER = /^ZBRETRYABLE:([01]) ([\s\S]*)$/;

// The auth variants of createUnaryClient; keep in sync with UnaryClientAuth in wrapper.d.ts.
const UNARY_AUTH_VARIANTS = ['oauth', 'headersProvider', 'personalAccessToken'];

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

// A unary client that returns every failure as a rejection: the native methods
// convert records before they return a Promise, so a bad record would otherwise
// throw at the call site (contract in wrapper.d.ts). Core errors get isRetryable.
class UnaryClient {
  constructor(nativeClient) {
    this._native = nativeClient;
  }
  async ingestRecord(record) { return withRetryable(this._native.ingestRecord(record)); }
  async ingestRecords(records) { return withRetryable(this._native.ingestRecords(records)); }
}

// Calls a headers callback once and checks its result. `getHeaders` is the
// provider's callback, read once by the caller. Its errors keep the thrown value as
// `cause` and name the TS property (`property`). With `strictPairs`, each pair must
// be exactly two strings. Without it, the rule that createStream has always had
// applies: a pair shorter than two is skipped and extra elements are ignored.
async function resolveHeaders(getHeaders, provider, property, strictPairs) {
  let headers;
  try {
    headers = await getHeaders.call(provider);
  } catch (err) {
    // String() itself can throw (a null-prototype object, a throwing getter);
    // keep the prefix and the cause even then.
    let message;
    try {
      message = err instanceof Error ? err.message : String(err);
    } catch {
      message = 'the thrown value cannot be converted to a string';
    }
    throw new Error(`Headers callback failed: ${message}`, { cause: err });
  }
  const invalid = () => new Error(
    `${property}.getHeadersCallback must return an array of [name, value] string pairs`
  );
  if (!Array.isArray(headers)) {
    throw invalid();
  }
  // Read every value once into a new array: an index loop also sees holes, which
  // every() skips, and the copy cannot change if the caller later changes its array.
  const copy = [];
  for (let i = 0; i < headers.length; i++) {
    const pair = headers[i];
    if (!Array.isArray(pair) || (strictPairs && pair.length !== 2)) {
      throw invalid();
    }
    // Every element must be a string, as the native layer has always required.
    const values = [];
    for (let j = 0; j < pair.length; j++) {
      const element = pair[j];
      if (typeof element !== 'string') {
        throw invalid();
      }
      values.push(element);
    }
    if (values.length >= 2) {
      copy.push([values[0], values[1]]);
    }
  }
  return copy;
}

class ZerobusSdk {
  constructor(zerobusEndpoint, unityCatalogUrl, options) {
    this._native = new native.ZerobusSdk(zerobusEndpoint, unityCatalogUrl, options);
  }
  // The Avro writer schema comes from tableProperties.avroSchema (the native layer also
  // forwards it to the server); makeEncoder returns null for non-Avro streams.
  async createStream(tableProperties, clientId, clientSecret, options, headersProvider) {
    const encoder = makeEncoder(tableProperties && tableProperties.avroSchema);
    // The native layer calls the callback after it checks the options. Its own
    // error would lose the thrown value, so the wrapper's error is kept.
    let callbackError;
    let nativeProvider = headersProvider;
    if (headersProvider != null) {
      // Read once: the native layer calls the callback later, and a caller may
      // change the property in the meantime (for example, per table).
      const getHeaders = headersProvider.getHeadersCallback;
      if (typeof getHeaders !== 'function') {
        throw new Error('headersProvider.getHeadersCallback must be a function');
      }
      nativeProvider = {
        // Resolve to null instead of rethrowing: the native layer then rejects with
        // its own error, while an error thrown from JS would stay referenced by the
        // native layer.
        getHeadersCallback: () => resolveHeaders(getHeaders, headersProvider, 'headersProvider', false).catch((err) => {
          callbackError = err;
          return null;
        }),
      };
    }
    try {
      const nativeStream = await this._native.createStream(
        tableProperties, clientId, clientSecret, options, nativeProvider
      );
      return new ZerobusStream(nativeStream, encoder);
    } catch (err) {
      throw callbackError || normalizeSdkError(err);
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
  // Unary clients take only JSON records, so no Avro encoding is needed. The three
  // auth variants are read by name, so a getter or an inherited variant is kept.
  // Only the non-null ones are copied: the native layer counts a present null
  // property as set. Extra non-variant keys (a TS variable may carry them) are not
  // copied. Only a lone headersProvider is resolved here; the native layer rejects
  // any other mix of variants before it builds anything. A class with static
  // variant fields is a function, so it is read the same way.
  async createUnaryClient(tableName, auth, options) {
    let nativeAuth = auth;
    if (auth != null && (typeof auth === 'object' || typeof auth === 'function')) {
      nativeAuth = {};
      for (const name of UNARY_AUTH_VARIANTS) {
        const value = auth[name];
        if (value != null) {
          nativeAuth[name] = value;
        }
      }
      const provider = nativeAuth.headersProvider;
      // Any lone provider is resolved, not only a plain object: a class with a
      // static getHeadersCallback is a function, and it must reach the guard too.
      if (provider != null && nativeAuth.oauth == null && nativeAuth.personalAccessToken == null) {
        // The error names the TS property.
        const getHeaders = provider.getHeadersCallback;
        if (typeof getHeaders !== 'function') {
          throw new Error('auth.headersProvider.getHeadersCallback must be a function');
        }
        const headers = await resolveHeaders(getHeaders, provider, 'auth.headersProvider', true);
        nativeAuth = { headersProvider: { getHeadersCallback: () => headers } };
      }
    }
    const nativeClient = await withRetryable(this._native.createUnaryClient(tableName, nativeAuth, options));
    return new UnaryClient(nativeClient);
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
  // Match the message and code in secret_string_from_js in src/lib.rs; never echo the value.
  for (const [name, value] of [['clientId', clientId], ['clientSecret', clientSecret]]) {
    if (typeof value !== 'string') {
      const error = new Error(`${name} must be a string`);
      error.code = 'StringExpected';
      throw error;
    }
  }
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

function requireArrow(action) {
  let arrowPath;
  try {
    arrowPath = require.resolve('apache-arrow');
  } catch (error) {
    if (error.code === 'MODULE_NOT_FOUND') {
      throw new Error(`${action} requires the optional apache-arrow package; install apache-arrow`);
    }
    throw error;
  }
  return require(arrowPath);
}

function serializeArrowSchema(schema) {
  const arrow = requireArrow('Using arrowSchema');
  if (!schema || !Array.isArray(schema.fields)) {
    throw new TypeError('arrowSchema must be an apache-arrow Schema');
  }

  // Arrow's IPC visitor uses instanceof internally; adapt foreign types without mutating them.
  const supportedTypes = new Set([
    arrow.Type.Null, arrow.Type.Int, arrow.Type.Float, arrow.Type.Binary, arrow.Type.Utf8,
    arrow.Type.Bool, arrow.Type.Decimal, arrow.Type.Date, arrow.Type.Time, arrow.Type.Timestamp,
    arrow.Type.Interval, arrow.Type.List, arrow.Type.Struct, arrow.Type.Union,
    arrow.Type.FixedSizeBinary, arrow.Type.FixedSizeList, arrow.Type.Map, arrow.Type.Duration,
    arrow.Type.LargeBinary, arrow.Type.LargeUtf8, arrow.Type.Dictionary,
  ]);
  const types = new WeakMap();
  function adaptType(type) {
    if (!type || typeof type !== 'object') throw new TypeError('Invalid Arrow schema field type');
    if (!supportedTypes.has(type.typeId)) {
      const name = type.constructor && type.constructor.name || 'unknown';
      throw new TypeError(`Unsupported Arrow data type ${name} (typeId ${String(type.typeId)})`);
    }
    if (types.has(type)) return types.get(type);
    const adapted = new Proxy(Object.create(arrow.DataType.prototype), {
      get(_target, property) {
        const value = type[property];
        if (property === 'children' && value) return value.map(adaptField);
        if ((property === 'dictionary' || property === 'indices') && value) return adaptType(value);
        return value;
      },
    });
    types.set(type, adapted);
    return adapted;
  }
  function adaptField(field) {
    return new arrow.Field(field.name, adaptType(field.type), field.nullable, field.metadata);
  }
  const localSchema = new arrow.Schema(schema.fields.map(adaptField), schema.metadata);
  const writer = new arrow.RecordBatchStreamWriter();
  writer.reset(undefined, localSchema);
  return Buffer.from(writer.finish().toUint8Array(true));
}

// Forward VARIANT helpers only when the native binding was built with the variant
// feature, so feature detection on the wrapper matches the native surface.
if (typeof native.encodeVariantJson === 'function') {
  // A Delta VARIANT is Struct<metadata: Binary, value: Binary>, children non-nullable
  // and in this order; the server rejects any other layout.
  const variantStructFields = (arrow) => [
    new arrow.Field('metadata', new arrow.Binary(), false),
    new arrow.Field('value', new arrow.Binary(), false),
  ];

  function requireArrowModule(arrowModule) {
    const required = ['Field', 'Binary', 'Struct', 'Vector', 'makeData'];
    if (arrowModule && required.every((name) => typeof arrowModule[name] === 'function')) {
      return arrowModule;
    }
    throw new TypeError(
      'arrowModule must be an apache-arrow module: pass `import * as arrow from "apache-arrow"`'
    );
  }

  function variantStructType(arrowModule) {
    const arrow = requireArrowModule(arrowModule);
    return new arrow.Struct(variantStructFields(arrow));
  }

  function checkJsonRows(jsons, name) {
    if (!Array.isArray(jsons)) {
      throw new TypeError(`${name} expects an array of JSON texts, got ${typeof jsons}`);
    }
    for (let i = 0; i < jsons.length; i++) {
      const json = jsons[i];
      if (json !== null && json !== undefined && typeof json !== 'string') {
        throw new TypeError(
          `${name} expects JSON text (use JSON.stringify) or null at row ${i}, got ${typeof json}`
        );
      }
    }
  }

  function encodeVariantJson(jsons) {
    checkJsonRows(jsons, 'encodeVariantJson');
    return native.encodeVariantJson(jsons);
  }

  function buildVariantColumn(jsons, arrowModule) {
    checkJsonRows(jsons, 'buildVariantColumn');
    const arrow = requireArrowModule(arrowModule);
    const encoding = native.encodeVariantJson(jsons);
    const length = encoding.metadataOffsets.length - 1;
    const data = arrow.makeData({
      type: new arrow.Struct(variantStructFields(arrow)),
      length,
      nullCount: encoding.nullCount,
      nullBitmap: encoding.validity,
      children: [
        arrow.makeData({ type: new arrow.Binary(), length, valueOffsets: encoding.metadataOffsets, data: encoding.metadata }),
        arrow.makeData({ type: new arrow.Binary(), length, valueOffsets: encoding.valueOffsets, data: encoding.value }),
      ],
    });
    return new arrow.Vector([data]);
  }

  module.exports.encodeVariantJson = encodeVariantJson;
  module.exports.variantStructType = variantStructType;
  module.exports.buildVariantColumn = buildVariantColumn;
}

// Forward Arrow Flight only when the native binding was built with it, so feature
// detection on the wrapper matches the native surface. Normalize cold stream methods in place.
if (typeof native.ZerobusSdk.prototype.createArrowStream === 'function') {
  ZerobusSdk.prototype.createArrowStream = async function (tableProperties, clientId, clientSecret, options) {
    const { arrowSchema, schemaFields, schemaIpc, ...rest } = tableProperties;
    if ([arrowSchema, schemaFields, schemaIpc].filter(value => value != null).length !== 1) {
      const error = new Error('Exactly one of arrowSchema, schemaFields and schemaIpc must be set');
      error.code = 'InvalidArg';
      throw error;
    }
    // Rest spread copies only own properties, so read tableName directly to keep an inherited value or getter.
    const normalized = { ...rest, tableName: tableProperties.tableName };
    if (arrowSchema != null) normalized.schemaIpc = serializeArrowSchema(arrowSchema);
    else if (schemaFields != null) normalized.schemaFields = schemaFields;
    else normalized.schemaIpc = schemaIpc;
    try {
      const nativeStream = await this._native.createArrowStream(normalized, clientId, clientSecret, options);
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
module.exports.UnaryClient = UnaryClient;
module.exports.ZerobusSdk = ZerobusSdk;
module.exports.ZerobusStream = ZerobusStream;
module.exports.OAuthToken = OAuthToken;
module.exports.getToken = getToken;
