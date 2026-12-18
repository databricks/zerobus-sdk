'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const native = require('../index.js');
const wrapper = require('../wrapper.js');

for (const [entry, Sdk] of [['native binding', native.ZerobusSdk], ['wrapper', wrapper.ZerobusSdk]]) {
  test(`${entry} rejects PAT authentication when pat-auth is disabled`, async () => {
    const sdk = new Sdk('http://127.0.0.1:1', 'http://127.0.0.1:1');
    await assert.rejects(
      async () => sdk.createStreamWithPersonalAccessToken(
        { tableName: 'main.default.test' }, 'test-token', { recordType: native.RecordType.Json, recovery: false }
      ),
      /pat-auth/
    );
  });
  test(`${entry} rejects a PAT unary client when pat-auth is disabled`, async () => {
    const sdk = new Sdk('http://127.0.0.1:1', 'http://127.0.0.1:1');
    await assert.rejects(
      async () => sdk.createUnaryClient('main.default.test', { personalAccessToken: 'test-token' }),
      /not compiled in this build.*pat-auth/
    );
  });
}
