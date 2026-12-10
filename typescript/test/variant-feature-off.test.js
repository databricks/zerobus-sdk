'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const native = require('../index.js');
const wrapper = require('../wrapper.js');

test('native binding exposes no VARIANT API when variant is disabled', () => {
  assert.strictEqual(typeof native.encodeVariantJson, 'undefined');
});

for (const name of ['encodeVariantJson', 'buildVariantColumn', 'variantStructType']) {
  test(`wrapper does not expose ${name} when variant is disabled`, () => {
    assert.strictEqual(wrapper[name], undefined);
  });
}
