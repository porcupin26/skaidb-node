'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { SkaidbError } = require('../skaidb');

test('server error codes', () => {
  const path = require('node:path');
  const dir = process.env.SKAIDB_CONFORMANCE || path.join(__dirname, '../conformance');
  const data = require('node:fs').readFileSync(path.join(dir, 'errors.tsv'), 'utf8');
  for (const line of data.trimEnd().split(/\r?\n/)) {
    const [code, message] = line.split('\t');
    assert.equal(new SkaidbError(message).serverCode, code === '-' ? undefined : code, message);
  }
});
