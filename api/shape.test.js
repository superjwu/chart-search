// Same fixture as batch/src/test/.../ShapeSpec.scala: if either side changes its shape math, one of them fails.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as S from './shape.js';

const prices = Array.from({ length: 60 }, (_, i) => 100 * Math.exp(0.002 * i + 0.01 * Math.sin(i / 5) + 0.004 * Math.cos(i / 2)));

test('quantized PAA matches ShapeSpec', () => {
  const p = S.paa(S.znorm(prices.map(Math.log)));
  const expected = [-51, -45, -38, -29, -24, -28, -30, -24, -15, -9, -1, 13, 27, 32, 31, 33, 38, 39, 38, 46];
  assert.deepEqual(Array.from(S.quantize(p)), expected);
  assert.ok(Math.abs(p[0] + 1.603517160331357) < 1e-12 && Math.abs(p[19] - 1.4233535605301757) < 1e-12);
});

test('a curve and a rescaled copy hash identically', () => {
  const planes = Array.from({ length: 36 }, (_, k) => Array.from({ length: S.P }, (_, i) => Math.sin(7 * k + i)));
  const y = Array.from({ length: 40 }, (_, i) => Math.sin(i / 4) + i / 20);
  const a = S.paa(S.znorm(y));
  const b = S.paa(S.znorm(y.map((v) => v * 50 + 7)));
  for (let t = 0; t < 3; t++) assert.equal(S.bucketKey('1d', a, t, { B: 12, planes }), S.bucketKey('1d', b, t, { B: 12, planes }));
});

test('packed entries decode (little-endian u16 | i32 | i16 | int8[20])', () => {
  const buf = Buffer.alloc(S.ENTRY * 2);
  buf.writeUInt16LE(290, 0);
  buf.writeInt32LE(-2500, 2);
  buf.writeInt16LE(-374, 6);
  buf.writeInt8(-7, 8);
  const [e] = S.entries(buf);
  assert.deepEqual([e.symId, e.t, e.fwdBp, e.q[0]], [290, -2500, -374, -7]);
  assert.equal([...S.entries(buf)].length, 2);
});
