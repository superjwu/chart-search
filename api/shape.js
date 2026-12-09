// Query-side twin of batch Shape.scala: the same floating-point operations in the same order, so a query hashes
// into the same LSH buckets as the historical windows. The hyperplanes come from the meta row "params".
export const P = 20; // PAA segments per window
export const Q = 32; // int8 scale of a z-scored PAA value
export const ENTRY = 28; // index entry: symId u16 | t i32 | forward log return i16 (bp) | paa int8[20]

export function dot(a, b) {
  let d = 0;
  for (let i = 0; i < a.length; i++) d += a[i] * b[i];
  return d;
}

export function znorm(s) {
  let mean = 0, ss = 0;
  for (const v of s) mean += v;
  mean /= s.length;
  for (const v of s) ss += (v - mean) * (v - mean);
  const sd = Math.sqrt(ss / s.length);
  return sd < 1e-9 ? null : Float64Array.from(s, (v) => (v - mean) / sd);
}

/** Means of P equal (fractional) segments, re-normalized so dot / P is a correlation. */
export function paa(s) {
  const n = s.length, out = new Float64Array(P);
  for (let k = 0; k < P; k++) {
    const a = (k * n) / P, b = ((k + 1) * n) / P;
    let acc = 0;
    for (let j = Math.floor(a); j < Math.min(Math.ceil(b), n); j++) acc += (Math.min(b, j + 1) - Math.max(a, j)) * s[j];
    out[k] = acc / (b - a);
  }
  return znorm(out) ?? new Float64Array(P);
}

export const quantize = (p) => Int8Array.from(p, (v) => Math.max(-127, Math.min(127, Math.round(v * Q))));
export const qcorr = (a, b) => (dot(a, a) && dot(b, b) ? dot(a, b) / Math.sqrt(dot(a, a) * dot(b, b)) : 0);

export function bucketKey(tf, p, t, { B, planes }) {
  let h = 0;
  for (let b = 0; b < B; b++) h = (h << 1) | (dot(planes[t * B + b], p) >= 0 ? 1 : 0);
  return `${tf}|${t}|${h.toString(16).padStart(3, '0')}`;
}

export function* entries(buf) {
  const dv = new DataView(buf.buffer, buf.byteOffset, buf.length);
  for (let o = 0; o + ENTRY <= buf.length; o += ENTRY) {
    yield {
      symId: dv.getUint16(o, true),
      t: dv.getInt32(o + 2, true),
      fwdBp: dv.getInt16(o + 6, true),
      q: new Int8Array(buf.buffer, buf.byteOffset + o + 8, P),
    };
  }
}

// little-endian float32 / int32 arrays (the series cells)
export function floats(b) {
  const dv = new DataView(b.buffer, b.byteOffset, b.length);
  return Array.from({ length: b.length / 4 }, (_, i) => dv.getFloat32(i * 4, true));
}
export function ints(b) {
  const dv = new DataView(b.buffer, b.byteOffset, b.length);
  return Array.from({ length: b.length / 4 }, (_, i) => dv.getInt32(i * 4, true));
}
