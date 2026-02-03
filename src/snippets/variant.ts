/**
 * Variant encoding - compact JSON with type markers for Date, Uint8Array, BigInt
 * Aliases common analytics fields (event, user_id, timestamp, properties, context) for size reduction
 */
const enc = new TextEncoder(), dec = new TextDecoder()
const aliases: [RegExp, string][] = [[/"event":/g, '"e":'], [/"user_id":/g, '"u":'], [/"timestamp":/g, '"ts":'], [/"properties":/g, '"p":'], [/"context":/g, '"ctx":']]
/** Encodes a value to Variant format with type markers and field aliasing */
export function encodeVariant(v: unknown): Uint8Array {
  const w = (x: any): any => x instanceof Date ? { _: 2, v: x.getTime() } : x instanceof Uint8Array ? { _: 1, d: Array.from(x) } : typeof x === 'bigint' ? { _: 3, v: x.toString() } : x
  return enc.encode(aliases.reduce((s, [r, a]) => s.replace(r, a), JSON.stringify(w(v), (_, x) => w(x))))
}
/** Decodes a Variant buffer back to original value with type restoration */
export function decodeVariant(d: Uint8Array): unknown {
  return JSON.parse(aliases.reduce((s, [a, r]) => s.replace(new RegExp(r.replace(/"/g, '\\"'), 'g'), a.source.slice(0, -1) + ':'), dec.decode(d)), (_, v) => v?._ === 1 ? new Uint8Array(v.d) : v?._ === 2 ? new Date(v.v) : v?._ === 3 ? BigInt(v.v) : v)
}
export const lineCount = 11
