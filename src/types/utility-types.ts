/**
 * Utility types for KafkaLake
 */

/**
 * Compile-time exhaustiveness check for discriminated unions.
 *
 * Place in the `default` branch of a switch statement to ensure
 * all union members are handled. If a new member is added to the union
 * but not handled, TypeScript will produce a compile error because
 * the value cannot be assigned to `never`.
 *
 * @param x - The value that should be unreachable (`never`)
 * @returns Never (always throws)
 * @throws Error if reached at runtime (indicates a missing case)
 *
 * @example
 * ```typescript
 * type Direction = 'north' | 'south' | 'east' | 'west'
 *
 * function move(dir: Direction) {
 *   switch (dir) {
 *     case 'north': return [0, 1]
 *     case 'south': return [0, -1]
 *     case 'east':  return [1, 0]
 *     case 'west':  return [-1, 0]
 *     default: assertNever(dir)
 *   }
 * }
 * ```
 */
export function assertNever(x: never): never {
  throw new Error(`Unexpected value: ${String(x)}`)
}

/**
 * Recursively makes all properties of T readonly.
 *
 * Unlike `Readonly<T>` which only applies to top-level properties,
 * `DeepReadonly<T>` traverses nested objects and arrays to ensure
 * complete immutability at the type level.
 *
 * @typeParam T - The type to make deeply readonly
 *
 * @example Basic usage
 * ```typescript
 * interface Config {
 *   buffer: { flushThresholdMessages: number }
 *   retry: { maxRetries: number; baseDelayMs: number }
 * }
 *
 * const config: DeepReadonly<Config> = { ... }
 * config.buffer.flushThresholdMessages = 500 // Type error!
 * ```
 */
export type DeepReadonly<T> = T extends (infer U)[]
  ? ReadonlyArray<DeepReadonly<U>>
  : T extends Map<infer K, infer V>
    ? ReadonlyMap<DeepReadonly<K>, DeepReadonly<V>>
    : T extends Set<infer U>
      ? ReadonlySet<DeepReadonly<U>>
      : T extends object
        ? { readonly [K in keyof T]: DeepReadonly<T[K]> }
        : T
