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
export function assertNever(x) {
    throw new Error(`Unexpected value: ${String(x)}`);
}
//# sourceMappingURL=utility-types.js.map