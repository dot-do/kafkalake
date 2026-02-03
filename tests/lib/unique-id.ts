/**
 * Deterministic unique ID generation for test isolation.
 *
 * This file has no Node.js dependencies and can be used in Cloudflare Workers tests.
 */

let counter = 0

/**
 * Generates a short, unique ID for test isolation.
 *
 * Uses crypto.randomUUID() (available in both Node.js and Workers) to avoid
 * collisions that can occur with Date.now() in fast or parallel test runs.
 *
 * @returns An 8-character hex string
 *
 * @example
 * ```typescript
 * const id = uniqueTestId()
 * // => 'a1b2c3d4'
 * ```
 */
export function uniqueTestId(): string {
  // crypto.randomUUID() is available in both Node.js and Cloudflare Workers
  return crypto.randomUUID().replace(/-/g, '').slice(0, 8)
}
