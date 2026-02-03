/**
 * Built-in partitioner implementations for KafkaLake.
 *
 * Provides hash-based and round-robin partitioning strategies,
 * plus a factory for creating custom partitioners.
 *
 * @module partitioner
 */

import type { Partitioner } from './types.js'
import { hashCode } from './client/produce-client.js'

/**
 * Hash-based partitioner (default).
 *
 * Routes messages with keys to consistent partitions using Java-style
 * hashCode algorithm (compatible with Kafka's default partitioner).
 * Returns -1 for keyless messages, signaling round-robin fallback.
 *
 * @returns A Partitioner that uses consistent hashing for keyed messages
 *
 * @example
 * ```typescript
 * import { hashPartitioner } from '@dotdo/kafkalake'
 *
 * const partitioner = hashPartitioner()
 * partitioner.partition('user-123', 4)   // consistent partition (e.g., 2)
 * partitioner.partition('user-123', 4)   // always returns same partition
 * partitioner.partition(undefined, 4)    // returns -1 (round-robin)
 * ```
 */
export function hashPartitioner(): Partitioner {
  return {
    partition(key: string | number | Uint8Array | undefined, partitionCount: number): number {
      if (partitionCount <= 1) return 0
      if (key === undefined) return -1
      const keyStr = key instanceof Uint8Array
        ? new TextDecoder().decode(key)
        : String(key)
      return Math.abs(hashCode(keyStr)) % partitionCount
    },
  }
}

/**
 * Round-robin partitioner.
 *
 * Distributes messages evenly across all partitions regardless of key.
 * Maintains an internal counter that cycles through partitions sequentially.
 * This is useful when you want even distribution without key affinity.
 *
 * Note: The counter is per-partitioner instance and is NOT persisted.
 * Creating a new `roundRobinPartitioner()` resets the counter.
 *
 * @returns A stateful Partitioner that cycles through partitions
 *
 * @example
 * ```typescript
 * import { roundRobinPartitioner } from '@dotdo/kafkalake'
 *
 * const partitioner = roundRobinPartitioner()
 * partitioner.partition('any-key', 3)   // 0
 * partitioner.partition('any-key', 3)   // 1
 * partitioner.partition(undefined, 3)   // 2
 * partitioner.partition(undefined, 3)   // 0 (wraps around)
 * ```
 */
export function roundRobinPartitioner(): Partitioner {
  let counter = 0
  return {
    partition(_key: string | number | Uint8Array | undefined, partitionCount: number): number {
      if (partitionCount <= 1) return 0
      const partition = counter % partitionCount
      counter++
      return partition
    },
  }
}
