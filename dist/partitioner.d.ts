/**
 * Built-in partitioner implementations for KafkaLake.
 *
 * Provides hash-based and round-robin partitioning strategies,
 * plus a factory for creating custom partitioners.
 *
 * @module partitioner
 */
import type { Partitioner } from './types.js';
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
export declare function hashPartitioner(): Partitioner;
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
export declare function roundRobinPartitioner(): Partitioner;
//# sourceMappingURL=partitioner.d.ts.map