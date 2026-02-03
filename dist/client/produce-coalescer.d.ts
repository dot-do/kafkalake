/**
 * Request coalescing for high-frequency produce calls.
 *
 * Batches individual produce() calls within a configurable time window
 * and flushes them as a single produceMany() call to reduce DO round-trips.
 *
 * Flush is triggered by whichever condition is met first:
 * - The batch reaches `maxBatchSize` messages
 * - `maxWaitMs` milliseconds have elapsed since the first buffered message
 *
 * @module produce-coalescer
 */
import type { ProduceMessage, CoalescerConfig } from '../types.js';
/**
 * Result from a single coalesced produce operation.
 */
export interface CoalescedProduceResult {
    /** Offset assigned to the produced message */
    offset: bigint;
    /** Partition the message was written to */
    partition: number;
}
/**
 * Flush function signature that the coalescer delegates to.
 * This is typically bound to KafkaLakeClient.produceMany().
 */
export type FlushFunction = <T>(topic: string, messages: ProduceMessage<T>[]) => Promise<{
    offsets: bigint[];
    partition: number;
}[]>;
/**
 * Batches high-frequency produce calls to reduce DO round-trips.
 *
 * Individual produce() calls are collected into per-topic buffers and
 * flushed together as a single produceMany() call when either the batch
 * size threshold or the time window is reached.
 *
 * Each caller receives a promise that resolves with their individual
 * produce result (offset and partition) once the batch flush completes.
 *
 * @example Basic usage
 * ```typescript
 * const coalescer = new ProduceCoalescer(
 *   (topic, msgs) => client.produceMany(topic, msgs),
 *   { maxBatchSize: 100, maxWaitMs: 50 }
 * )
 *
 * // These calls are batched and flushed together
 * const [r1, r2, r3] = await Promise.all([
 *   coalescer.produce('events', { value: { a: 1 } }),
 *   coalescer.produce('events', { value: { a: 2 } }),
 *   coalescer.produce('events', { value: { a: 3 } }),
 * ])
 *
 * // Clean up when done
 * coalescer.dispose()
 * ```
 */
export declare class ProduceCoalescer {
    private readonly maxBatchSize;
    private readonly maxWaitMs;
    private readonly flushFn;
    /** Per-topic buffers of pending produce calls */
    private readonly buffers;
    /** Per-topic flush timers */
    private readonly timers;
    /** Whether the coalescer has been disposed */
    private disposed;
    /**
     * Create a new ProduceCoalescer.
     *
     * @param flushFn - Function to call when flushing a batch (typically client.produceMany)
     * @param config - Coalescer configuration
     */
    constructor(flushFn: FlushFunction, config?: CoalescerConfig);
    /**
     * Produce a message, batching it with other concurrent calls.
     *
     * The returned promise resolves once the batch containing this message
     * has been flushed successfully.
     *
     * @param topic - Target topic name
     * @param message - Message to produce
     * @returns Promise resolving to the offset and partition of the produced message
     */
    produce<T>(topic: string, message: ProduceMessage<T>): Promise<CoalescedProduceResult>;
    /**
     * Flush the buffer for a specific topic.
     *
     * Collects all pending messages, sends them as a batch, and resolves
     * or rejects each caller's promise based on the result.
     *
     * @param topic - Topic to flush
     */
    private flush;
    /**
     * Flush all pending buffers immediately.
     *
     * Useful before shutdown or when you need to ensure all messages
     * have been sent.
     *
     * @returns Promise that resolves when all pending flushes complete
     */
    flushAll(): Promise<void>;
    /**
     * Get the current number of buffered messages for a topic.
     *
     * @param topic - Topic to check
     * @returns Number of buffered messages
     */
    pendingCount(topic: string): number;
    /**
     * Get the total number of buffered messages across all topics.
     *
     * @returns Total number of buffered messages
     */
    totalPendingCount(): number;
    /**
     * Dispose of the coalescer, clearing all timers and rejecting pending messages.
     *
     * After disposal, any new produce() calls will be rejected immediately.
     */
    dispose(): void;
}
//# sourceMappingURL=produce-coalescer.d.ts.map