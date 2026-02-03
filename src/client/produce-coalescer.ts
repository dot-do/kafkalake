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

import type { ProduceMessage, CoalescerConfig } from '../types.js'
import { ValidationError, ProducerError } from '../errors.js'

// =============================================================================
// CONSTANTS
// =============================================================================

/** Default maximum number of messages to buffer before flushing */
const DEFAULT_MAX_BATCH_SIZE = 100

/** Default maximum wait time in milliseconds before flushing */
const DEFAULT_MAX_WAIT_MS = 50

// =============================================================================
// TYPES
// =============================================================================

/**
 * Result from a single coalesced produce operation.
 */
export interface CoalescedProduceResult {
  /** Offset assigned to the produced message */
  offset: bigint
  /** Partition the message was written to */
  partition: number
}

/**
 * A pending produce call waiting to be flushed.
 * Stores the message along with its resolve/reject callbacks.
 */
interface PendingProduce<T> {
  /** The topic to produce to */
  topic: string
  /** The message to produce */
  message: ProduceMessage<T>
  /** Resolve the caller's promise with the produce result */
  resolve: (result: CoalescedProduceResult) => void
  /** Reject the caller's promise with an error */
  reject: (error: unknown) => void
}

/**
 * Flush function signature that the coalescer delegates to.
 * This is typically bound to KafkaLakeClient.produceMany().
 */
export type FlushFunction = <T>(
  topic: string,
  messages: ProduceMessage<T>[]
) => Promise<{ offsets: bigint[]; partition: number }[]>

// =============================================================================
// PRODUCE COALESCER
// =============================================================================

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
export class ProduceCoalescer {
  private readonly maxBatchSize: number
  private readonly maxWaitMs: number
  private readonly flushFn: FlushFunction

  /** Per-topic buffers of pending produce calls */
  private readonly buffers: Map<string, PendingProduce<unknown>[]> = new Map()

  /** Per-topic flush timers */
  private readonly timers: Map<string, ReturnType<typeof setTimeout>> = new Map()

  /** Whether the coalescer has been disposed */
  private disposed = false

  /**
   * Create a new ProduceCoalescer.
   *
   * @param flushFn - Function to call when flushing a batch (typically client.produceMany)
   * @param config - Coalescer configuration
   */
  constructor(flushFn: FlushFunction, config: CoalescerConfig = {}) {
    this.flushFn = flushFn
    this.maxBatchSize = config.maxBatchSize ?? DEFAULT_MAX_BATCH_SIZE
    this.maxWaitMs = config.maxWaitMs ?? DEFAULT_MAX_WAIT_MS

    if (this.maxBatchSize < 1) {
      throw new ValidationError('maxBatchSize must be at least 1')
    }
    if (this.maxWaitMs < 0) {
      throw new ValidationError('maxWaitMs must be non-negative')
    }
  }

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
  produce<T>(
    topic: string,
    message: ProduceMessage<T>
  ): Promise<CoalescedProduceResult> {
    if (this.disposed) {
      return Promise.reject(new ProducerError('ProduceCoalescer has been disposed'))
    }

    return new Promise<CoalescedProduceResult>((resolve, reject) => {
      // Get or create the buffer for this topic
      let buffer = this.buffers.get(topic)
      if (!buffer) {
        buffer = []
        this.buffers.set(topic, buffer)
      }

      // Add the pending produce to the buffer
      buffer.push({
        topic,
        message: message as ProduceMessage<unknown>,
        resolve,
        reject,
      })

      // If buffer has reached the batch size, flush immediately
      if (buffer.length >= this.maxBatchSize) {
        this.flush(topic)
        return
      }

      // If this is the first message in the buffer, start the timer
      if (buffer.length === 1) {
        const timer = setTimeout(() => {
          this.flush(topic)
        }, this.maxWaitMs)
        this.timers.set(topic, timer)
      }
    })
  }

  /**
   * Flush the buffer for a specific topic.
   *
   * Collects all pending messages, sends them as a batch, and resolves
   * or rejects each caller's promise based on the result.
   *
   * @param topic - Topic to flush
   */
  private flush(topic: string): void {
    // Clear the timer for this topic
    const timer = this.timers.get(topic)
    if (timer !== undefined) {
      clearTimeout(timer)
      this.timers.delete(topic)
    }

    // Take the buffer and clear it
    const pending = this.buffers.get(topic)
    if (!pending || pending.length === 0) {
      return
    }
    this.buffers.delete(topic)

    // Extract messages from pending items
    const messages = pending.map(p => p.message)

    // Execute the flush and resolve/reject individual promises
    this.flushFn(topic, messages)
      .then(results => {
        // Collect all offsets from all partition results in order
        const allOffsets: { offset: bigint; partition: number }[] = []

        // produceMany returns results grouped by partition
        // For coalescing we need to map back to original order
        // Since messages go to produceMany in order, offsets come back in order
        // across partition groups
        for (const result of results) {
          for (const offset of result.offsets) {
            allOffsets.push({ offset, partition: result.partition })
          }
        }

        // Resolve each pending produce with its corresponding result
        for (let i = 0; i < pending.length; i++) {
          const item = pending[i]!
          const result = allOffsets[i]
          if (result) {
            item.resolve(result)
          } else {
            item.reject(new ProducerError(
              `Unexpected: no offset returned for message at index ${i}`
            ))
          }
        }
      })
      .catch(error => {
        // Reject all pending produces with the same error
        for (const item of pending) {
          item.reject(error)
        }
      })
  }

  /**
   * Flush all pending buffers immediately.
   *
   * Useful before shutdown or when you need to ensure all messages
   * have been sent.
   *
   * @returns Promise that resolves when all pending flushes complete
   */
  async flushAll(): Promise<void> {
    const topics = Array.from(this.buffers.keys())
    // Flush all topics synchronously (they execute concurrently internally)
    for (const topic of topics) {
      this.flush(topic)
    }
    // Wait for a microtask to let all flush promises settle
    // This is a best-effort; callers should await their individual produce() promises
    await Promise.resolve()
  }

  /**
   * Get the current number of buffered messages for a topic.
   *
   * @param topic - Topic to check
   * @returns Number of buffered messages
   */
  pendingCount(topic: string): number {
    return this.buffers.get(topic)?.length ?? 0
  }

  /**
   * Get the total number of buffered messages across all topics.
   *
   * @returns Total number of buffered messages
   */
  totalPendingCount(): number {
    let total = 0
    for (const buffer of this.buffers.values()) {
      total += buffer.length
    }
    return total
  }

  /**
   * Dispose of the coalescer, clearing all timers and rejecting pending messages.
   *
   * After disposal, any new produce() calls will be rejected immediately.
   */
  dispose(): void {
    this.disposed = true

    // Clear all timers
    for (const timer of this.timers.values()) {
      clearTimeout(timer)
    }
    this.timers.clear()

    // Reject all pending messages
    const error = new ProducerError('ProduceCoalescer has been disposed')
    for (const pending of this.buffers.values()) {
      for (const item of pending) {
        item.reject(error)
      }
    }
    this.buffers.clear()
  }
}
