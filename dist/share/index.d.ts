/**
 * Share Groups for KafkaLake (KIP-932 style)
 *
 * Share groups provide queue-like consumption semantics with per-message acknowledgment.
 * Unlike traditional consumer groups where partitions are exclusively assigned to consumers,
 * share groups allow multiple consumers to process messages from the same partition
 * with at-least-once delivery guarantees.
 *
 * Key features:
 * - **acquire()**: Get messages for processing (with exclusive lock)
 * - **accept()**: Acknowledge successful processing (message is committed)
 * - **release()**: Return message to queue for retry (by same or different consumer)
 * - **reject()**: Send message to DLQ (permanent failure)
 *
 * @module share
 *
 * @example Basic usage
 * ```typescript
 * import { createShareGroup } from '@dotdo/kafkalake'
 *
 * const group = createShareGroup<OrderEvent>({
 *   groupId: 'order-processors',
 *   acquisitionTimeout: 30000,
 *   maxInflight: 100
 * })
 *
 * // Acquire messages for processing
 * const messages = await group.acquire({ maxMessages: 10 })
 *
 * for (const msg of messages) {
 *   try {
 *     await processOrder(msg._value)
 *     await group.accept(msg._acquisitionId) // Success
 *   } catch (error) {
 *     if (isRetryable(error)) {
 *       await group.release(msg._acquisitionId) // Retry later
 *     } else {
 *       await group.reject(msg._acquisitionId, error.message) // Send to DLQ
 *     }
 *   }
 * }
 *
 * // Clean up when done
 * await group.disconnect()
 * ```
 */
import type { KafkaLakeMessage, ShareGroupConfig, AcquiredMessage } from '../types.js';
/**
 * Base error class for share group operations
 */
export declare class ShareGroupError extends Error {
    constructor(message: string);
}
/**
 * Error thrown when an acquisition ID is not found
 */
export declare class AcquisitionNotFoundError extends ShareGroupError {
    constructor(acquisitionId: string);
}
/**
 * Error thrown when trying to operate on a message not owned by the client
 */
export declare class NotAcquiredByClientError extends ShareGroupError {
    constructor(acquisitionId: string, expectedMemberId: string, actualMemberId?: string);
}
/**
 * Error thrown when the client is disconnected
 */
export declare class ClientDisconnectedError extends ShareGroupError {
    constructor();
}
/**
 * Error thrown for invalid configuration
 */
export declare class InvalidConfigError extends ShareGroupError {
    constructor(message: string);
}
/**
 * Client for consuming messages from a share group.
 *
 * Share groups provide queue-like consumption with per-message acknowledgment.
 * Multiple clients can consume from the same share group, and messages are
 * exclusively delivered to one client at a time until acknowledged.
 *
 * @typeParam T - The type of the message payload
 *
 * @example Creating and using a share group client
 * ```typescript
 * import { createShareGroup, type AcquiredMessage } from '@dotdo/kafkalake'
 *
 * interface TaskEvent {
 *   taskId: string
 *   action: string
 * }
 *
 * const client = createShareGroup<TaskEvent>({
 *   groupId: 'task-processors',
 *   acquisitionTimeout: 60000, // 1 minute to process
 *   maxInflight: 50
 * })
 *
 * // Processing loop
 * async function processLoop() {
 *   while (true) {
 *     const messages = await client.acquire({ maxMessages: 10 })
 *
 *     for (const msg of messages) {
 *       try {
 *         await processTask(msg._value)
 *         await client.accept(msg._acquisitionId)
 *       } catch (error) {
 *         await client.release(msg._acquisitionId) // Will be redelivered
 *       }
 *     }
 *   }
 * }
 *
 * // Cleanup on shutdown
 * process.on('SIGTERM', async () => {
 *   await client.disconnect()
 *   process.exit(0)
 * })
 * ```
 */
export declare class ShareGroupClient<T = unknown> {
    /** Client configuration with defaults applied */
    private readonly config;
    /** Unique member ID for this client instance */
    private readonly memberId;
    /** Locally tracked acquired messages */
    private acquired;
    /** Reference to the coordinator for this group */
    private readonly coordinator;
    /** Whether the client has been disconnected */
    private disconnected;
    /**
     * Create a new share group client.
     *
     * @param config - Configuration for the share group
     * @throws {InvalidConfigError} If the configuration is invalid
     *
     * @example
     * ```typescript
     * const client = new ShareGroupClient<OrderEvent>({
     *   groupId: 'order-processors',
     *   acquisitionTimeout: 30000,
     *   maxInflight: 100
     * })
     * ```
     */
    constructor(config: ShareGroupConfig);
    /**
     * Get the unique member ID for this client instance.
     *
     * @returns The member ID string
     *
     * @example
     * ```typescript
     * const client = createShareGroup({ groupId: 'my-group' })
     * console.log(client.getMemberId()) // "share-1704067200000-abc123"
     * ```
     */
    getMemberId(): string;
    /**
     * Acquire messages for processing.
     *
     * Messages are exclusively locked to this client until they are
     * acknowledged (accept/release/reject) or the acquisition times out.
     *
     * @param options - Acquisition options
     * @param options.maxMessages - Maximum number of messages to acquire (default: 10)
     * @param options.topic - Optional topic filter
     * @returns Promise resolving to array of acquired messages
     * @throws {ClientDisconnectedError} If the client has been disconnected
     *
     * @example
     * ```typescript
     * // Acquire up to 10 messages
     * const messages = await client.acquire({ maxMessages: 10 })
     *
     * // Acquire from specific topic
     * const messages = await client.acquire({
     *   maxMessages: 5,
     *   topic: 'orders'
     * })
     * ```
     */
    acquire(options?: {
        maxMessages?: number;
        topic?: string;
    }): Promise<AcquiredMessage<T>[]>;
    /**
     * Accept a message, acknowledging successful processing.
     *
     * Once accepted, the message is considered processed and will not
     * be redelivered to any consumer.
     *
     * @param acquisitionIdOrOffset - The acquisition ID or message offset
     * @throws {AcquisitionNotFoundError} If the acquisition ID is not found
     * @throws {NotAcquiredByClientError} If the message is not owned by this client
     * @throws {ClientDisconnectedError} If the client has been disconnected
     *
     * @example
     * ```typescript
     * // Accept by acquisition ID
     * await client.accept(message._acquisitionId)
     *
     * // Accept by offset
     * await client.accept(message._offset)
     * ```
     */
    accept(acquisitionIdOrOffset: string | bigint): Promise<void>;
    /**
     * Release a message, making it available for redelivery.
     *
     * Use this when processing fails but the message should be retried,
     * either by this client or another consumer in the group.
     *
     * @param acquisitionIdOrOffset - The acquisition ID or message offset
     * @throws {AcquisitionNotFoundError} If the acquisition ID is not found
     * @throws {NotAcquiredByClientError} If the message is not owned by this client
     * @throws {ClientDisconnectedError} If the client has been disconnected
     *
     * @example
     * ```typescript
     * try {
     *   await processMessage(message)
     *   await client.accept(message._acquisitionId)
     * } catch (error) {
     *   // Release for retry
     *   await client.release(message._acquisitionId)
     * }
     * ```
     */
    release(acquisitionIdOrOffset: string | bigint): Promise<void>;
    /**
     * Reject a message, sending it to the dead letter queue.
     *
     * Use this when processing fails permanently and the message should not
     * be retried. The message will be moved to the DLQ for manual inspection.
     *
     * @param acquisitionIdOrOffset - The acquisition ID or message offset
     * @param error - Optional error message describing why the message was rejected
     * @throws {AcquisitionNotFoundError} If the acquisition ID is not found
     * @throws {NotAcquiredByClientError} If the message is not owned by this client
     * @throws {ClientDisconnectedError} If the client has been disconnected
     *
     * @example
     * ```typescript
     * try {
     *   await processMessage(message)
     *   await client.accept(message._acquisitionId)
     * } catch (error) {
     *   if (isRetryable(error)) {
     *     await client.release(message._acquisitionId)
     *   } else {
     *     await client.reject(message._acquisitionId, error.message)
     *   }
     * }
     * ```
     */
    reject(acquisitionIdOrOffset: string | bigint, error?: string): Promise<void>;
    /**
     * Get all currently acquired messages.
     *
     * @returns Array of messages currently held by this client
     *
     * @example
     * ```typescript
     * const inFlight = client.getAcquired()
     * console.log(`Processing ${inFlight.length} messages`)
     * ```
     */
    getAcquired(): AcquiredMessage<T>[];
    /**
     * Get the count of in-flight messages.
     *
     * @returns Number of messages currently being processed
     *
     * @example
     * ```typescript
     * if (client.getInflightCount() < 100) {
     *   const more = await client.acquire({ maxMessages: 10 })
     * }
     * ```
     */
    getInflightCount(): number;
    /**
     * Check for timed-out acquisitions and release them.
     *
     * This is called automatically before each acquire, but can also
     * be called manually to proactively release stale acquisitions.
     *
     * @returns Number of messages that were released due to timeout
     *
     * @example
     * ```typescript
     * // Periodically check for timeouts
     * setInterval(async () => {
     *   const released = await client.checkTimeouts()
     *   if (released > 0) {
     *     console.log(`Released ${released} timed-out messages`)
     *   }
     * }, 10000)
     * ```
     */
    checkTimeouts(): Promise<number>;
    /**
     * Disconnect from the share group and release all acquired messages.
     *
     * This should be called when the client is shutting down to ensure
     * messages are released for redelivery to other consumers.
     *
     * @example
     * ```typescript
     * // Graceful shutdown
     * process.on('SIGTERM', async () => {
     *   await client.disconnect()
     *   process.exit(0)
     * })
     * ```
     */
    disconnect(): Promise<void>;
    /**
     * Resolve an acquisition ID from either a string ID or a message offset.
     *
     * @param acquisitionIdOrOffset - The acquisition ID or message offset
     * @returns The acquisition ID string
     * @throws {AcquisitionNotFoundError} If the offset doesn't map to an acquisition
     * @private
     */
    private resolveAcquisitionId;
    /**
     * Find an acquisition ID by message offset.
     *
     * @param offset - The message offset
     * @returns The acquisition ID or null if not found
     * @private
     */
    private findAcquisitionIdByOffset;
    /**
     * Ensure the client is still connected.
     *
     * @throws {ClientDisconnectedError} If the client has been disconnected
     * @private
     */
    private ensureConnected;
}
/**
 * Create a new share group client.
 *
 * This is the primary entry point for creating share group consumers.
 * Each call creates a new client with a unique member ID.
 *
 * @typeParam T - The type of the message payload
 * @param config - Configuration for the share group
 * @returns A new ShareGroupClient instance
 * @throws {InvalidConfigError} If the configuration is invalid
 *
 * @example Basic usage
 * ```typescript
 * const group = createShareGroup<OrderEvent>({
 *   groupId: 'order-processors'
 * })
 * ```
 *
 * @example With full configuration
 * ```typescript
 * const group = createShareGroup<TaskEvent>({
 *   groupId: 'task-workers',
 *   topics: ['tasks', 'scheduled-tasks'],
 *   acquisitionTimeout: 60000, // 1 minute
 *   maxInflight: 50
 * })
 * ```
 */
export declare function createShareGroup<T = unknown>(config: ShareGroupConfig): ShareGroupClient<T>;
/**
 * Seed messages for testing purposes.
 *
 * **Note**: This is not part of the public API and should only be used in tests.
 *
 * @param groupId - The share group ID
 * @param messages - Messages to seed
 * @internal
 */
export declare function _seedMessagesForTesting<T>(groupId: string, messages: KafkaLakeMessage<T>[]): void;
/**
 * Clear all coordinators for testing purposes.
 *
 * **Note**: This is not part of the public API and should only be used in tests.
 *
 * @internal
 */
export declare function _clearCoordinatorsForTesting(): void;
export default ShareGroupClient;
//# sourceMappingURL=index.d.ts.map