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

import type {
  KafkaLakeMessage,
  ShareGroupConfig,
  ShareMessageState,
  AcquiredMessage,
} from '../types.js'

// ============================================================================
// Constants
// ============================================================================

/** Default acquisition timeout in milliseconds (30 seconds) */
const DEFAULT_ACQUISITION_TIMEOUT = 30000

/** Default maximum number of in-flight messages per client */
const DEFAULT_MAX_INFLIGHT = 100

/** Maximum delivery attempts before auto-rejecting to DLQ */
const MAX_DELIVERY_ATTEMPTS = 5

// ============================================================================
// Error Classes
// ============================================================================

/**
 * Base error class for share group operations
 */
export class ShareGroupError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'ShareGroupError'
  }
}

/**
 * Error thrown when an acquisition ID is not found
 */
export class AcquisitionNotFoundError extends ShareGroupError {
  constructor(acquisitionId: string) {
    super(`Acquisition not found: ${acquisitionId}`)
    this.name = 'AcquisitionNotFoundError'
  }
}

/**
 * Error thrown when trying to operate on a message not owned by the client
 */
export class NotAcquiredByClientError extends ShareGroupError {
  constructor(acquisitionId: string, expectedMemberId: string, actualMemberId?: string) {
    super(
      actualMemberId
        ? `Message ${acquisitionId} is acquired by ${actualMemberId}, not ${expectedMemberId}`
        : `Message not acquired by this client`
    )
    this.name = 'NotAcquiredByClientError'
  }
}

/**
 * Error thrown when the client is disconnected
 */
export class ClientDisconnectedError extends ShareGroupError {
  constructor() {
    super('Share group client is disconnected')
    this.name = 'ClientDisconnectedError'
  }
}

/**
 * Error thrown for invalid configuration
 */
export class InvalidConfigError extends ShareGroupError {
  constructor(message: string) {
    super(`Invalid configuration: ${message}`)
    this.name = 'InvalidConfigError'
  }
}

// ============================================================================
// Internal Types
// ============================================================================

/**
 * Internal message tracking state (server-side)
 * @internal
 */
interface TrackedMessage<T = unknown> {
  /** The original message */
  message: KafkaLakeMessage<T>
  /** Current state in the state machine */
  state: ShareMessageState
  /** Timestamp when message was acquired (ms since epoch) */
  acquiredAt?: number | undefined
  /** Member ID that currently holds the acquisition */
  acquiredBy?: string | undefined
  /** Number of delivery attempts */
  attempts: number
  /** Last error message (for rejected messages) */
  lastError?: string | undefined
  /** Unique acquisition ID for this acquisition */
  acquisitionId?: string | undefined
}

// ============================================================================
// ShareGroupCoordinator (Server-side State Management)
// ============================================================================

/**
 * Coordinates share group message delivery and state tracking.
 *
 * This class manages the server-side state for a share group, including:
 * - Message state transitions (available -> acquired -> accepted/rejected/released)
 * - Acquisition tracking and timeout detection
 * - Delivery attempt counting
 *
 * In production, this would be implemented as a Durable Object for persistence
 * and consistency. The current implementation simulates this behavior for local development.
 *
 * @typeParam T - The type of the message payload
 * @internal
 */
class ShareGroupCoordinator<T = unknown> {
  /** All tracked messages keyed by internal message ID */
  private messages: Map<string, TrackedMessage<T>> = new Map()

  /** Index from message offset to message ID for fast lookup */
  private messagesByOffset: Map<bigint, string> = new Map()

  /** Index from acquisition ID to message ID for O(1) lookup */
  private acquisitionIndex: Map<string, string> = new Map()

  /** Counter for generating unique message IDs */
  private nextMessageId = 0

  /**
   * Initialize the coordinator with messages from a topic.
   * This seeds the initial state for testing purposes.
   *
   * @param messages - Array of messages to seed
   */
  seedMessages(messages: KafkaLakeMessage<T>[]): void {
    for (const msg of messages) {
      const messageId = `msg-${this.nextMessageId++}`
      this.messages.set(messageId, {
        message: msg,
        state: 'available',
        attempts: 0,
      })
      this.messagesByOffset.set(msg._offset, messageId)
    }
  }

  /**
   * Acquire messages for a member.
   *
   * Messages in 'available' or 'released' state are eligible for acquisition.
   * Each acquired message gets a unique acquisition ID and is locked to the member.
   *
   * @param memberId - The member acquiring messages
   * @param maxMessages - Maximum number of messages to acquire
   * @param topic - Optional topic filter (not implemented yet)
   * @returns Array of acquired messages with acquisition metadata
   */
  acquire(memberId: string, maxMessages: number, topic?: string): AcquiredMessage<T>[] {
    if (maxMessages <= 0) {
      return []
    }

    const acquired: AcquiredMessage<T>[] = []
    const now = Date.now()

    for (const [messageId, tracked] of this.messages) {
      if (acquired.length >= maxMessages) break

      // Only acquire available or released messages
      if (tracked.state !== 'available' && tracked.state !== 'released') {
        continue
      }

      // Topic filtering would need topic name in message (future enhancement)
      // Currently skipped as we don't have topic stored in message

      // Generate unique acquisition ID
      const acquisitionId = `acq-${memberId}-${messageId}-${now}`

      // Update message state
      tracked.state = 'acquired'
      tracked.acquiredAt = now
      tracked.acquiredBy = memberId
      tracked.acquisitionId = acquisitionId
      tracked.attempts++

      // Update acquisition index for O(1) lookup
      this.acquisitionIndex.set(acquisitionId, messageId)

      acquired.push({
        ...tracked.message,
        _acquisitionId: acquisitionId,
        _acquiredAt: now,
        _deliveryAttempt: tracked.attempts,
      } as AcquiredMessage<T> & { _deliveryAttempt: number })
    }

    return acquired
  }

  /**
   * Accept a message, marking it as successfully processed.
   *
   * @param acquisitionId - The acquisition ID to accept
   * @param memberId - The member accepting the message
   * @throws {AcquisitionNotFoundError} If the acquisition ID is not found
   * @throws {NotAcquiredByClientError} If the message is not owned by this member
   */
  accept(acquisitionId: string, memberId: string): void {
    const tracked = this.findByAcquisitionId(acquisitionId)

    if (!tracked) {
      throw new ShareGroupError('Acquisition not found')
    }

    if (tracked.acquiredBy !== memberId) {
      throw new ShareGroupError('Message not acquired by this client')
    }

    // Transition to accepted state
    this.clearAcquisitionState(tracked)
    tracked.state = 'accepted'
  }

  /**
   * Release a message, making it available for redelivery.
   *
   * @param acquisitionId - The acquisition ID to release
   * @param memberId - The member releasing the message
   * @throws {AcquisitionNotFoundError} If the acquisition ID is not found
   * @throws {NotAcquiredByClientError} If the message is not owned by this member
   */
  release(acquisitionId: string, memberId: string): void {
    const tracked = this.findByAcquisitionId(acquisitionId)

    if (!tracked) {
      throw new ShareGroupError('Acquisition not found')
    }

    if (tracked.acquiredBy !== memberId) {
      throw new ShareGroupError('Message not acquired by this client')
    }

    // Remove from acquisition index
    this.acquisitionIndex.delete(acquisitionId)

    // Transition to released state
    this.clearAcquisitionState(tracked)
    tracked.state = 'released'
  }

  /**
   * Reject a message, sending it to the dead letter queue.
   *
   * @param acquisitionId - The acquisition ID to reject
   * @param memberId - The member rejecting the message
   * @param error - Optional error message describing why the message was rejected
   * @throws {AcquisitionNotFoundError} If the acquisition ID is not found
   * @throws {NotAcquiredByClientError} If the message is not owned by this member
   */
  reject(acquisitionId: string, memberId: string, error?: string): void {
    const tracked = this.findByAcquisitionId(acquisitionId)

    if (!tracked) {
      throw new ShareGroupError('Acquisition not found')
    }

    if (tracked.acquiredBy !== memberId) {
      throw new ShareGroupError('Message not acquired by this client')
    }

    // Remove from acquisition index
    this.acquisitionIndex.delete(acquisitionId)

    // Transition to rejected state
    this.clearAcquisitionState(tracked)
    tracked.state = 'rejected'
    tracked.lastError = error
  }

  /**
   * Release all messages currently acquired by a specific member.
   * Used during member disconnect to ensure messages aren't stuck.
   *
   * @param memberId - The member whose messages should be released
   * @returns Number of messages released
   */
  releaseAllForMember(memberId: string): number {
    let released = 0

    for (const tracked of this.messages.values()) {
      if (tracked.acquiredBy === memberId && tracked.state === 'acquired') {
        // Remove from acquisition index if present
        if (tracked.acquisitionId) {
          this.acquisitionIndex.delete(tracked.acquisitionId)
        }

        this.clearAcquisitionState(tracked)
        tracked.state = 'released'
        released++
      }
    }

    return released
  }

  /**
   * Check for and release timed-out acquisitions.
   *
   * Messages that have exceeded the acquisition timeout are either:
   * - Released for redelivery (if under max attempts)
   * - Rejected to DLQ (if max attempts exceeded)
   *
   * @param timeout - Acquisition timeout in milliseconds
   * @returns Number of messages that were released or rejected
   */
  checkTimeouts(timeout: number): number {
    const now = Date.now()
    let processed = 0

    for (const tracked of this.messages.values()) {
      if (tracked.state !== 'acquired' || !tracked.acquiredAt) {
        continue
      }

      if (now - tracked.acquiredAt <= timeout) {
        continue
      }

      // Remove from acquisition index
      if (tracked.acquisitionId) {
        this.acquisitionIndex.delete(tracked.acquisitionId)
      }

      // Check if max attempts exceeded
      if (tracked.attempts >= MAX_DELIVERY_ATTEMPTS) {
        tracked.state = 'rejected'
        tracked.lastError = `Max delivery attempts (${MAX_DELIVERY_ATTEMPTS}) exceeded`
      } else {
        tracked.state = 'released'
      }

      this.clearAcquisitionState(tracked)
      processed++
    }

    return processed
  }

  /**
   * Find a tracked message by its acquisition ID.
   * Uses the acquisition index for O(1) lookup.
   *
   * @param acquisitionId - The acquisition ID to find
   * @returns The tracked message or undefined if not found
   * @private
   */
  private findByAcquisitionId(acquisitionId: string): TrackedMessage<T> | undefined {
    // Use the index for O(1) lookup
    const messageId = this.acquisitionIndex.get(acquisitionId)
    if (messageId) {
      return this.messages.get(messageId)
    }

    // Fallback to scan for backwards compatibility (should not be needed)
    for (const tracked of this.messages.values()) {
      if (tracked.acquisitionId === acquisitionId) {
        return tracked
      }
    }

    return undefined
  }

  /**
   * Clear acquisition-specific state from a tracked message.
   * Used during state transitions away from 'acquired'.
   *
   * @param tracked - The tracked message to update
   * @private
   */
  private clearAcquisitionState(tracked: TrackedMessage<T>): void {
    tracked.acquiredBy = undefined
    tracked.acquiredAt = undefined
    tracked.acquisitionId = undefined
  }
}

// ============================================================================
// Global Coordinator Registry
// ============================================================================

/**
 * Registry of coordinators by group ID.
 * In production, this would be replaced by Durable Object namespace lookups.
 * @internal
 */
const coordinators = new Map<string, ShareGroupCoordinator<unknown>>()

/**
 * Get or create a coordinator for a group ID.
 *
 * @param groupId - The share group ID
 * @returns The coordinator instance for this group
 * @internal
 */
function getCoordinator<T>(groupId: string): ShareGroupCoordinator<T> {
  if (!coordinators.has(groupId)) {
    coordinators.set(groupId, new ShareGroupCoordinator<T>())
  }
  return coordinators.get(groupId) as ShareGroupCoordinator<T>
}

// ============================================================================
// ShareGroupClient
// ============================================================================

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
export class ShareGroupClient<T = unknown> {
  /** Client configuration with defaults applied */
  private readonly config: Required<Pick<ShareGroupConfig, 'groupId' | 'acquisitionTimeout' | 'maxInflight'>> & ShareGroupConfig

  /** Unique member ID for this client instance */
  private readonly memberId: string

  /** Locally tracked acquired messages */
  private acquired: Map<string, AcquiredMessage<T>> = new Map()

  /** Reference to the coordinator for this group */
  private readonly coordinator: ShareGroupCoordinator<T>

  /** Whether the client has been disconnected */
  private disconnected = false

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
  constructor(config: ShareGroupConfig) {
    // Validate configuration
    if (!config.groupId || typeof config.groupId !== 'string') {
      throw new InvalidConfigError('groupId is required and must be a string')
    }

    this.config = {
      acquisitionTimeout: DEFAULT_ACQUISITION_TIMEOUT,
      maxInflight: DEFAULT_MAX_INFLIGHT,
      ...config,
    }

    // Generate unique member ID
    this.memberId = `share-${Date.now()}-${Math.random().toString(36).slice(2)}`
    this.coordinator = getCoordinator<T>(config.groupId)
  }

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
  getMemberId(): string {
    return this.memberId
  }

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
  async acquire(options: {
    maxMessages?: number
    topic?: string
  } = {}): Promise<AcquiredMessage<T>[]> {
    this.ensureConnected()

    const requestedMax = options.maxMessages ?? 10

    // Handle invalid maxMessages
    if (requestedMax <= 0) {
      return []
    }

    // Calculate how many more messages we can acquire within maxInflight limit
    const availableCapacity = this.config.maxInflight - this.acquired.size
    const maxMessages = Math.min(requestedMax, availableCapacity)

    if (maxMessages <= 0) {
      return []
    }

    // Check and release timeouts first
    await this.checkTimeouts()

    // Acquire from coordinator
    const messages = this.coordinator.acquire(this.memberId, maxMessages, options.topic)

    // Track locally
    for (const msg of messages) {
      this.acquired.set(msg._acquisitionId, msg)
    }

    return messages
  }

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
  async accept(acquisitionIdOrOffset: string | bigint): Promise<void> {
    this.ensureConnected()

    const acquisitionId = this.resolveAcquisitionId(acquisitionIdOrOffset)

    // Notify coordinator first - it will throw appropriate errors
    // "Acquisition not found" if ID doesn't exist
    // "Message not acquired by this client" if owned by another member
    this.coordinator.accept(acquisitionId, this.memberId)

    // Remove from local tracking
    this.acquired.delete(acquisitionId)
  }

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
  async release(acquisitionIdOrOffset: string | bigint): Promise<void> {
    this.ensureConnected()

    const acquisitionId = this.resolveAcquisitionId(acquisitionIdOrOffset)

    // Notify coordinator first - it will throw appropriate errors
    // "Acquisition not found" if ID doesn't exist
    // "Message not acquired by this client" if owned by another member
    this.coordinator.release(acquisitionId, this.memberId)

    // Remove from local tracking
    this.acquired.delete(acquisitionId)
  }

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
  async reject(acquisitionIdOrOffset: string | bigint, error?: string): Promise<void> {
    this.ensureConnected()

    const acquisitionId = this.resolveAcquisitionId(acquisitionIdOrOffset)

    // Notify coordinator first - it will throw appropriate errors
    // "Acquisition not found" if ID doesn't exist
    // "Message not acquired by this client" if owned by another member
    this.coordinator.reject(acquisitionId, this.memberId, error)

    // Remove from local tracking
    this.acquired.delete(acquisitionId)
  }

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
  getAcquired(): AcquiredMessage<T>[] {
    return Array.from(this.acquired.values())
  }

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
  getInflightCount(): number {
    return this.acquired.size
  }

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
  async checkTimeouts(): Promise<number> {
    const timeout = this.config.acquisitionTimeout

    // Check server-side timeouts
    const serverReleased = this.coordinator.checkTimeouts(timeout)

    // Check local timeouts and clean up
    const now = Date.now()
    const timedOutIds: string[] = []

    for (const [id, msg] of this.acquired) {
      if (now - msg._acquiredAt > timeout) {
        timedOutIds.push(id)
      }
    }

    // Remove timed-out messages from local cache
    for (const id of timedOutIds) {
      this.acquired.delete(id)
    }

    return Math.max(serverReleased, timedOutIds.length)
  }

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
  async disconnect(): Promise<void> {
    if (this.disconnected) {
      return // Already disconnected
    }

    // Release all locally tracked messages
    const acquiredIds = Array.from(this.acquired.keys())
    for (const id of acquiredIds) {
      try {
        await this.release(id)
      } catch {
        // Ignore errors during disconnect - message may already be released
      }
    }

    // Also release on server side (handles any we missed)
    this.coordinator.releaseAllForMember(this.memberId)

    // Clear local state
    this.acquired.clear()
    this.disconnected = true
  }

  /**
   * Resolve an acquisition ID from either a string ID or a message offset.
   *
   * @param acquisitionIdOrOffset - The acquisition ID or message offset
   * @returns The acquisition ID string
   * @throws {AcquisitionNotFoundError} If the offset doesn't map to an acquisition
   * @private
   */
  private resolveAcquisitionId(acquisitionIdOrOffset: string | bigint): string {
    if (typeof acquisitionIdOrOffset === 'string') {
      return acquisitionIdOrOffset
    }

    // Find by offset
    const acquisitionId = this.findAcquisitionIdByOffset(acquisitionIdOrOffset)
    if (!acquisitionId) {
      throw new ShareGroupError('Acquisition not found')
    }
    return acquisitionId
  }

  /**
   * Find an acquisition ID by message offset.
   *
   * @param offset - The message offset
   * @returns The acquisition ID or null if not found
   * @private
   */
  private findAcquisitionIdByOffset(offset: bigint): string | null {
    for (const msg of this.acquired.values()) {
      if (msg._offset === offset) {
        return msg._acquisitionId
      }
    }
    return null
  }

  /**
   * Ensure the client is still connected.
   *
   * @throws {ClientDisconnectedError} If the client has been disconnected
   * @private
   */
  private ensureConnected(): void {
    if (this.disconnected) {
      throw new ClientDisconnectedError()
    }
  }
}

// ============================================================================
// Factory Function
// ============================================================================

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
export function createShareGroup<T = unknown>(config: ShareGroupConfig): ShareGroupClient<T> {
  return new ShareGroupClient<T>(config)
}

// ============================================================================
// Testing Utilities
// ============================================================================

/**
 * Seed messages for testing purposes.
 *
 * **Note**: This is not part of the public API and should only be used in tests.
 *
 * @param groupId - The share group ID
 * @param messages - Messages to seed
 * @internal
 */
export function _seedMessagesForTesting<T>(groupId: string, messages: KafkaLakeMessage<T>[]): void {
  const coordinator = getCoordinator<T>(groupId)
  coordinator.seedMessages(messages)
}

/**
 * Clear all coordinators for testing purposes.
 *
 * **Note**: This is not part of the public API and should only be used in tests.
 *
 * @internal
 */
export function _clearCoordinatorsForTesting(): void {
  coordinators.clear()
}

// ============================================================================
// Default Export
// ============================================================================

export default ShareGroupClient
