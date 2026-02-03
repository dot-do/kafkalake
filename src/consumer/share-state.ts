/**
 * Share Group State Management
 *
 * Handles message acquisition, tracking, and redelivery for share groups
 * (KIP-932 style per-message acknowledgment).
 *
 * @module consumer/share-state
 */

import type { KafkaLakeMessage, ShareMessageState, AcquiredMessage, PartitionId } from '../types.js'
import { ConsumerError } from '../errors.js'
import { toOffset, toTimestampNs, toPartitionId } from '../types/branded-types.js'
import { offsetToString, stringToOffset } from '../utils/offset-utils.js'

/**
 * In-flight message being processed by a consumer
 */
export interface InFlightMessage {
  /** The message being processed */
  message: KafkaLakeMessage
  /** Topic the message belongs to */
  topic: string
  /** Unique acquisition identifier */
  acquisitionId: string
  /** Member ID that acquired this message */
  acquiredBy: string
  /** Timestamp when message was acquired */
  acquiredAt: number
  /** Current state of the message */
  state: ShareMessageState
  /** Number of delivery attempts */
  attempts: number
  /** Error from last processing attempt */
  lastError?: string | undefined
}

/**
 * Released message awaiting redelivery
 *
 * Stores the full message to avoid re-fetching from partition
 */
export interface ReleasedMessage {
  /** Topic the message belongs to */
  topic: string
  /** Partition the message is from */
  partition: number
  /** Message offset */
  offset: bigint
  /** Number of delivery attempts so far */
  attempts: number
  /** Timestamp when message was released */
  releasedAt: number
  /** Full message data for redelivery */
  message: KafkaLakeMessage
}

/**
 * Tracked message state (persisted)
 */
export interface TrackedMessageState {
  /** Unique message identifier */
  messageId: string
  /** Message offset as string (for storage) */
  offset: string
  /** Partition ID */
  partition: number
  /** Topic name */
  topic: string
  /** Current state */
  state: ShareMessageState
  /** Number of delivery attempts */
  attempts: number
  /** Error from last attempt */
  lastError?: string
  /** Member that acquired the message */
  acquiredBy?: string
  /** Timestamp of acquisition */
  acquiredAt?: number
  /** Acquisition ID */
  acquisitionId?: string
}

/**
 * Serializable format for in-flight messages (JSON storage)
 */
export interface SerializedInFlight {
  topic: string
  acquisitionId: string
  acquiredBy: string
  acquiredAt: number
  state: ShareMessageState
  attempts: number
  lastError?: string | undefined
  message: {
    _offset: string
    _ts: string
    _partition: number
    _key?: string | number | Uint8Array | undefined
    _value: unknown
  }
}

/**
 * Serializable format for released messages (JSON storage)
 */
export interface SerializedReleased {
  topic: string
  partition: number
  offset: string
  attempts: number
  releasedAt: number
  message: {
    _offset: string
    _ts: string
    _partition: number
    _key?: string | number | Uint8Array | undefined
    _value: unknown
  }
}

/**
 * Share group state snapshot for debugging
 */
export interface ShareGroupStateSnapshot {
  /** Count of tracked messages */
  trackedMessages: number
  /** Count of in-flight messages */
  inFlight: number
  /** Acquisition timeout in ms */
  acquisitionTimeout: number
  /** Count of released messages awaiting redelivery */
  releasedMessages: number
}

/**
 * Share Group State Manager
 *
 * Manages message acquisition, tracking, and redelivery for share groups.
 * This class handles the core state management logic and can be used
 * by the ConsumerGroupDO or independently for testing.
 *
 * @example
 * ```typescript
 * const manager = new ShareGroupStateManager()
 * manager.setAcquisitionTimeout(30000)
 *
 * // Track an acquired message
 * const inFlight = manager.trackAcquired(message, topic, memberId)
 *
 * // Accept or release the message
 * manager.accept(inFlight.acquisitionId)
 * // or
 * manager.release(inFlight.acquisitionId)
 * ```
 */
export class ShareGroupStateManager {
  /** In-flight messages being processed */
  private inFlight = new Map<string, InFlightMessage>()

  /** Tracked message states (persisted) */
  private trackedMessages = new Map<string, TrackedMessageState>()

  /** Released messages awaiting redelivery */
  private releasedMessages = new Map<string, ReleasedMessage>()

  /** Acquisition timeout in milliseconds */
  private acquisitionTimeout = 30000

  /** Maximum delivery attempts before rejecting */
  private maxDeliveryAttempts = 5

  /**
   * Get the current acquisition timeout
   */
  getAcquisitionTimeout(): number {
    return this.acquisitionTimeout
  }

  /**
   * Set the acquisition timeout
   *
   * @param timeout - Timeout in milliseconds
   */
  setAcquisitionTimeout(timeout: number): void {
    this.acquisitionTimeout = timeout
  }

  /**
   * Set the maximum delivery attempts
   *
   * @param attempts - Maximum attempts before rejection
   */
  setMaxDeliveryAttempts(attempts: number): void {
    this.maxDeliveryAttempts = attempts
  }

  /**
   * Get in-flight offsets for a topic-partition
   *
   * Used to avoid double-delivery of messages
   *
   * @param topic - Topic name
   * @param partition - Partition ID
   * @returns Set of offset strings currently in-flight
   */
  getInFlightOffsets(topic: string, partition: number): Set<string> {
    const offsets = new Set<string>()

    for (const inFlight of this.inFlight.values()) {
      if (inFlight.topic === topic && inFlight.message._partition === partition) {
        offsets.add(inFlight.message._offset.toString())
      }
    }

    return offsets
  }

  /**
   * Get released messages for a topic-partition
   *
   * @param topic - Topic name
   * @param partition - Partition ID
   * @returns Array of released messages sorted by offset
   */
  getReleasedMessages(topic: string, partition: number): ReleasedMessage[] {
    const keyPrefix = `${topic}-${partition}`
    const messages: ReleasedMessage[] = []

    for (const [key, released] of this.releasedMessages) {
      if (key.startsWith(keyPrefix)) {
        messages.push(released)
      }
    }

    // Sort by offset for ordered processing
    messages.sort((a, b) => Number(a.offset - b.offset))
    return messages
  }

  /**
   * Track a newly acquired message
   *
   * @param message - The message being acquired
   * @param topic - Topic name
   * @param memberId - Member acquiring the message
   * @param attempts - Current attempt count (default: 1)
   * @returns The in-flight message record
   */
  trackAcquired(
    message: KafkaLakeMessage,
    topic: string,
    memberId: string,
    attempts = 1
  ): InFlightMessage {
    const now = Date.now()
    const acquisitionId = `${memberId}-${message._offset}-${now}`

    const inFlight: InFlightMessage = {
      message,
      topic,
      acquisitionId,
      acquiredBy: memberId,
      acquiredAt: now,
      state: 'acquired',
      attempts,
    }

    this.inFlight.set(acquisitionId, inFlight)
    return inFlight
  }

  /**
   * Remove a released message from the redelivery queue
   *
   * @param topic - Topic name
   * @param partition - Partition ID
   * @param offset - Message offset
   */
  removeReleasedMessage(topic: string, partition: number, offset: bigint): void {
    const key = `${topic}-${partition}-${offset}`
    this.releasedMessages.delete(key)
  }

  /**
   * Get an in-flight message by acquisition ID
   *
   * @param acquisitionId - The acquisition identifier
   * @returns The in-flight message or undefined
   */
  getInFlight(acquisitionId: string): InFlightMessage | undefined {
    return this.inFlight.get(acquisitionId)
  }

  /**
   * Accept a message (acknowledge successful processing)
   *
   * @param acquisitionId - The acquisition identifier
   * @returns The accepted message's topic and offset info
   * @throws Error if acquisition not found
   */
  accept(acquisitionId: string): { topic: string; partition: number; offset: bigint } {
    const inFlight = this.inFlight.get(acquisitionId)
    if (!inFlight) {
      throw new ConsumerError(`Acquisition not found: ${acquisitionId}`)
    }

    inFlight.state = 'accepted'

    const { message, topic } = inFlight
    const offset = typeof message._offset === 'bigint'
      ? message._offset
      : stringToOffset(String(message._offset))

    this.inFlight.delete(acquisitionId)

    return { topic, partition: message._partition, offset }
  }

  /**
   * Release a message for retry
   *
   * @param acquisitionId - The acquisition identifier
   * @throws Error if acquisition not found
   */
  release(acquisitionId: string): void {
    const inFlight = this.inFlight.get(acquisitionId)
    if (!inFlight) {
      throw new ConsumerError(`Acquisition not found: ${acquisitionId}`)
    }

    inFlight.state = 'released'

    // Track for redelivery with full message data
    const key = `${inFlight.topic}-${inFlight.message._partition}-${inFlight.message._offset}`
    this.releasedMessages.set(key, {
      topic: inFlight.topic,
      partition: inFlight.message._partition,
      offset: inFlight.message._offset,
      attempts: inFlight.attempts,
      releasedAt: Date.now(),
      message: inFlight.message,
    })

    this.inFlight.delete(acquisitionId)
  }

  /**
   * Reject a message (send to DLQ, skip it)
   *
   * @param acquisitionId - The acquisition identifier
   * @param error - Optional error message
   * @returns The rejected message's topic and offset info
   * @throws Error if acquisition not found
   */
  reject(acquisitionId: string, error?: string): { topic: string; partition: number; offset: bigint } {
    const inFlight = this.inFlight.get(acquisitionId)
    if (!inFlight) {
      throw new ConsumerError(`Acquisition not found: ${acquisitionId}`)
    }

    inFlight.state = 'rejected'
    if (error) {
      inFlight.lastError = error
    }

    const { message, topic } = inFlight
    const offset = typeof message._offset === 'bigint'
      ? message._offset
      : stringToOffset(String(message._offset))

    this.inFlight.delete(acquisitionId)

    return { topic, partition: message._partition, offset }
  }

  /**
   * Release all messages acquired by a member
   *
   * Used when a member disconnects or leaves the group
   *
   * @param memberId - The member ID
   */
  releaseAllForMember(memberId: string): void {
    const now = Date.now()
    const toRelease: string[] = []

    for (const [acquisitionId, inFlight] of this.inFlight) {
      if (inFlight.acquiredBy === memberId && inFlight.state === 'acquired') {
        toRelease.push(acquisitionId)
      }
    }

    for (const acquisitionId of toRelease) {
      const inFlight = this.inFlight.get(acquisitionId)!
      inFlight.state = 'released'

      const key = `${inFlight.topic}-${inFlight.message._partition}-${inFlight.message._offset}`
      this.releasedMessages.set(key, {
        topic: inFlight.topic,
        partition: inFlight.message._partition,
        offset: inFlight.message._offset,
        attempts: inFlight.attempts,
        releasedAt: now,
        message: inFlight.message,
      })

      this.inFlight.delete(acquisitionId)
    }
  }

  /**
   * Check for timed-out acquisitions and release or reject them
   *
   * @param advanceOffset - Callback to advance offset for rejected messages
   * @returns Number of messages released or rejected
   */
  checkTimeouts(
    advanceOffset: (topic: string, partition: number, offset: bigint) => void
  ): number {
    const now = Date.now()
    const toProcess: string[] = []

    for (const [acquisitionId, inFlight] of this.inFlight) {
      if (inFlight.state === 'acquired' && inFlight.acquiredAt) {
        if (now - inFlight.acquiredAt > this.acquisitionTimeout) {
          toProcess.push(acquisitionId)
        }
      }
    }

    let processed = 0
    for (const acquisitionId of toProcess) {
      const inFlight = this.inFlight.get(acquisitionId)!

      if (inFlight.attempts >= this.maxDeliveryAttempts) {
        // Auto-reject after max attempts
        inFlight.state = 'rejected'
        inFlight.lastError = 'Max delivery attempts exceeded'
        advanceOffset(inFlight.topic, inFlight.message._partition, inFlight.message._offset + 1n)
      } else {
        // Release for redelivery
        inFlight.state = 'released'
        const key = `${inFlight.topic}-${inFlight.message._partition}-${inFlight.message._offset}`
        this.releasedMessages.set(key, {
          topic: inFlight.topic,
          partition: inFlight.message._partition,
          offset: inFlight.message._offset,
          attempts: inFlight.attempts,
          releasedAt: now,
          message: inFlight.message,
        })
      }

      this.inFlight.delete(acquisitionId)
      processed++
    }

    return processed
  }

  /**
   * Get the earliest acquisition timeout time
   *
   * @returns Timestamp of earliest timeout, or Infinity if none
   */
  getEarliestTimeout(): number {
    let earliest = Infinity

    for (const inFlight of this.inFlight.values()) {
      if (inFlight.state === 'acquired' && inFlight.acquiredAt) {
        const timeoutAt = inFlight.acquiredAt + this.acquisitionTimeout
        if (timeoutAt < earliest) {
          earliest = timeoutAt
        }
      }
    }

    return earliest
  }

  /**
   * Check if there are in-flight messages
   */
  hasInFlightMessages(): boolean {
    return this.inFlight.size > 0
  }

  /**
   * Get state snapshot for debugging
   */
  getStateSnapshot(): ShareGroupStateSnapshot {
    return {
      trackedMessages: this.trackedMessages.size,
      inFlight: this.inFlight.size,
      acquisitionTimeout: this.acquisitionTimeout,
      releasedMessages: this.releasedMessages.size,
    }
  }

  /**
   * Seed tracked messages (for testing)
   *
   * @param topic - Topic name
   * @param messages - Messages to seed
   */
  seedMessages(topic: string, messages: KafkaLakeMessage[]): void {
    for (const msg of messages) {
      const messageId = `${topic}-${msg._partition}-${msg._offset}`
      this.trackedMessages.set(messageId, {
        messageId,
        offset: msg._offset.toString(),
        partition: msg._partition,
        topic,
        state: 'available',
        attempts: 0,
      })
    }
  }

  // ==================== Serialization ====================

  /**
   * Serialize in-flight messages for storage
   */
  serializeInFlight(): Record<string, SerializedInFlight> {
    const result: Record<string, SerializedInFlight> = {}

    for (const [id, data] of this.inFlight) {
      result[id] = {
        topic: data.topic,
        acquisitionId: data.acquisitionId,
        acquiredBy: data.acquiredBy,
        acquiredAt: data.acquiredAt,
        state: data.state,
        attempts: data.attempts,
        lastError: data.lastError,
        message: {
          _offset: offsetToString(data.message._offset),
          _ts: offsetToString(data.message._ts),
          _partition: data.message._partition,
          _key: data.message._key,
          _value: data.message._value,
        },
      }
    }

    return result
  }

  /**
   * Deserialize in-flight messages from storage
   */
  deserializeInFlight(data: Record<string, SerializedInFlight>): void {
    this.inFlight = new Map(
      Object.entries(data).map(([id, entry]): [string, InFlightMessage] => [
        id,
        {
          topic: entry.topic,
          acquisitionId: entry.acquisitionId,
          acquiredBy: entry.acquiredBy,
          acquiredAt: entry.acquiredAt,
          state: entry.state,
          attempts: entry.attempts,
          lastError: entry.lastError,
          message: {
            _offset: toOffset(stringToOffset(entry.message._offset)),
            _ts: toTimestampNs(stringToOffset(entry.message._ts)),
            _partition: toPartitionId(entry.message._partition),
            _key: entry.message._key,
            _value: entry.message._value,
          },
        },
      ])
    )
  }

  /**
   * Serialize released messages for storage
   */
  serializeReleased(): Record<string, SerializedReleased> {
    const result: Record<string, SerializedReleased> = {}

    for (const [key, data] of this.releasedMessages) {
      result[key] = {
        topic: data.topic,
        partition: data.partition,
        offset: offsetToString(data.offset),
        attempts: data.attempts,
        releasedAt: data.releasedAt,
        message: {
          _offset: offsetToString(data.message._offset),
          _ts: offsetToString(data.message._ts),
          _partition: data.message._partition,
          _key: data.message._key,
          _value: data.message._value,
        },
      }
    }

    return result
  }

  /**
   * Deserialize released messages from storage
   */
  deserializeReleased(data: Record<string, SerializedReleased>): void {
    this.releasedMessages = new Map(
      Object.entries(data).map(([key, entry]): [string, ReleasedMessage] => [
        key,
        {
          topic: entry.topic,
          partition: entry.partition,
          offset: stringToOffset(entry.offset),
          attempts: entry.attempts,
          releasedAt: entry.releasedAt,
          message: {
            _offset: toOffset(stringToOffset(entry.message._offset)),
            _ts: toTimestampNs(stringToOffset(entry.message._ts)),
            _partition: toPartitionId(entry.message._partition),
            _key: entry.message._key,
            _value: entry.message._value,
          },
        },
      ])
    )
  }

  /**
   * Serialize tracked messages for storage
   */
  serializeTracked(): Record<string, TrackedMessageState> {
    return Object.fromEntries(this.trackedMessages)
  }

  /**
   * Deserialize tracked messages from storage
   */
  deserializeTracked(data: Record<string, TrackedMessageState>): void {
    this.trackedMessages = new Map(Object.entries(data))
  }
}
