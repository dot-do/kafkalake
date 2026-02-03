/**
 * Share Group State Management
 *
 * Handles message acquisition, tracking, and redelivery for share groups
 * (KIP-932 style per-message acknowledgment).
 *
 * @module consumer/share-state
 */
import type { KafkaLakeMessage, ShareMessageState } from '../types.js';
/**
 * In-flight message being processed by a consumer
 */
export interface InFlightMessage {
    /** The message being processed */
    message: KafkaLakeMessage;
    /** Topic the message belongs to */
    topic: string;
    /** Unique acquisition identifier */
    acquisitionId: string;
    /** Member ID that acquired this message */
    acquiredBy: string;
    /** Timestamp when message was acquired */
    acquiredAt: number;
    /** Current state of the message */
    state: ShareMessageState;
    /** Number of delivery attempts */
    attempts: number;
    /** Error from last processing attempt */
    lastError?: string;
}
/**
 * Released message awaiting redelivery
 *
 * Stores the full message to avoid re-fetching from partition
 */
export interface ReleasedMessage {
    /** Topic the message belongs to */
    topic: string;
    /** Partition the message is from */
    partition: number;
    /** Message offset */
    offset: bigint;
    /** Number of delivery attempts so far */
    attempts: number;
    /** Timestamp when message was released */
    releasedAt: number;
    /** Full message data for redelivery */
    message: KafkaLakeMessage;
}
/**
 * Tracked message state (persisted)
 */
export interface TrackedMessageState {
    /** Unique message identifier */
    messageId: string;
    /** Message offset as string (for storage) */
    offset: string;
    /** Partition ID */
    partition: number;
    /** Topic name */
    topic: string;
    /** Current state */
    state: ShareMessageState;
    /** Number of delivery attempts */
    attempts: number;
    /** Error from last attempt */
    lastError?: string;
    /** Member that acquired the message */
    acquiredBy?: string;
    /** Timestamp of acquisition */
    acquiredAt?: number;
    /** Acquisition ID */
    acquisitionId?: string;
}
/**
 * Serializable format for in-flight messages (JSON storage)
 */
export interface SerializedInFlight {
    topic: string;
    acquisitionId: string;
    acquiredBy: string;
    acquiredAt: number;
    state: ShareMessageState;
    attempts: number;
    lastError?: string;
    message: {
        _offset: string;
        _ts: string;
        _partition: number;
        _key?: string | number | Uint8Array;
        _value: unknown;
    };
}
/**
 * Serializable format for released messages (JSON storage)
 */
export interface SerializedReleased {
    topic: string;
    partition: number;
    offset: string;
    attempts: number;
    releasedAt: number;
    message: {
        _offset: string;
        _ts: string;
        _partition: number;
        _key?: string | number | Uint8Array;
        _value: unknown;
    };
}
/**
 * Share group state snapshot for debugging
 */
export interface ShareGroupStateSnapshot {
    /** Count of tracked messages */
    trackedMessages: number;
    /** Count of in-flight messages */
    inFlight: number;
    /** Acquisition timeout in ms */
    acquisitionTimeout: number;
    /** Count of released messages awaiting redelivery */
    releasedMessages: number;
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
export declare class ShareGroupStateManager {
    /** In-flight messages being processed */
    private inFlight;
    /** Tracked message states (persisted) */
    private trackedMessages;
    /** Released messages awaiting redelivery */
    private releasedMessages;
    /** Acquisition timeout in milliseconds */
    private acquisitionTimeout;
    /** Maximum delivery attempts before rejecting */
    private maxDeliveryAttempts;
    /**
     * Get the current acquisition timeout
     */
    getAcquisitionTimeout(): number;
    /**
     * Set the acquisition timeout
     *
     * @param timeout - Timeout in milliseconds
     */
    setAcquisitionTimeout(timeout: number): void;
    /**
     * Set the maximum delivery attempts
     *
     * @param attempts - Maximum attempts before rejection
     */
    setMaxDeliveryAttempts(attempts: number): void;
    /**
     * Get in-flight offsets for a topic-partition
     *
     * Used to avoid double-delivery of messages
     *
     * @param topic - Topic name
     * @param partition - Partition ID
     * @returns Set of offset strings currently in-flight
     */
    getInFlightOffsets(topic: string, partition: number): Set<string>;
    /**
     * Get released messages for a topic-partition
     *
     * @param topic - Topic name
     * @param partition - Partition ID
     * @returns Array of released messages sorted by offset
     */
    getReleasedMessages(topic: string, partition: number): ReleasedMessage[];
    /**
     * Track a newly acquired message
     *
     * @param message - The message being acquired
     * @param topic - Topic name
     * @param memberId - Member acquiring the message
     * @param attempts - Current attempt count (default: 1)
     * @returns The in-flight message record
     */
    trackAcquired(message: KafkaLakeMessage, topic: string, memberId: string, attempts?: number): InFlightMessage;
    /**
     * Remove a released message from the redelivery queue
     *
     * @param topic - Topic name
     * @param partition - Partition ID
     * @param offset - Message offset
     */
    removeReleasedMessage(topic: string, partition: number, offset: bigint): void;
    /**
     * Get an in-flight message by acquisition ID
     *
     * @param acquisitionId - The acquisition identifier
     * @returns The in-flight message or undefined
     */
    getInFlight(acquisitionId: string): InFlightMessage | undefined;
    /**
     * Accept a message (acknowledge successful processing)
     *
     * @param acquisitionId - The acquisition identifier
     * @returns The accepted message's topic and offset info
     * @throws Error if acquisition not found
     */
    accept(acquisitionId: string): {
        topic: string;
        partition: number;
        offset: bigint;
    };
    /**
     * Release a message for retry
     *
     * @param acquisitionId - The acquisition identifier
     * @throws Error if acquisition not found
     */
    release(acquisitionId: string): void;
    /**
     * Reject a message (send to DLQ, skip it)
     *
     * @param acquisitionId - The acquisition identifier
     * @param error - Optional error message
     * @returns The rejected message's topic and offset info
     * @throws Error if acquisition not found
     */
    reject(acquisitionId: string, error?: string): {
        topic: string;
        partition: number;
        offset: bigint;
    };
    /**
     * Release all messages acquired by a member
     *
     * Used when a member disconnects or leaves the group
     *
     * @param memberId - The member ID
     */
    releaseAllForMember(memberId: string): void;
    /**
     * Check for timed-out acquisitions and release or reject them
     *
     * @param advanceOffset - Callback to advance offset for rejected messages
     * @returns Number of messages released or rejected
     */
    checkTimeouts(advanceOffset: (topic: string, partition: number, offset: bigint) => void): number;
    /**
     * Get the earliest acquisition timeout time
     *
     * @returns Timestamp of earliest timeout, or Infinity if none
     */
    getEarliestTimeout(): number;
    /**
     * Check if there are in-flight messages
     */
    hasInFlightMessages(): boolean;
    /**
     * Get state snapshot for debugging
     */
    getStateSnapshot(): ShareGroupStateSnapshot;
    /**
     * Seed tracked messages (for testing)
     *
     * @param topic - Topic name
     * @param messages - Messages to seed
     */
    seedMessages(topic: string, messages: KafkaLakeMessage[]): void;
    /**
     * Serialize in-flight messages for storage
     */
    serializeInFlight(): Record<string, SerializedInFlight>;
    /**
     * Deserialize in-flight messages from storage
     */
    deserializeInFlight(data: Record<string, SerializedInFlight>): void;
    /**
     * Serialize released messages for storage
     */
    serializeReleased(): Record<string, SerializedReleased>;
    /**
     * Deserialize released messages from storage
     */
    deserializeReleased(data: Record<string, SerializedReleased>): void;
    /**
     * Serialize tracked messages for storage
     */
    serializeTracked(): Record<string, TrackedMessageState>;
    /**
     * Deserialize tracked messages from storage
     */
    deserializeTracked(data: Record<string, TrackedMessageState>): void;
}
//# sourceMappingURL=share-state.d.ts.map