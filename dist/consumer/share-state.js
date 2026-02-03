/**
 * Share Group State Management
 *
 * Handles message acquisition, tracking, and redelivery for share groups
 * (KIP-932 style per-message acknowledgment).
 *
 * @module consumer/share-state
 */
import { toOffset, toTimestampNs, toPartitionId } from '../types/branded-types.js';
import { offsetToString, stringToOffset } from '../utils/offset-utils.js';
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
    inFlight = new Map();
    /** Tracked message states (persisted) */
    trackedMessages = new Map();
    /** Released messages awaiting redelivery */
    releasedMessages = new Map();
    /** Acquisition timeout in milliseconds */
    acquisitionTimeout = 30000;
    /** Maximum delivery attempts before rejecting */
    maxDeliveryAttempts = 5;
    /**
     * Get the current acquisition timeout
     */
    getAcquisitionTimeout() {
        return this.acquisitionTimeout;
    }
    /**
     * Set the acquisition timeout
     *
     * @param timeout - Timeout in milliseconds
     */
    setAcquisitionTimeout(timeout) {
        this.acquisitionTimeout = timeout;
    }
    /**
     * Set the maximum delivery attempts
     *
     * @param attempts - Maximum attempts before rejection
     */
    setMaxDeliveryAttempts(attempts) {
        this.maxDeliveryAttempts = attempts;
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
    getInFlightOffsets(topic, partition) {
        const offsets = new Set();
        for (const inFlight of this.inFlight.values()) {
            if (inFlight.topic === topic && inFlight.message._partition === partition) {
                offsets.add(inFlight.message._offset.toString());
            }
        }
        return offsets;
    }
    /**
     * Get released messages for a topic-partition
     *
     * @param topic - Topic name
     * @param partition - Partition ID
     * @returns Array of released messages sorted by offset
     */
    getReleasedMessages(topic, partition) {
        const keyPrefix = `${topic}-${partition}`;
        const messages = [];
        for (const [key, released] of this.releasedMessages) {
            if (key.startsWith(keyPrefix)) {
                messages.push(released);
            }
        }
        // Sort by offset for ordered processing
        messages.sort((a, b) => Number(a.offset - b.offset));
        return messages;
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
    trackAcquired(message, topic, memberId, attempts = 1) {
        const now = Date.now();
        const acquisitionId = `${memberId}-${message._offset}-${now}`;
        const inFlight = {
            message,
            topic,
            acquisitionId,
            acquiredBy: memberId,
            acquiredAt: now,
            state: 'acquired',
            attempts,
        };
        this.inFlight.set(acquisitionId, inFlight);
        return inFlight;
    }
    /**
     * Remove a released message from the redelivery queue
     *
     * @param topic - Topic name
     * @param partition - Partition ID
     * @param offset - Message offset
     */
    removeReleasedMessage(topic, partition, offset) {
        const key = `${topic}-${partition}-${offset}`;
        this.releasedMessages.delete(key);
    }
    /**
     * Get an in-flight message by acquisition ID
     *
     * @param acquisitionId - The acquisition identifier
     * @returns The in-flight message or undefined
     */
    getInFlight(acquisitionId) {
        return this.inFlight.get(acquisitionId);
    }
    /**
     * Accept a message (acknowledge successful processing)
     *
     * @param acquisitionId - The acquisition identifier
     * @returns The accepted message's topic and offset info
     * @throws Error if acquisition not found
     */
    accept(acquisitionId) {
        const inFlight = this.inFlight.get(acquisitionId);
        if (!inFlight) {
            throw new Error('Acquisition not found');
        }
        inFlight.state = 'accepted';
        const { message, topic } = inFlight;
        const offset = typeof message._offset === 'bigint'
            ? message._offset
            : stringToOffset(String(message._offset));
        this.inFlight.delete(acquisitionId);
        return { topic, partition: message._partition, offset };
    }
    /**
     * Release a message for retry
     *
     * @param acquisitionId - The acquisition identifier
     * @throws Error if acquisition not found
     */
    release(acquisitionId) {
        const inFlight = this.inFlight.get(acquisitionId);
        if (!inFlight) {
            throw new Error('Acquisition not found');
        }
        inFlight.state = 'released';
        // Track for redelivery with full message data
        const key = `${inFlight.topic}-${inFlight.message._partition}-${inFlight.message._offset}`;
        this.releasedMessages.set(key, {
            topic: inFlight.topic,
            partition: inFlight.message._partition,
            offset: inFlight.message._offset,
            attempts: inFlight.attempts,
            releasedAt: Date.now(),
            message: inFlight.message,
        });
        this.inFlight.delete(acquisitionId);
    }
    /**
     * Reject a message (send to DLQ, skip it)
     *
     * @param acquisitionId - The acquisition identifier
     * @param error - Optional error message
     * @returns The rejected message's topic and offset info
     * @throws Error if acquisition not found
     */
    reject(acquisitionId, error) {
        const inFlight = this.inFlight.get(acquisitionId);
        if (!inFlight) {
            throw new Error('Acquisition not found');
        }
        inFlight.state = 'rejected';
        if (error) {
            inFlight.lastError = error;
        }
        const { message, topic } = inFlight;
        const offset = typeof message._offset === 'bigint'
            ? message._offset
            : stringToOffset(String(message._offset));
        this.inFlight.delete(acquisitionId);
        return { topic, partition: message._partition, offset };
    }
    /**
     * Release all messages acquired by a member
     *
     * Used when a member disconnects or leaves the group
     *
     * @param memberId - The member ID
     */
    releaseAllForMember(memberId) {
        const now = Date.now();
        const toRelease = [];
        for (const [acquisitionId, inFlight] of this.inFlight) {
            if (inFlight.acquiredBy === memberId && inFlight.state === 'acquired') {
                toRelease.push(acquisitionId);
            }
        }
        for (const acquisitionId of toRelease) {
            const inFlight = this.inFlight.get(acquisitionId);
            inFlight.state = 'released';
            const key = `${inFlight.topic}-${inFlight.message._partition}-${inFlight.message._offset}`;
            this.releasedMessages.set(key, {
                topic: inFlight.topic,
                partition: inFlight.message._partition,
                offset: inFlight.message._offset,
                attempts: inFlight.attempts,
                releasedAt: now,
                message: inFlight.message,
            });
            this.inFlight.delete(acquisitionId);
        }
    }
    /**
     * Check for timed-out acquisitions and release or reject them
     *
     * @param advanceOffset - Callback to advance offset for rejected messages
     * @returns Number of messages released or rejected
     */
    checkTimeouts(advanceOffset) {
        const now = Date.now();
        const toProcess = [];
        for (const [acquisitionId, inFlight] of this.inFlight) {
            if (inFlight.state === 'acquired' && inFlight.acquiredAt) {
                if (now - inFlight.acquiredAt > this.acquisitionTimeout) {
                    toProcess.push(acquisitionId);
                }
            }
        }
        let processed = 0;
        for (const acquisitionId of toProcess) {
            const inFlight = this.inFlight.get(acquisitionId);
            if (inFlight.attempts >= this.maxDeliveryAttempts) {
                // Auto-reject after max attempts
                inFlight.state = 'rejected';
                inFlight.lastError = 'Max delivery attempts exceeded';
                advanceOffset(inFlight.topic, inFlight.message._partition, inFlight.message._offset + 1n);
            }
            else {
                // Release for redelivery
                inFlight.state = 'released';
                const key = `${inFlight.topic}-${inFlight.message._partition}-${inFlight.message._offset}`;
                this.releasedMessages.set(key, {
                    topic: inFlight.topic,
                    partition: inFlight.message._partition,
                    offset: inFlight.message._offset,
                    attempts: inFlight.attempts,
                    releasedAt: now,
                    message: inFlight.message,
                });
            }
            this.inFlight.delete(acquisitionId);
            processed++;
        }
        return processed;
    }
    /**
     * Get the earliest acquisition timeout time
     *
     * @returns Timestamp of earliest timeout, or Infinity if none
     */
    getEarliestTimeout() {
        let earliest = Infinity;
        for (const inFlight of this.inFlight.values()) {
            if (inFlight.state === 'acquired' && inFlight.acquiredAt) {
                const timeoutAt = inFlight.acquiredAt + this.acquisitionTimeout;
                if (timeoutAt < earliest) {
                    earliest = timeoutAt;
                }
            }
        }
        return earliest;
    }
    /**
     * Check if there are in-flight messages
     */
    hasInFlightMessages() {
        return this.inFlight.size > 0;
    }
    /**
     * Get state snapshot for debugging
     */
    getStateSnapshot() {
        return {
            trackedMessages: this.trackedMessages.size,
            inFlight: this.inFlight.size,
            acquisitionTimeout: this.acquisitionTimeout,
            releasedMessages: this.releasedMessages.size,
        };
    }
    /**
     * Seed tracked messages (for testing)
     *
     * @param topic - Topic name
     * @param messages - Messages to seed
     */
    seedMessages(topic, messages) {
        for (const msg of messages) {
            const messageId = `${topic}-${msg._partition}-${msg._offset}`;
            this.trackedMessages.set(messageId, {
                messageId,
                offset: msg._offset.toString(),
                partition: msg._partition,
                topic,
                state: 'available',
                attempts: 0,
            });
        }
    }
    // ==================== Serialization ====================
    /**
     * Serialize in-flight messages for storage
     */
    serializeInFlight() {
        const result = {};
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
            };
        }
        return result;
    }
    /**
     * Deserialize in-flight messages from storage
     */
    deserializeInFlight(data) {
        this.inFlight = new Map(Object.entries(data).map(([id, entry]) => [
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
        ]));
    }
    /**
     * Serialize released messages for storage
     */
    serializeReleased() {
        const result = {};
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
            };
        }
        return result;
    }
    /**
     * Deserialize released messages from storage
     */
    deserializeReleased(data) {
        this.releasedMessages = new Map(Object.entries(data).map(([key, entry]) => [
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
        ]));
    }
    /**
     * Serialize tracked messages for storage
     */
    serializeTracked() {
        return Object.fromEntries(this.trackedMessages);
    }
    /**
     * Deserialize tracked messages from storage
     */
    deserializeTracked(data) {
        this.trackedMessages = new Map(Object.entries(data));
    }
}
//# sourceMappingURL=share-state.js.map