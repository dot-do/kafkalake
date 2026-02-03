/**
 * Async Iterator implementation for kafka.consume()
 *
 * This module provides a Symbol.asyncIterator interface for consuming messages
 * from KafkaLake topics. It supports:
 *
 * - Consumer group coordination with offset tracking
 * - Auto-commit with configurable intervals
 * - Circuit breaker pattern for auto-commit failures
 * - Streaming and non-streaming (batch) modes
 * - Custom message deserialization
 * - Proper cleanup on iterator close
 *
 * @module consume-iterator
 */
import { ConsumerError } from '../errors.js';
import { noopLogger } from '../logging/index.js';
import { DEFAULT_CONFIG } from '../config.js';
/** Default polling interval when waiting for new messages (in milliseconds) */
const DEFAULT_POLL_INTERVAL_MS = DEFAULT_CONFIG.consumer.pollIntervalMs;
/** Default time to wait for messages before completing in non-streaming mode */
const DEFAULT_MAX_WAIT_MS = DEFAULT_CONFIG.consumer.maxWaitMs;
/** Default maximum number of messages to fetch per batch */
const DEFAULT_MAX_BATCH_SIZE = DEFAULT_CONFIG.consumer.maxBatchSize;
/** Default auto-commit interval (in milliseconds) */
const DEFAULT_AUTO_COMMIT_INTERVAL_MS = DEFAULT_CONFIG.consumer.autoCommitIntervalMs;
/** Default number of failures before circuit breaker opens */
const DEFAULT_CIRCUIT_BREAKER_THRESHOLD = DEFAULT_CONFIG.consumer.autoCommitCircuitBreakerThreshold;
// ============================================================================
// Helper Functions
// ============================================================================
/**
 * Determines the starting offset for consumption based on options priority.
 *
 * Priority order:
 * 1. Explicit offset (if provided)
 * 2. Consumer group offset (if groupId set and not fromBeginning)
 * 3. Beginning (offset 0) if fromBeginning is true
 * 4. Latest (high watermark) as default
 */
async function determineStartOffset(topic, options, deps) {
    // Priority 1: Explicit offset takes precedence
    if (options.offset !== undefined) {
        return options.offset;
    }
    // Priority 2: Consumer group offset (when not starting from beginning)
    if (options.groupId && !options.fromBeginning) {
        const groupOffset = await deps.loadConsumerGroup(options.groupId);
        if (groupOffset !== undefined) {
            return groupOffset;
        }
    }
    // Priority 3: Start from beginning
    if (options.fromBeginning) {
        return 0n;
    }
    // Priority 4: Start from latest (high watermark)
    return await deps.getHighWatermark(topic);
}
/**
 * Applies the custom deserializer to a message if configured.
 */
function applyDeserializer(msg, deserializer) {
    if (!deserializer) {
        return msg;
    }
    return {
        ...msg,
        _value: deserializer(msg._value),
    };
}
/**
 * Checks if auto-commit should be triggered based on message count.
 */
function shouldAutoCommitByCount(options, messagesConsumed, maxBatchSize) {
    return (options.autoCommit !== false &&
        !!options.groupId &&
        messagesConsumed >= maxBatchSize);
}
/**
 * Checks if auto-commit is enabled for the given options.
 */
function isAutoCommitEnabled(options) {
    return options.autoCommit !== false && !!options.groupId;
}
/**
 * Creates an error message from an unknown error.
 */
function toErrorMessage(error) {
    return error instanceof Error ? error.message : String(error);
}
/**
 * Wraps an unknown error into an Error instance.
 */
function toError(error) {
    return error instanceof Error ? error : new Error(String(error));
}
/**
 * Delays execution for the specified duration.
 */
function delay(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
}
// ============================================================================
// Main Factory Function
// ============================================================================
/**
 * Creates an async iterator for consuming messages from a KafkaLake topic.
 *
 * This is the core factory function that constructs a ConsumeIterator with
 * full support for consumer groups, auto-commit, circuit breaker patterns,
 * and both streaming and non-streaming modes.
 *
 * @typeParam T - The type of message payloads
 *
 * @param topic - The topic name to consume from
 * @param options - Configuration options for the consumer
 * @param fetchMessages - Function to fetch messages from storage
 * @param getHighWatermark - Function to get the topic's high watermark
 * @param loadConsumerGroup - Function to load committed offset for a consumer group
 * @param saveConsumerGroup - Function to save committed offset for a consumer group
 *
 * @returns An async iterable that yields messages from the topic
 *
 * @example Basic usage
 * ```typescript
 * const iterator = createConsumeIterator(
 *   'my-topic',
 *   { fromBeginning: true },
 *   fetchMessages,
 *   getHighWatermark,
 *   loadConsumerGroup,
 *   saveConsumerGroup
 * )
 *
 * for await (const msg of iterator) {
 *   console.log(msg._value)
 * }
 * ```
 */
export function createConsumeIterator(topic, options, fetchMessages, getHighWatermark, loadConsumerGroup, saveConsumerGroup, logger = noopLogger) {
    // Bundle dependencies for cleaner passing to helper functions
    const deps = {
        fetchMessages,
        getHighWatermark,
        loadConsumerGroup,
        saveConsumerGroup,
    };
    // Extract configuration with defaults
    const maxBatchSize = options.maxBatchSize ?? DEFAULT_MAX_BATCH_SIZE;
    const maxWaitMs = options.maxWaitMs ?? DEFAULT_MAX_WAIT_MS;
    const autoCommitInterval = options.autoCommitInterval ?? DEFAULT_AUTO_COMMIT_INTERVAL_MS;
    const isStreaming = options.streaming ?? false;
    // Circuit breaker configuration
    const cbConfig = options.autoCommitCircuitBreaker ?? {};
    const failureThreshold = cbConfig.failureThreshold ?? DEFAULT_CIRCUIT_BREAKER_THRESHOLD;
    const throwOnOpen = cbConfig.throwOnOpen ?? true;
    // Shared state across all iterator instances for this consumer
    const shared = {
        offset: undefined,
        circuitBreakerFailureCount: 0,
        circuitBreakerOpen: false,
        circuitBreakerError: undefined,
    };
    /**
     * Commits the current offset to the consumer group storage.
     * Resets the circuit breaker failure count on success.
     */
    async function commitOffset(state) {
        if (!options.groupId || state.currentOffset === undefined) {
            return;
        }
        await deps.saveConsumerGroup(options.groupId, state.currentOffset);
        // Update shared state for group coordination
        shared.offset = state.currentOffset;
        state.messagesConsumed = 0;
        // Reset circuit breaker on successful commit
        shared.circuitBreakerFailureCount = 0;
    }
    /**
     * Handles an auto-commit error by updating circuit breaker state
     * and optionally calling error callbacks.
     */
    function handleAutoCommitError(error, state) {
        shared.circuitBreakerFailureCount++;
        // Invoke the user's error callback if provided
        if (options.onAutoCommitError) {
            try {
                options.onAutoCommitError(error, shared.circuitBreakerFailureCount);
            }
            catch (callbackError) {
                // If callback throws, open circuit with that error
                shared.circuitBreakerOpen = true;
                shared.circuitBreakerError = callbackError instanceof ConsumerError
                    ? callbackError
                    : new ConsumerError(`Auto-commit callback error: ${toErrorMessage(callbackError)}`);
                return;
            }
        }
        // Check if failure threshold exceeded
        if (shared.circuitBreakerFailureCount >= failureThreshold) {
            shared.circuitBreakerOpen = true;
            if (throwOnOpen) {
                shared.circuitBreakerError = new ConsumerError(`Auto-commit circuit breaker opened after ${failureThreshold} consecutive failures. ` +
                    `Last error: ${error.message}`);
            }
            else {
                // Degrade gracefully by disabling auto-commit
                state.autoCommitDisabled = true;
                if (options.onError) {
                    options.onError(new Error(`Auto-commit disabled after ${failureThreshold} consecutive failures. ` +
                        `Last error: ${error.message}`));
                }
            }
        }
    }
    /**
     * Checks if auto-commit scheduling should be skipped.
     */
    function shouldSkipAutoCommitScheduling(state) {
        return (!options.autoCommit ||
            !options.groupId ||
            state.autoCommitTimer !== undefined ||
            state.stopped ||
            state.autoCommitDisabled ||
            shared.circuitBreakerOpen);
    }
    /**
     * Checks if the iterator should continue running.
     */
    function shouldContinueRunning(state) {
        return (state.running &&
            !state.stopped &&
            !state.autoCommitDisabled &&
            !shared.circuitBreakerOpen);
    }
    /**
     * Schedules the next auto-commit timer.
     */
    function scheduleAutoCommit(state) {
        if (shouldSkipAutoCommitScheduling(state)) {
            return;
        }
        state.autoCommitTimer = setTimeout(async () => {
            state.autoCommitTimer = undefined;
            // Skip if state has changed
            if (state.stopped || shared.circuitBreakerOpen || state.autoCommitDisabled) {
                return;
            }
            // Execute commit with error handling
            try {
                await commitOffset(state);
                if (shouldContinueRunning(state)) {
                    scheduleAutoCommit(state);
                }
            }
            catch (error) {
                const err = toError(error);
                handleAutoCommitError(err, state);
                // Report through onError callback
                if (options.onError) {
                    options.onError(err);
                }
                else if (!options.onAutoCommitError) {
                    // Fallback to logger when no error handlers configured
                    logger.error('Auto-commit failed', error);
                }
                // Reschedule if still healthy
                if (shouldContinueRunning(state)) {
                    scheduleAutoCommit(state);
                }
            }
        }, autoCommitInterval);
    }
    /**
     * Cleans up iterator resources (timers, flags).
     */
    function cleanup(state) {
        // Mark as stopped first to prevent callbacks from doing work
        state.stopped = true;
        state.running = false;
        // Clear any pending timer
        if (state.autoCommitTimer) {
            clearTimeout(state.autoCommitTimer);
            state.autoCommitTimer = undefined;
        }
    }
    /**
     * Processes a message: applies deserializer and updates state.
     * Returns the message to yield.
     */
    async function processMessage(msg, state) {
        const processed = applyDeserializer(msg, options.deserializer);
        state.currentOffset = processed._offset + 1n;
        state.messagesConsumed++;
        // Check if we should auto-commit based on message count
        if (shouldAutoCommitByCount(options, state.messagesConsumed, maxBatchSize)) {
            await commitOffset(state);
        }
        return processed;
    }
    /**
     * Fetches a batch of messages and buffers them.
     * Returns the first message if available, undefined otherwise.
     */
    async function fetchAndBufferMessages(state) {
        const highWatermark = await deps.getHighWatermark(topic);
        // No messages available if at or past high watermark
        if (state.currentOffset >= highWatermark) {
            return undefined;
        }
        const messages = await deps.fetchMessages(topic, state.currentOffset, maxBatchSize);
        if (messages.length === 0) {
            return undefined;
        }
        // Buffer messages for subsequent next() calls
        state.messageBuffer = messages;
        state.bufferIndex = 1; // We'll return the first message now
        return messages[0];
    }
    /**
     * Creates a new iterator instance with fresh state.
     */
    function createIteratorInstance() {
        // Initialize per-iterator state
        const state = {
            currentOffset: undefined,
            running: false,
            stopped: false,
            messagesConsumed: 0,
            autoCommitTimer: undefined,
            messageBuffer: [],
            bufferIndex: 0,
            autoCommitDisabled: false,
        };
        return {
            /**
             * Returns the next message in the iteration.
             * Handles initialization, buffering, polling, and cleanup.
             */
            async next() {
                // Check termination conditions
                if (state.stopped) {
                    return { value: undefined, done: true };
                }
                if (shared.circuitBreakerOpen && shared.circuitBreakerError) {
                    cleanup(state);
                    throw shared.circuitBreakerError;
                }
                // Initialize on first call
                if (!state.running) {
                    state.running = true;
                    state.currentOffset = await determineStartOffset(topic, options, deps);
                    if (isAutoCommitEnabled(options)) {
                        scheduleAutoCommit(state);
                    }
                }
                // Return buffered message if available
                if (state.bufferIndex < state.messageBuffer.length) {
                    const msg = state.messageBuffer[state.bufferIndex++];
                    const processed = await processMessage(msg, state);
                    return { value: processed, done: false };
                }
                // Poll for new messages
                let waitedMs = 0;
                while (state.running) {
                    const msg = await fetchAndBufferMessages(state);
                    if (msg !== undefined) {
                        const processed = await processMessage(msg, state);
                        return { value: processed, done: false };
                    }
                    // No messages available - check timeout
                    if (!isStreaming && waitedMs >= maxWaitMs) {
                        cleanup(state);
                        return { value: undefined, done: true };
                    }
                    // Wait before polling again
                    await delay(DEFAULT_POLL_INTERVAL_MS);
                    waitedMs += DEFAULT_POLL_INTERVAL_MS;
                }
                return { value: undefined, done: true };
            },
            /**
             * Gracefully closes the iterator.
             * Performs a final commit and cleans up resources.
             */
            async return() {
                // Commit any uncommitted offsets before closing
                if (isAutoCommitEnabled(options) && state.currentOffset !== undefined) {
                    await commitOffset(state);
                }
                cleanup(state);
                return { value: undefined, done: true };
            },
            /**
             * Handles an error thrown into the iterator.
             * Cleans up resources and re-throws the error.
             */
            async throw(error) {
                cleanup(state);
                throw error;
            },
        };
    }
    // Build and return the iterable with optional commit method
    const iterable = {
        [Symbol.asyncIterator]() {
            return createIteratorInstance();
        },
        /**
         * Manually commits the current offset.
         * Resets the circuit breaker state on success.
         */
        async commit() {
            if (!options.groupId || shared.offset === undefined) {
                return;
            }
            await deps.saveConsumerGroup(options.groupId, shared.offset);
            // Reset circuit breaker on successful manual commit
            shared.circuitBreakerFailureCount = 0;
            shared.circuitBreakerOpen = false;
            shared.circuitBreakerError = undefined;
        },
    };
    return iterable;
}
//# sourceMappingURL=consume-iterator.js.map