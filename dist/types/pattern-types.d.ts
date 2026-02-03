/**
 * Pattern subscription types for KafkaLake
 */
import type { KafkaLakeMessage } from './message-types.js';
import type { QueryFilter } from './query-types.js';
/**
 * Message with source topic information for pattern subscriptions.
 *
 * When consuming from multiple topics via pattern subscription,
 * each message includes the source topic name.
 */
export interface PatternMessage<T = unknown> extends KafkaLakeMessage<T> {
    /** Source topic name */
    _topic: string;
}
/**
 * Pattern subscription handle.
 *
 * Represents a subscription to multiple topics matching a pattern.
 *
 * @example Subscribe to workflow events
 * ```typescript
 * const subscription = await client.subscribePattern('workflow.*')
 *
 * console.log(subscription.pattern)   // 'workflow.*'
 * console.log(subscription.topics)    // ['workflow.started', 'workflow.completed', ...]
 *
 * for await (const msg of subscription.consume()) {
 *   console.log(`${msg._topic}: ${msg._value.type}`)
 * }
 * ```
 */
export interface PatternSubscription<T = unknown> {
    /** The pattern used for this subscription */
    readonly pattern: string;
    /** List of matched topics */
    readonly topics: string[];
    /**
     * Consume messages from all matched topics
     *
     * Messages are yielded in the order they were produced across all topics.
     */
    consume<U = T>(): AsyncIterable<PatternMessage<U>>;
    /**
     * Find messages across all matched topics
     *
     * @param filter - MongoDB-style query filter
     */
    find<U = T>(filter?: QueryFilter): AsyncIterable<PatternMessage<U>>;
    /**
     * Refresh the list of matched topics
     *
     * Useful when new topics matching the pattern have been created.
     */
    refresh(): Promise<string[]>;
}
/**
 * Subscribe options for pattern-based subscription.
 *
 * Extends ConsumerConfig to allow pattern-based topic matching.
 */
export interface PatternSubscribeOptions {
    /** Explicit list of topics */
    topics?: string[];
    /** Topic pattern (e.g., 'events.*', 'logs.**') */
    topicPattern?: string;
}
//# sourceMappingURL=pattern-types.d.ts.map