/**
 * Interceptor/Middleware pattern for KafkaLake
 *
 * Provides a composable interceptor chain for cross-cutting concerns
 * such as logging, metrics, validation, transformation, and tracing.
 *
 * Interceptors are executed in registration order for "before" hooks
 * and in reverse order for "after" hooks (LIFO), similar to middleware
 * stacks in Express/Koa.
 *
 * @module interceptor
 */
import type { KafkaLakeMessage, ProduceMessage } from '../types.js';
/**
 * Context passed to produce interceptors.
 *
 * Contains all information about the produce operation, allowing
 * interceptors to inspect, modify, or short-circuit the operation.
 */
export interface ProduceContext<T = unknown> {
    /** Target topic name */
    topic: string;
    /** Message value */
    value: T;
    /** Optional message key */
    key?: string;
    /** Optional message headers */
    headers?: Record<string, string>;
    /** Arbitrary metadata that interceptors can attach for downstream use */
    metadata: Record<string, unknown>;
}
/**
 * Result returned after a produce operation completes.
 */
export interface ProduceResult {
    /** Assigned offset */
    offset: bigint;
    /** Target partition */
    partition: number;
}
/**
 * Context passed to consume interceptors.
 *
 * Contains the consumed message and metadata for interceptors
 * to inspect, transform, or filter messages.
 */
export interface ConsumeContext<T = unknown> {
    /** Topic the message was consumed from */
    topic: string;
    /** The consumed message */
    message: KafkaLakeMessage<T>;
    /** Arbitrary metadata that interceptors can attach for downstream use */
    metadata: Record<string, unknown>;
}
/**
 * Context passed to batch produce interceptors.
 */
export interface ProduceBatchContext<T = unknown> {
    /** Target topic name */
    topic: string;
    /** Messages to produce */
    messages: ProduceMessage<T>[];
    /** Arbitrary metadata that interceptors can attach for downstream use */
    metadata: Record<string, unknown>;
}
/**
 * Result returned after a batch produce operation completes.
 */
export interface ProduceBatchResult {
    /** Offsets per partition */
    results: {
        offsets: bigint[];
        partition: number;
    }[];
}
/**
 * Interceptor for produce operations.
 *
 * Implement one or both hooks to intercept produce operations.
 * The `beforeProduce` hook can modify the context (e.g., add headers,
 * transform values) before the message is sent. The `afterProduce` hook
 * can observe results or trigger side effects after production.
 *
 * @example Logging interceptor
 * ```typescript
 * const loggingInterceptor: ProduceInterceptor = {
 *   async beforeProduce(ctx) {
 *     console.log(`Producing to ${ctx.topic}`)
 *     return ctx
 *   },
 *   async afterProduce(ctx, result) {
 *     console.log(`Produced to ${ctx.topic} at offset ${result.offset}`)
 *   }
 * }
 * ```
 *
 * @example Header injection interceptor
 * ```typescript
 * const traceInterceptor: ProduceInterceptor = {
 *   async beforeProduce(ctx) {
 *     ctx.headers = {
 *       ...ctx.headers,
 *       'x-trace-id': generateTraceId(),
 *     }
 *     return ctx
 *   }
 * }
 * ```
 */
export interface ProduceInterceptor<T = unknown> {
    /**
     * Called before a message is produced.
     *
     * Can modify the context to transform values, add headers, etc.
     * Return the (possibly modified) context to continue, or throw
     * to abort the produce operation.
     *
     * @param context - The produce context
     * @returns The (possibly modified) produce context
     */
    beforeProduce?(context: ProduceContext<T>): Promise<ProduceContext<T>>;
    /**
     * Called after a message is successfully produced.
     *
     * Can be used for logging, metrics, or triggering side effects.
     * Errors thrown here will not affect the already-completed produce.
     *
     * @param context - The produce context (as modified by beforeProduce)
     * @param result - The result of the produce operation
     */
    afterProduce?(context: ProduceContext<T>, result: ProduceResult): Promise<void>;
    /**
     * Called when a produce operation fails.
     *
     * Can be used for error logging, metrics, or error transformation.
     *
     * @param context - The produce context
     * @param error - The error that occurred
     */
    onProduceError?(context: ProduceContext<T>, error: unknown): Promise<void>;
}
/**
 * Interceptor for consume operations.
 *
 * Implement one or both hooks to intercept consume operations.
 * The `beforeConsume` hook can filter or transform messages before
 * they reach the consumer. The `afterConsume` hook can observe
 * processing results.
 *
 * @example Filtering interceptor
 * ```typescript
 * const filterInterceptor: ConsumeInterceptor = {
 *   async beforeConsume(ctx) {
 *     // Skip messages older than 1 hour
 *     const oneHourAgo = BigInt(Date.now() - 3600000) * 1_000_000n
 *     if (ctx.message._ts < oneHourAgo) {
 *       return null // Skip this message
 *     }
 *     return ctx
 *   }
 * }
 * ```
 *
 * @example Metrics interceptor
 * ```typescript
 * const metricsInterceptor: ConsumeInterceptor = {
 *   async afterConsume(ctx) {
 *     metrics.increment('messages.consumed', { topic: ctx.topic })
 *   }
 * }
 * ```
 */
export interface ConsumeInterceptor<T = unknown> {
    /**
     * Called before a consumed message is delivered to the consumer.
     *
     * Can modify the context to transform message values, or return
     * null to skip/filter the message entirely.
     *
     * @param context - The consume context
     * @returns The (possibly modified) consume context, or null to skip
     */
    beforeConsume?(context: ConsumeContext<T>): Promise<ConsumeContext<T> | null>;
    /**
     * Called after a message has been successfully processed.
     *
     * Can be used for logging, metrics, or acknowledgment tracking.
     *
     * @param context - The consume context
     */
    afterConsume?(context: ConsumeContext<T>): Promise<void>;
    /**
     * Called when message processing fails.
     *
     * Can be used for error logging, metrics, or DLQ routing.
     *
     * @param context - The consume context
     * @param error - The error that occurred
     */
    onConsumeError?(context: ConsumeContext<T>, error: unknown): Promise<void>;
}
/**
 * Composes multiple interceptors into an ordered execution chain.
 *
 * The chain executes `before` hooks in registration order (FIFO)
 * and `after` hooks in reverse registration order (LIFO), which
 * mirrors how middleware stacks work in most frameworks.
 *
 * ```
 * Registration order: [A, B, C]
 *
 * beforeProduce: A -> B -> C -> [produce] -> C -> B -> A :afterProduce
 * ```
 *
 * @example
 * ```typescript
 * const chain = new InterceptorChain()
 * chain.addProduceInterceptor(loggingInterceptor)
 * chain.addProduceInterceptor(metricsInterceptor)
 * chain.addConsumeInterceptor(filterInterceptor)
 *
 * // Use with KafkaLakeClient
 * const client = createClient({
 *   interceptors: chain,
 * })
 * ```
 */
export declare class InterceptorChain {
    private readonly produceInterceptors;
    private readonly consumeInterceptors;
    /**
     * Add a produce interceptor to the chain.
     *
     * Interceptors are executed in the order they are added for
     * `beforeProduce`, and in reverse order for `afterProduce`.
     *
     * @param interceptor - The produce interceptor to add
     * @returns this (for method chaining)
     */
    addProduceInterceptor(interceptor: ProduceInterceptor): this;
    /**
     * Add a consume interceptor to the chain.
     *
     * Interceptors are executed in the order they are added for
     * `beforeConsume`, and in reverse order for `afterConsume`.
     *
     * @param interceptor - The consume interceptor to add
     * @returns this (for method chaining)
     */
    addConsumeInterceptor(interceptor: ConsumeInterceptor): this;
    /**
     * Execute all beforeProduce interceptors in order.
     *
     * Each interceptor receives the context returned by the previous one,
     * allowing interceptors to build on each other's modifications.
     *
     * @param context - The initial produce context
     * @returns The final (possibly modified) produce context
     */
    executeBeforeProduce<T>(context: ProduceContext<T>): Promise<ProduceContext<T>>;
    /**
     * Execute all afterProduce interceptors in reverse order.
     *
     * @param context - The produce context (as modified by beforeProduce chain)
     * @param result - The result of the produce operation
     */
    executeAfterProduce<T>(context: ProduceContext<T>, result: ProduceResult): Promise<void>;
    /**
     * Execute all onProduceError interceptors in reverse order.
     *
     * @param context - The produce context
     * @param error - The error that occurred
     */
    executeOnProduceError<T>(context: ProduceContext<T>, error: unknown): Promise<void>;
    /**
     * Execute all beforeConsume interceptors in order.
     *
     * If any interceptor returns null, the message is skipped and
     * subsequent interceptors are not called.
     *
     * @param context - The initial consume context
     * @returns The final consume context, or null if the message should be skipped
     */
    executeBeforeConsume<T>(context: ConsumeContext<T>): Promise<ConsumeContext<T> | null>;
    /**
     * Execute all afterConsume interceptors in reverse order.
     *
     * @param context - The consume context
     */
    executeAfterConsume<T>(context: ConsumeContext<T>): Promise<void>;
    /**
     * Execute all onConsumeError interceptors in reverse order.
     *
     * @param context - The consume context
     * @param error - The error that occurred
     */
    executeOnConsumeError<T>(context: ConsumeContext<T>, error: unknown): Promise<void>;
    /**
     * Check if there are any produce interceptors registered.
     */
    get hasProduceInterceptors(): boolean;
    /**
     * Check if there are any consume interceptors registered.
     */
    get hasConsumeInterceptors(): boolean;
    /**
     * Get the number of produce interceptors.
     */
    get produceInterceptorCount(): number;
    /**
     * Get the number of consume interceptors.
     */
    get consumeInterceptorCount(): number;
}
//# sourceMappingURL=index.d.ts.map