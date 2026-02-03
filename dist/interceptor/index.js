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
// =============================================================================
// INTERCEPTOR CHAIN
// =============================================================================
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
export class InterceptorChain {
    produceInterceptors = [];
    consumeInterceptors = [];
    /**
     * Add a produce interceptor to the chain.
     *
     * Interceptors are executed in the order they are added for
     * `beforeProduce`, and in reverse order for `afterProduce`.
     *
     * @param interceptor - The produce interceptor to add
     * @returns this (for method chaining)
     */
    addProduceInterceptor(interceptor) {
        this.produceInterceptors.push(interceptor);
        return this;
    }
    /**
     * Add a consume interceptor to the chain.
     *
     * Interceptors are executed in the order they are added for
     * `beforeConsume`, and in reverse order for `afterConsume`.
     *
     * @param interceptor - The consume interceptor to add
     * @returns this (for method chaining)
     */
    addConsumeInterceptor(interceptor) {
        this.consumeInterceptors.push(interceptor);
        return this;
    }
    /**
     * Execute all beforeProduce interceptors in order.
     *
     * Each interceptor receives the context returned by the previous one,
     * allowing interceptors to build on each other's modifications.
     *
     * @param context - The initial produce context
     * @returns The final (possibly modified) produce context
     */
    async executeBeforeProduce(context) {
        let ctx = context;
        for (const interceptor of this.produceInterceptors) {
            if (interceptor.beforeProduce) {
                ctx = await interceptor.beforeProduce(ctx);
            }
        }
        return ctx;
    }
    /**
     * Execute all afterProduce interceptors in reverse order.
     *
     * @param context - The produce context (as modified by beforeProduce chain)
     * @param result - The result of the produce operation
     */
    async executeAfterProduce(context, result) {
        // Execute in reverse order (LIFO)
        for (let i = this.produceInterceptors.length - 1; i >= 0; i--) {
            const interceptor = this.produceInterceptors[i];
            if (interceptor.afterProduce) {
                await interceptor.afterProduce(context, result);
            }
        }
    }
    /**
     * Execute all onProduceError interceptors in reverse order.
     *
     * @param context - The produce context
     * @param error - The error that occurred
     */
    async executeOnProduceError(context, error) {
        for (let i = this.produceInterceptors.length - 1; i >= 0; i--) {
            const interceptor = this.produceInterceptors[i];
            if (interceptor.onProduceError) {
                try {
                    await interceptor.onProduceError(context, error);
                }
                catch {
                    // Swallow errors from error handlers to prevent masking the original error
                }
            }
        }
    }
    /**
     * Execute all beforeConsume interceptors in order.
     *
     * If any interceptor returns null, the message is skipped and
     * subsequent interceptors are not called.
     *
     * @param context - The initial consume context
     * @returns The final consume context, or null if the message should be skipped
     */
    async executeBeforeConsume(context) {
        let ctx = context;
        for (const interceptor of this.consumeInterceptors) {
            if (ctx === null)
                break;
            if (interceptor.beforeConsume) {
                ctx = await interceptor.beforeConsume(ctx);
            }
        }
        return ctx;
    }
    /**
     * Execute all afterConsume interceptors in reverse order.
     *
     * @param context - The consume context
     */
    async executeAfterConsume(context) {
        for (let i = this.consumeInterceptors.length - 1; i >= 0; i--) {
            const interceptor = this.consumeInterceptors[i];
            if (interceptor.afterConsume) {
                await interceptor.afterConsume(context);
            }
        }
    }
    /**
     * Execute all onConsumeError interceptors in reverse order.
     *
     * @param context - The consume context
     * @param error - The error that occurred
     */
    async executeOnConsumeError(context, error) {
        for (let i = this.consumeInterceptors.length - 1; i >= 0; i--) {
            const interceptor = this.consumeInterceptors[i];
            if (interceptor.onConsumeError) {
                try {
                    await interceptor.onConsumeError(context, error);
                }
                catch {
                    // Swallow errors from error handlers to prevent masking the original error
                }
            }
        }
    }
    /**
     * Check if there are any produce interceptors registered.
     */
    get hasProduceInterceptors() {
        return this.produceInterceptors.length > 0;
    }
    /**
     * Check if there are any consume interceptors registered.
     */
    get hasConsumeInterceptors() {
        return this.consumeInterceptors.length > 0;
    }
    /**
     * Get the number of produce interceptors.
     */
    get produceInterceptorCount() {
        return this.produceInterceptors.length;
    }
    /**
     * Get the number of consume interceptors.
     */
    get consumeInterceptorCount() {
        return this.consumeInterceptors.length;
    }
}
//# sourceMappingURL=index.js.map