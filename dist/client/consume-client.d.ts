/**
 * KafkaLake Consume Client Module
 *
 * Handles consumeStream(), consume iterator creation, and related functionality.
 */
import type { Logger } from '../types.js';
import { type RetryConfig } from '../utils/retry.js';
import { type ConsumeIterator, type ConsumeOptions } from './consume-iterator.js';
/**
 * Helper to handle remote fetch errors and wrap them as ConsumerError
 * Protected by circuit breaker for the endpoint
 */
export declare function handleRemoteFetch<R>(endpoint: string, apiKey: string | undefined, retryConfig: Partial<RetryConfig>, url: string, options: RequestInit, context: string, processResponse: (response: Response) => Promise<R>): Promise<R>;
/**
 * Create a consume iterator for remote endpoints
 */
export declare function createRemoteConsumeIterator<T>(topic: string, config: ConsumeOptions, endpoint: string, apiKey: string | undefined, retryConfig: Partial<RetryConfig>, logger?: Logger): ConsumeIterator<T>;
//# sourceMappingURL=consume-client.d.ts.map