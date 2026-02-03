/**
 * KafkaLake Query Client Module
 *
 * Handles find(), findOne(), count(), sql(), aggregate() and related functionality.
 */
import type { KafkaLakeMessage, KafkaLakeOptions, QueryFilter, FindOptions, AggregatePipelineStage, AggregateResult } from '../types.js';
import { type RetryConfig, type FetchFunction } from '../utils/retry.js';
/**
 * Find messages from Cloudflare Workers (Durable Objects)
 *
 * Queries all partitions in parallel and merges results.
 * Results are sorted by timestamp for consistent global ordering.
 */
export declare function findFromCloud<T>(bindings: NonNullable<KafkaLakeOptions['bindings']>, topic: string, getPartitionCount: () => Promise<number>, filter?: QueryFilter, options?: FindOptions): AsyncIterable<KafkaLakeMessage<T>>;
/**
 * Find messages from remote API endpoint with circuit breaker
 */
export declare function findFromRemote<T>(endpoint: string, apiKey: string | undefined, retryConfig: Partial<RetryConfig>, topic: string, filter?: QueryFilter, options?: FindOptions, customFetch?: FetchFunction): AsyncIterable<KafkaLakeMessage<T>>;
/**
 * Execute SQL query in cloud mode using PartitionDO
 *
 * Parses the query to extract the topic name, then routes to the appropriate
 * partition(s) for execution. Currently supports single-partition queries.
 */
export declare function sqlFromCloud<T>(bindings: NonNullable<KafkaLakeOptions['bindings']>, query: string): Promise<T[]>;
/**
 * Execute SQL query on remote endpoint
 */
export declare function sqlFromRemote<T>(endpoint: string, apiKey: string | undefined, retryConfig: Partial<RetryConfig>, query: string, customFetch?: FetchFunction): Promise<T[]>;
/**
 * Execute an aggregation pipeline on a topic
 *
 * Supports MongoDB-style aggregation stages:
 * - $match: Filter documents
 * - $group: Group by field(s) with accumulators ($sum, $avg, $min, $max, $count, $first, $last, $push)
 * - $sort: Sort results
 * - $limit: Limit results
 * - $skip: Skip results
 * - $project: Include/exclude/transform fields
 * - $unwind: Deconstruct array field
 * - $count: Count documents
 */
export declare function executeAggregate<T = AggregateResult>(topic: string, pipeline: AggregatePipelineStage[], find: (topic: string, filter?: QueryFilter) => AsyncIterable<KafkaLakeMessage<unknown>>): Promise<T[]>;
//# sourceMappingURL=query-client.d.ts.map