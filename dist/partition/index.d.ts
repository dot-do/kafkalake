/**
 * Partition Durable Object for Cloudflare Workers
 *
 * This module implements a Kafka-like partition using Cloudflare Durable Objects
 * with SQLite for durable storage. Each partition is managed by a single DO instance
 * for strong consistency.
 *
 * ## Architecture
 *
 * The partition uses a three-tier storage strategy:
 * 1. **SQLite WAL** - Immediate durability for all writes via Write-Ahead Logging
 * 2. **In-memory buffer** - Fast reads from recently written messages
 * 3. **R2 Storage** - Long-term storage as Parquet files in Delta Lake format
 *
 * ## Module Structure
 *
 * PartitionDO is a thin orchestrator that delegates to focused modules:
 * - **HttpRouter** - HTTP request routing and response formatting
 * - **StreamingHandler** - SSE and WebSocket real-time streaming
 * - **WebhookHandler** - Webhook subscription management and notification
 *
 * @module partition
 */
import type { KafkaLakeMessage, ProduceMessage, QueryFilter, FindOptions, Logger } from '../types.js';
/**
 * Metrics interface for PartitionDO instrumentation.
 */
interface PartitionMetrics {
    increment(name: string, tags?: Record<string, string>): void;
    gauge(name: string, value: number, tags?: Record<string, string>): void;
    timing(name: string, durationMs: number, tags?: Record<string, string>): void;
    histogram?(name: string, value: number, tags?: Record<string, string>): void;
}
/**
 * Environment bindings required by the Partition Durable Object
 */
export interface PartitionEnv {
    /** R2 bucket for long-term Parquet storage (optional for local dev) */
    BUCKET?: R2Bucket;
    /** Webhook DO namespace for push-based message delivery */
    WEBHOOK?: DurableObjectNamespace;
    /** Optional metrics implementation for observability */
    METRICS?: PartitionMetrics;
    /** Optional structured logger (default: noopLogger) */
    LOGGER?: Logger;
}
/**
 * Partition Durable Object - Core message storage for KafkaLake
 *
 * This class is a thin orchestrator that delegates concerns to focused modules:
 * - HTTP routing -> HttpRouter
 * - SSE/WebSocket streaming -> StreamingHandler
 * - Webhook management -> WebhookHandler
 *
 * Core responsibilities retained:
 * - Database initialization and schema management
 * - Message production and reading
 * - Watermark management
 * - Flush/compaction to R2 with Delta Lake format
 * - SQL query execution
 *
 * @implements {DurableObject}
 */
export declare class PartitionDO implements DurableObject {
    private state;
    private env;
    private sql;
    private initialized;
    private topic;
    private partition;
    private compactionCount;
    private lastFlushAt;
    private transactionVersion;
    private metrics;
    private logger;
    private httpRouter;
    private streamingHandler;
    private webhookHandler;
    constructor(state: DurableObjectState, env: PartitionEnv);
    /**
     * Create the internal handler for debug/test endpoints
     */
    private createInternalHandler;
    private initializeDatabase;
    private loadPartitionMetadata;
    initialize(topic: string, partition: number): Promise<void>;
    private getHighWatermark;
    private getLowWatermark;
    private safeSerialize;
    private safeDeserialize;
    private getMetricTags;
    produce<T>(messages: ProduceMessage<T>[]): Promise<{
        offsets: bigint[];
    }>;
    /**
     * Get messages from a specific offset with optional filter.
     * Used internally and by StreamingHandler/WebhookHandler via MessageRetriever.
     */
    private getMessagesFrom;
    find(filter?: QueryFilter, options?: FindOptions): Promise<KafkaLakeMessage[]>;
    read(startOffset: bigint, maxMessages: number): Promise<KafkaLakeMessage[]>;
    /**
     * Read messages from R2 parquet files
     */
    private readFromR2;
    getMetadata(): Promise<{
        topic: string;
        partition: number;
        highWatermark: bigint;
        lowWatermark: bigint;
        bufferSize: number;
    }>;
    private maybeScheduleFlush;
    alarm(): Promise<void>;
    executeQuery(query: string): Promise<unknown[]>;
    private rewriteQueryForMessages;
    private buildDeltaSchema;
    private formatTransactionVersion;
    private writeDeltaLog;
    flush(): Promise<void>;
    webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void>;
    webSocketClose(ws: WebSocket, code: number, reason: string): Promise<void>;
    webSocketError(ws: WebSocket, error: unknown): Promise<void>;
    fetch(request: Request): Promise<Response>;
}
export default PartitionDO;
//# sourceMappingURL=index.d.ts.map