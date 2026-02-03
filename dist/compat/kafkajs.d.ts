/**
 * KafkaJS-compatible API wrapper for KafkaLake
 *
 * This module provides a KafkaJS-compatible interface that maps to KafkaLake internals,
 * enabling easy migration for existing KafkaJS users.
 *
 * @example
 * ```typescript
 * import { Kafka } from '@dotdo/kafkalake/kafkajs'
 *
 * const kafka = new Kafka({ clientId: 'my-app' })
 *
 * // Producer
 * const producer = kafka.producer()
 * await producer.connect()
 * await producer.send({
 *   topic: 'events',
 *   messages: [{ key: 'user-1', value: JSON.stringify({ action: 'click' }) }]
 * })
 * await producer.disconnect()
 *
 * // Consumer
 * const consumer = kafka.consumer({ groupId: 'my-group' })
 * await consumer.connect()
 * await consumer.subscribe({ topic: 'events', fromBeginning: true })
 * await consumer.run({
 *   eachMessage: async ({ topic, partition, message }) => {
 *     console.log(message.value.toString())
 *   }
 * })
 * ```
 *
 * ## Unsupported Features
 *
 * The following KafkaJS features are not supported by KafkaLake:
 * - **Transactions**: KafkaLake does not support transactional producers/consumers
 * - **Compression**: Messages are stored in Parquet format with built-in compression
 * - **Custom Partitioners**: KafkaLake uses a simpler partitioning model
 * - **SASL/SSL Authentication**: Use KafkaLake's API key authentication instead
 * - **Admin Operations**: Topic management is handled differently
 * - **Idempotent Producer**: Not yet implemented
 * - **Consumer Seek**: Limited seek support
 */
import { KafkaLakeClient } from '../client/index.js';
import type { Logger } from '../types.js';
/**
 * KafkaJS-compatible message format
 */
export interface KafkaJSMessage {
    /** Message key (optional) */
    key?: string | Buffer | null;
    /** Message value */
    value: string | Buffer | null;
    /** Optional headers */
    headers?: Record<string, string | Buffer | (string | Buffer)[]>;
    /** Optional partition to send to */
    partition?: number;
    /** Optional timestamp */
    timestamp?: string;
}
/**
 * KafkaJS-compatible record metadata
 */
export interface RecordMetadata {
    topicName: string;
    partition: number;
    errorCode: number;
    offset?: string;
    timestamp?: string;
    baseOffset?: string;
    logAppendTime?: string;
    logStartOffset?: string;
}
/**
 * KafkaJS-compatible producer record
 */
export interface ProducerRecord {
    topic: string;
    messages: KafkaJSMessage[];
    acks?: number;
    timeout?: number;
    compression?: number;
}
/**
 * KafkaJS-compatible batch result
 */
export interface ProducerBatch {
    topicMessages: ProducerRecord[];
    acks?: number;
    timeout?: number;
    compression?: number;
}
/**
 * KafkaJS-compatible consumer subscribe options
 */
export interface ConsumerSubscribeTopics {
    topics: (string | RegExp)[];
    fromBeginning?: boolean;
}
/**
 * KafkaJS-compatible consumer subscribe topic (single topic)
 */
export interface ConsumerSubscribeTopic {
    topic: string | RegExp;
    fromBeginning?: boolean;
}
/**
 * KafkaJS-compatible consumed message
 */
export interface EachMessagePayload {
    topic: string;
    partition: number;
    message: {
        key: Buffer | null;
        value: Buffer | null;
        headers: Record<string, Buffer | undefined>;
        timestamp: string;
        offset: string;
        size: number;
        attributes: number;
    };
    heartbeat: () => Promise<void>;
    pause: () => () => void;
}
/**
 * KafkaJS-compatible batch payload
 */
export interface EachBatchPayload {
    batch: {
        topic: string;
        partition: number;
        highWatermark: string;
        messages: Array<{
            key: Buffer | null;
            value: Buffer | null;
            headers: Record<string, Buffer | undefined>;
            timestamp: string;
            offset: string;
            size: number;
            attributes: number;
        }>;
    };
    resolveOffset: (offset: string) => void;
    heartbeat: () => Promise<void>;
    commitOffsetsIfNecessary: () => Promise<void>;
    uncommittedOffsets: () => {
        topics: Array<{
            topic: string;
            partitions: Array<{
                partition: number;
                offset: string;
            }>;
        }>;
    };
    isRunning: () => boolean;
    isStale: () => boolean;
    pause: () => () => void;
}
/**
 * KafkaJS-compatible run config
 */
export interface ConsumerRunConfig {
    eachMessage?: (payload: EachMessagePayload) => Promise<void>;
    eachBatch?: (payload: EachBatchPayload) => Promise<void>;
    autoCommit?: boolean;
    autoCommitInterval?: number;
    autoCommitThreshold?: number;
    eachBatchAutoResolve?: boolean;
    partitionsConsumedConcurrently?: number;
}
/**
 * KafkaJS-compatible Kafka configuration
 */
export interface KafkaConfig {
    clientId?: string;
    brokers?: string[] | (() => string[] | Promise<string[]>);
    /** KafkaLake-specific: API endpoint */
    endpoint?: string;
    /** KafkaLake-specific: API key */
    apiKey?: string;
    /** KafkaLake-specific: local storage path */
    localPath?: string;
    /** Connection timeout (not used - for compatibility only) */
    connectionTimeout?: number;
    /** Request timeout (not used - for compatibility only) */
    requestTimeout?: number;
    /** Enforce request timeout (not used - for compatibility only) */
    enforceRequestTimeout?: boolean;
    /** Retry configuration (not used - for compatibility only) */
    retry?: {
        maxRetryTime?: number;
        initialRetryTime?: number;
        factor?: number;
        multiplier?: number;
        retries?: number;
    };
    /** SSL configuration (not used - for compatibility only) */
    ssl?: boolean | object;
    /** SASL configuration (not used - for compatibility only) */
    sasl?: object;
    /** Log level (not used - for compatibility only) */
    logLevel?: number;
    /** Log creator (not used - for compatibility only) */
    logCreator?: unknown;
}
/**
 * KafkaJS-compatible producer configuration
 */
export interface ProducerConfig {
    createPartitioner?: unknown;
    retry?: {
        maxRetryTime?: number;
        initialRetryTime?: number;
        factor?: number;
        multiplier?: number;
        retries?: number;
    };
    metadataMaxAge?: number;
    allowAutoTopicCreation?: boolean;
    idempotent?: boolean;
    transactionalId?: string;
    transactionTimeout?: number;
    maxInFlightRequests?: number;
}
/**
 * KafkaJS-compatible consumer configuration
 */
export interface ConsumerConfig {
    groupId: string;
    partitionAssigners?: unknown[];
    metadataMaxAge?: number;
    sessionTimeout?: number;
    rebalanceTimeout?: number;
    heartbeatInterval?: number;
    maxBytesPerPartition?: number;
    minBytes?: number;
    maxBytes?: number;
    maxWaitTimeInMs?: number;
    retry?: {
        maxRetryTime?: number;
        initialRetryTime?: number;
        factor?: number;
        multiplier?: number;
        retries?: number;
    };
    allowAutoTopicCreation?: boolean;
    maxInFlightRequests?: number;
    readUncommitted?: boolean;
    rackId?: string;
}
/**
 * KafkaJS-compatible Producer
 *
 * Maps KafkaJS producer methods to KafkaLake client internals.
 */
export declare class Producer {
    private client;
    private connected;
    private readonly config;
    private logger;
    constructor(client: KafkaLakeClient, config?: ProducerConfig, logger?: Logger);
    /**
     * Connect the producer
     *
     * Note: KafkaLake doesn't require explicit connection, but this method
     * is provided for API compatibility.
     */
    connect(): Promise<void>;
    /**
     * Disconnect the producer
     */
    disconnect(): Promise<void>;
    /**
     * Check if producer is connected
     */
    isIdempotent(): boolean;
    /**
     * Send messages to a topic
     */
    send(record: ProducerRecord): Promise<RecordMetadata[]>;
    /**
     * Send a batch of messages to multiple topics
     */
    sendBatch(batch: ProducerBatch): Promise<RecordMetadata[]>;
    /**
     * Get producer events (no-op for compatibility)
     */
    on(_event: string, _listener: (...args: unknown[]) => void): this;
    /**
     * Begin a transaction (not supported)
     */
    transaction(): Promise<never>;
}
/**
 * KafkaJS-compatible Consumer
 *
 * Maps KafkaJS consumer methods to KafkaLake consumer internals.
 */
export declare class Consumer {
    private client;
    private kafkaLakeConsumer;
    private readonly config;
    private connected;
    private subscriptions;
    private running;
    private paused;
    private stopRequested;
    private logger;
    constructor(client: KafkaLakeClient, config: ConsumerConfig, logger?: Logger);
    /**
     * Connect the consumer
     */
    connect(): Promise<void>;
    /**
     * Disconnect the consumer
     */
    disconnect(): Promise<void>;
    /**
     * Subscribe to topics
     */
    subscribe(subscription: ConsumerSubscribeTopics | ConsumerSubscribeTopic): Promise<void>;
    /**
     * Run the consumer
     */
    run(config: ConsumerRunConfig): Promise<void>;
    /**
     * Run consumer with eachMessage handler using consumeStream
     */
    private runWithEachMessage;
    /**
     * Consume a single topic with eachMessage handler
     */
    private consumeTopicWithEachMessage;
    /**
     * Run consumer with eachBatch handler using consumeStream
     */
    private runWithEachBatch;
    /**
     * Consume a single topic with eachBatch handler
     */
    private consumeTopicWithEachBatch;
    /**
     * Process a batch of messages
     */
    private processBatch;
    /**
     * Stop the consumer
     */
    stop(): Promise<void>;
    /**
     * Pause consumption from specific topic-partitions
     */
    pause(topicPartitions: Array<{
        topic: string;
        partitions?: number[];
    }>): void;
    /**
     * Resume consumption
     */
    resume(topicPartitions: Array<{
        topic: string;
        partitions?: number[];
    }>): void;
    /**
     * Seek to a specific offset (limited support)
     */
    seek(options: {
        topic: string;
        partition: number;
        offset: string;
    }): Promise<void>;
    /**
     * Get committed offsets
     */
    committed(): Promise<Array<{
        topic: string;
        partition: number;
        offset: string;
    }>>;
    /**
     * Describe the consumer group
     */
    describeGroup(): Promise<{
        groupId: string;
        members: Array<{
            memberId: string;
            clientId: string;
        }>;
        protocol: string;
        protocolType: string;
        state: string;
    }>;
    /**
     * Get consumer events (no-op for compatibility)
     */
    on(_event: string, _listener: (...args: unknown[]) => void): this;
}
/**
 * KafkaJS-compatible Kafka client
 *
 * This class provides the main entry point for KafkaJS-compatible API.
 * It wraps KafkaLake internals to provide familiar KafkaJS methods.
 *
 * @example
 * ```typescript
 * const kafka = new Kafka({ clientId: 'my-app' })
 * const producer = kafka.producer()
 * const consumer = kafka.consumer({ groupId: 'my-group' })
 * ```
 */
export declare class Kafka {
    private readonly config;
    private readonly client;
    private readonly compatLogger;
    constructor(config?: KafkaConfig);
    /**
     * Create a producer instance
     */
    producer(config?: ProducerConfig): Producer;
    /**
     * Create a consumer instance
     */
    consumer(config: ConsumerConfig): Consumer;
    /**
     * Create an admin instance (limited support)
     */
    admin(): {
        connect: () => Promise<void>;
        disconnect: () => Promise<void>;
        listTopics: () => Promise<string[]>;
        createTopics: (options: {
            topics: Array<{
                topic: string;
            }>;
        }) => Promise<boolean>;
        deleteTopics: (options: {
            topics: string[];
        }) => Promise<void>;
        fetchTopicMetadata: (options: {
            topics: string[];
        }) => Promise<{
            topics: Array<{
                name: string;
                partitions: Array<{
                    partitionId: number;
                }>;
            }>;
        }>;
    };
    /**
     * Get the logger instance
     */
    logger(): {
        info: (msg: string, ...args: unknown[]) => void;
        error: (msg: string, ...args: unknown[]) => void;
        warn: (msg: string, ...args: unknown[]) => void;
        debug: (msg: string, ...args: unknown[]) => void;
    };
}
export declare const logLevel: {
    NOTHING: number;
    ERROR: number;
    WARN: number;
    INFO: number;
    DEBUG: number;
};
export declare const CompressionTypes: {
    None: number;
    GZIP: number;
    Snappy: number;
    LZ4: number;
    ZSTD: number;
};
export declare const Partitioners: {
    /** Default partitioner - not implemented, uses KafkaLake's partitioning */
    DefaultPartitioner: () => () => number;
    /** Legacy partitioner - not implemented */
    LegacyPartitioner: () => () => number;
    /** JavaCompatiblePartitioner - not implemented */
    JavaCompatiblePartitioner: () => () => number;
};
export default Kafka;
//# sourceMappingURL=kafkajs.d.ts.map