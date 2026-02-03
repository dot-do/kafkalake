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
import { KafkaLakeClient, } from '../client/index.js';
import { consoleLogger } from '../logging/index.js';
import { ProducerError, ConsumerError } from '../errors.js';
// ============================================================================
// KafkaJS-compatible Producer
// ============================================================================
/**
 * KafkaJS-compatible Producer
 *
 * Maps KafkaJS producer methods to KafkaLake client internals.
 */
export class Producer {
    client;
    connected = false;
    config;
    logger;
    constructor(client, config = {}, logger = consoleLogger) {
        this.client = client;
        this.config = config;
        this.logger = logger;
        // Warn about unsupported features
        if (config.transactionalId) {
            this.logger.warn('Transactions are not supported. transactionalId will be ignored.');
        }
        if (config.idempotent) {
            this.logger.warn('Idempotent producer is not yet implemented. idempotent will be ignored.');
        }
        if (config.createPartitioner) {
            this.logger.warn('Custom partitioners are not supported. createPartitioner will be ignored.');
        }
    }
    /**
     * Connect the producer
     *
     * Note: KafkaLake doesn't require explicit connection, but this method
     * is provided for API compatibility.
     */
    async connect() {
        this.connected = true;
    }
    /**
     * Disconnect the producer
     */
    async disconnect() {
        this.connected = false;
    }
    /**
     * Check if producer is connected
     */
    isIdempotent() {
        return this.config.idempotent ?? false;
    }
    /**
     * Send messages to a topic
     */
    async send(record) {
        if (!this.connected) {
            throw new ProducerError('Producer is not connected. Call connect() first.');
        }
        if (record.compression) {
            this.logger.warn('Compression is handled internally via Parquet. compression option will be ignored.');
        }
        const { topic, messages } = record;
        const results = [];
        // Convert KafkaJS messages to KafkaLake format
        const kafkaLakeMessages = messages.map((msg) => ({
            key: bufferToString(msg.key),
            value: parseMessageValue(msg.value),
            headers: convertHeaders(msg.headers),
        }));
        try {
            const produceResults = await this.client.produceMany(topic, kafkaLakeMessages);
            for (const result of produceResults) {
                for (let i = 0; i < result.offsets.length; i++) {
                    results.push({
                        topicName: topic,
                        partition: result.partition,
                        errorCode: 0,
                        offset: result.offsets[i].toString(),
                        timestamp: Date.now().toString(),
                    });
                }
            }
        }
        catch (error) {
            if (error instanceof ProducerError) {
                throw error;
            }
            throw new ProducerError(`Failed to send messages to topic "${topic}": ${error instanceof Error ? error.message : String(error)}`);
        }
        return results;
    }
    /**
     * Send a batch of messages to multiple topics
     */
    async sendBatch(batch) {
        if (!this.connected) {
            throw new ProducerError('Producer is not connected. Call connect() first.');
        }
        const allResults = [];
        for (const record of batch.topicMessages) {
            const results = await this.send(record);
            allResults.push(...results);
        }
        return allResults;
    }
    /**
     * Get producer events (no-op for compatibility)
     */
    on(_event, _listener) {
        // Events not implemented - return this for chaining
        return this;
    }
    /**
     * Begin a transaction (not supported)
     */
    async transaction() {
        throw new ProducerError('Transactions are not supported by KafkaLake');
    }
}
// ============================================================================
// KafkaJS-compatible Consumer
// ============================================================================
/**
 * KafkaJS-compatible Consumer
 *
 * Maps KafkaJS consumer methods to KafkaLake consumer internals.
 */
export class Consumer {
    client;
    kafkaLakeConsumer = null;
    config;
    connected = false;
    subscriptions = [];
    running = false;
    paused = false;
    stopRequested = false;
    logger;
    constructor(client, config, logger = consoleLogger) {
        this.client = client;
        this.config = config;
        this.logger = logger;
        // Warn about unsupported features
        if (config.partitionAssigners) {
            this.logger.warn('Custom partition assigners are not supported. partitionAssigners will be ignored.');
        }
        if (config.readUncommitted) {
            this.logger.warn('Read uncommitted is not supported. readUncommitted will be ignored.');
        }
    }
    /**
     * Connect the consumer
     */
    async connect() {
        this.connected = true;
    }
    /**
     * Disconnect the consumer
     */
    async disconnect() {
        await this.stop();
        this.connected = false;
        this.kafkaLakeConsumer = null;
    }
    /**
     * Subscribe to topics
     */
    async subscribe(subscription) {
        if (!this.connected) {
            throw new ConsumerError('Consumer is not connected. Call connect() first.');
        }
        const topics = 'topics' in subscription ? subscription.topics : [subscription.topic];
        const fromBeginning = subscription.fromBeginning ?? false;
        for (const topic of topics) {
            if (topic instanceof RegExp) {
                this.logger.warn('RegExp topic patterns are not supported. Skipping pattern.');
                continue;
            }
            this.subscriptions.push({ topic, fromBeginning });
        }
    }
    /**
     * Run the consumer
     */
    async run(config) {
        if (!this.connected) {
            throw new ConsumerError('Consumer is not connected. Call connect() first.');
        }
        if (this.subscriptions.length === 0) {
            throw new ConsumerError('No topics subscribed. Call subscribe() before run().');
        }
        if (!config.eachMessage && !config.eachBatch) {
            throw new ConsumerError('Either eachMessage or eachBatch handler is required.');
        }
        this.running = true;
        this.stopRequested = false;
        // Use consumeStream for each subscribed topic
        // This provides better local mode support than using the Consumer class directly
        if (config.eachMessage) {
            await this.runWithEachMessage(config.eachMessage, config);
        }
        else if (config.eachBatch) {
            await this.runWithEachBatch(config.eachBatch, config);
        }
    }
    /**
     * Run consumer with eachMessage handler using consumeStream
     */
    async runWithEachMessage(handler, config) {
        const promises = [];
        for (const sub of this.subscriptions) {
            const promise = this.consumeTopicWithEachMessage(sub.topic, sub.fromBeginning, handler, config);
            promises.push(promise);
        }
        await Promise.all(promises);
    }
    /**
     * Consume a single topic with eachMessage handler
     */
    async consumeTopicWithEachMessage(topic, fromBeginning, handler, config) {
        const stream = this.client.consumeStream(topic, {
            groupId: this.config.groupId,
            fromBeginning,
            autoCommit: config.autoCommit ?? true,
            autoCommitInterval: config.autoCommitInterval ?? 5000,
            streaming: true, // Keep polling for new messages
        });
        for await (const message of stream) {
            if (this.stopRequested || !this.running) {
                break;
            }
            if (this.paused) {
                // Wait while paused
                while (this.paused && this.running && !this.stopRequested) {
                    await new Promise((resolve) => setTimeout(resolve, 100));
                }
                if (this.stopRequested || !this.running) {
                    break;
                }
            }
            const kafkaJSMessage = convertToKafkaJSMessage(message);
            await handler({
                topic,
                partition: message._partition,
                message: kafkaJSMessage,
                heartbeat: async () => {
                    // Heartbeat is handled internally by KafkaLake
                },
                pause: () => {
                    this.paused = true;
                    return () => {
                        this.paused = false;
                    };
                },
            });
        }
    }
    /**
     * Run consumer with eachBatch handler using consumeStream
     */
    async runWithEachBatch(handler, config) {
        const promises = [];
        for (const sub of this.subscriptions) {
            const promise = this.consumeTopicWithEachBatch(sub.topic, sub.fromBeginning, handler, config);
            promises.push(promise);
        }
        await Promise.all(promises);
    }
    /**
     * Consume a single topic with eachBatch handler
     */
    async consumeTopicWithEachBatch(topic, fromBeginning, handler, config) {
        const batchSize = config.autoCommitThreshold ?? 100;
        let batch = [];
        const stream = this.client.consumeStream(topic, {
            groupId: this.config.groupId,
            fromBeginning,
            autoCommit: config.autoCommit ?? true,
            autoCommitInterval: config.autoCommitInterval ?? 5000,
            maxBatchSize: batchSize,
            streaming: true,
        });
        for await (const message of stream) {
            if (this.stopRequested || !this.running) {
                break;
            }
            if (this.paused) {
                while (this.paused && this.running && !this.stopRequested) {
                    await new Promise((resolve) => setTimeout(resolve, 100));
                }
                if (this.stopRequested || !this.running) {
                    break;
                }
            }
            batch.push(message);
            // Process batch when full or on timeout
            if (batch.length >= batchSize) {
                await this.processBatch(topic, batch, handler, config);
                batch = [];
            }
        }
        // Process remaining messages
        if (batch.length > 0) {
            await this.processBatch(topic, batch, handler, config);
        }
    }
    /**
     * Process a batch of messages
     */
    async processBatch(topic, messages, handler, config) {
        if (messages.length === 0)
            return;
        const partition = messages[0]._partition;
        const kafkaJSMessages = messages.map(convertToKafkaJSMessage);
        let resolvedOffset = '';
        await handler({
            batch: {
                topic,
                partition,
                highWatermark: (messages[messages.length - 1]._offset + 1n).toString(),
                messages: kafkaJSMessages,
            },
            resolveOffset: (offset) => {
                resolvedOffset = offset;
            },
            heartbeat: async () => {
                // Heartbeat is handled internally
            },
            commitOffsetsIfNecessary: async () => {
                // Commit handled by stream
            },
            uncommittedOffsets: () => ({
                topics: [{
                        topic,
                        partitions: [{
                                partition,
                                offset: resolvedOffset || messages[0]._offset.toString(),
                            }],
                    }],
            }),
            isRunning: () => this.running,
            isStale: () => false,
            pause: () => {
                this.paused = true;
                return () => {
                    this.paused = false;
                };
            },
        });
    }
    /**
     * Stop the consumer
     */
    async stop() {
        this.stopRequested = true;
        this.running = false;
    }
    /**
     * Pause consumption from specific topic-partitions
     */
    pause(topicPartitions) {
        this.paused = true;
        // Note: KafkaLake doesn't support per-partition pause, so we pause all
        this.logger.warn('Per-partition pause is not supported. Pausing all consumption.');
    }
    /**
     * Resume consumption
     */
    resume(topicPartitions) {
        this.paused = false;
    }
    /**
     * Seek to a specific offset (limited support)
     */
    async seek(options) {
        this.logger.warn('Seek is not fully supported. Starting a new consumer with the specified offset.');
        // Note: This would require stopping and restarting the consumer with the new offset
        // For now, just log a warning
    }
    /**
     * Get committed offsets
     */
    async committed() {
        // Not fully implemented - return empty array
        return [];
    }
    /**
     * Describe the consumer group
     */
    async describeGroup() {
        return {
            groupId: this.config.groupId,
            members: [],
            protocol: 'kafkalake',
            protocolType: 'consumer',
            state: this.running ? 'Stable' : 'Empty',
        };
    }
    /**
     * Get consumer events (no-op for compatibility)
     */
    on(_event, _listener) {
        // Events not implemented - return this for chaining
        return this;
    }
}
// ============================================================================
// KafkaJS-compatible Kafka Class
// ============================================================================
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
export class Kafka {
    config;
    client;
    compatLogger;
    constructor(config = {}) {
        this.config = config;
        // KafkaJS compat uses consoleLogger by default since users expect warnings to be visible
        this.compatLogger = consoleLogger;
        // Map KafkaJS config to KafkaLake options
        const clientOptions = {};
        if (config.endpoint) {
            clientOptions.endpoint = config.endpoint;
        }
        if (config.apiKey) {
            clientOptions.apiKey = config.apiKey;
        }
        if (config.localPath) {
            clientOptions.localPath = config.localPath;
        }
        // Warn about unsupported features
        if (config.ssl) {
            this.compatLogger.warn('SSL configuration is not supported. Use apiKey for authentication.');
        }
        if (config.sasl) {
            this.compatLogger.warn('SASL configuration is not supported. Use apiKey for authentication.');
        }
        if (config.brokers && config.brokers.length > 0) {
            this.compatLogger.warn('Broker configuration is ignored. Use endpoint for remote access.');
        }
        this.client = new KafkaLakeClient(clientOptions);
    }
    /**
     * Create a producer instance
     */
    producer(config = {}) {
        return new Producer(this.client, config, this.compatLogger);
    }
    /**
     * Create a consumer instance
     */
    consumer(config) {
        return new Consumer(this.client, config, this.compatLogger);
    }
    /**
     * Create an admin instance (limited support)
     */
    admin() {
        const logger = this.compatLogger;
        logger.warn('Admin operations have limited support.');
        return {
            connect: async () => { },
            disconnect: async () => { },
            listTopics: async () => {
                logger.warn('listTopics is not fully supported.');
                return [];
            },
            createTopics: async () => {
                logger.warn('createTopics is not supported. Topics are created automatically.');
                return true;
            },
            deleteTopics: async () => {
                logger.warn('deleteTopics is not supported.');
            },
            fetchTopicMetadata: async (options) => ({
                topics: options.topics.map((topic) => ({
                    name: topic,
                    partitions: [{ partitionId: 0 }], // KafkaLake uses single partition by default
                })),
            }),
        };
    }
    /**
     * Get the logger instance
     */
    logger() {
        const l = this.compatLogger;
        return {
            info: (msg, ...args) => l.info(msg, args.length > 0 ? { args } : undefined),
            error: (msg, ...args) => l.error(msg, args.length > 0 ? args[0] : undefined),
            warn: (msg, ...args) => l.warn(msg, args.length > 0 ? { args } : undefined),
            debug: (msg, ...args) => l.debug(msg, args.length > 0 ? { args } : undefined),
        };
    }
}
// ============================================================================
// Helper Functions
// ============================================================================
/**
 * Convert Buffer or string to string
 */
function bufferToString(value) {
    if (value === null || value === undefined) {
        return undefined;
    }
    if (typeof value === 'string') {
        return value;
    }
    if (Buffer.isBuffer(value)) {
        return value.toString('utf-8');
    }
    return String(value);
}
/**
 * Convert string to Buffer
 */
function stringToBuffer(value) {
    if (value === null || value === undefined) {
        return null;
    }
    return Buffer.from(value, 'utf-8');
}
/**
 * Parse message value from KafkaJS format
 */
function parseMessageValue(value) {
    if (value === null) {
        return null;
    }
    const strValue = bufferToString(value) ?? '';
    // Try to parse as JSON
    try {
        return JSON.parse(strValue);
    }
    catch {
        // Return as string if not valid JSON
        return strValue;
    }
}
/**
 * Convert KafkaJS headers to KafkaLake format
 */
function convertHeaders(headers) {
    if (!headers) {
        return undefined;
    }
    const result = {};
    for (const [key, value] of Object.entries(headers)) {
        if (Array.isArray(value)) {
            // Take the first value if array
            result[key] = bufferToString(value[0]) ?? '';
        }
        else {
            result[key] = bufferToString(value) ?? '';
        }
    }
    return result;
}
/**
 * Convert KafkaLake message to KafkaJS format
 */
function convertToKafkaJSMessage(message) {
    // Serialize value to string for Buffer conversion
    let valueStr = null;
    if (message._value !== null && message._value !== undefined) {
        if (typeof message._value === 'string') {
            valueStr = message._value;
        }
        else {
            valueStr = JSON.stringify(message._value);
        }
    }
    // Convert headers to Buffer format
    const headers = {};
    if (message._headers) {
        for (const [key, value] of Object.entries(message._headers)) {
            headers[key] = value ? Buffer.from(value, 'utf-8') : undefined;
        }
    }
    // Convert key to Buffer
    let keyBuffer = null;
    if (message._key !== undefined && message._key !== null) {
        if (message._key instanceof Uint8Array) {
            keyBuffer = Buffer.from(message._key);
        }
        else if (typeof message._key === 'string') {
            keyBuffer = Buffer.from(message._key, 'utf-8');
        }
        else {
            keyBuffer = Buffer.from(String(message._key), 'utf-8');
        }
    }
    return {
        key: keyBuffer,
        value: valueStr ? Buffer.from(valueStr, 'utf-8') : null,
        headers,
        timestamp: (message._ts / 1000000n).toString(), // Convert nanoseconds to milliseconds
        offset: message._offset.toString(),
        size: valueStr ? Buffer.byteLength(valueStr, 'utf-8') : 0,
        attributes: 0,
    };
}
// ============================================================================
// Log Levels (for compatibility)
// ============================================================================
export const logLevel = {
    NOTHING: 0,
    ERROR: 1,
    WARN: 2,
    INFO: 4,
    DEBUG: 5,
};
// ============================================================================
// Compression Types (for compatibility - not actually used)
// ============================================================================
export const CompressionTypes = {
    None: 0,
    GZIP: 1,
    Snappy: 2,
    LZ4: 3,
    ZSTD: 4,
};
// ============================================================================
// Partitioners (for compatibility - not actually used)
// ============================================================================
export const Partitioners = {
    /** Default partitioner - not implemented, uses KafkaLake's partitioning */
    DefaultPartitioner: () => {
        consoleLogger.warn('Custom partitioners are not supported.');
        return () => 0;
    },
    /** Legacy partitioner - not implemented */
    LegacyPartitioner: () => {
        consoleLogger.warn('Custom partitioners are not supported.');
        return () => 0;
    },
    /** JavaCompatiblePartitioner - not implemented */
    JavaCompatiblePartitioner: () => {
        consoleLogger.warn('Custom partitioners are not supported.');
        return () => 0;
    },
};
// Default export
export default Kafka;
//# sourceMappingURL=kafkajs.js.map