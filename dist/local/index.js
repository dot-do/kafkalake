/**
 * Simple local mode for KafkaLake
 *
 * Stores messages in .kafkalake/{topic}.parquet files.
 * Consumer offsets stored in parquet key-value metadata.
 * Auto-escalates to partitioned mode when file > 100MB.
 */
import { createConsumeIterator } from '../client/consume-iterator.js';
import { createPipeline, extractInitialMatch, } from '../aggregation/index.js';
import { Mutex, MutexManager } from '../utils/lock-manager.js';
import { bigintReviver, bigintReplacer } from '../utils/offset-utils.js';
import { matchesValueFilter } from '../utils/filter-utils.js';
import { SerializationError, ValidationError } from '../errors.js';
import { validateConsumerGroupState, ConsumerGroupValidationError, escapeSqlIdentifier, escapeSqlString, escapeJsonFieldName, } from '../validation.js';
import { DEFAULT_CONFIG } from '../config.js';
import { toOffset, toTimestampNs, toPartitionId } from '../types/branded-types.js';
// Check if we're in a Node.js environment with fs module available
let nodeFs = null;
let nodePath = null;
// eslint-disable-next-line @typescript-eslint/no-explicit-any
let ParquetTopicStorageClass = null;
let nodeModulesLoaded = false;
let nodeModulesLoadPromise = null;
// DuckDB module for SQL queries (loaded lazily)
let duckdbModule = null;
let duckdbLoaded = false;
let duckdbLoadPromise = null;
/**
 * Lazily load the DuckDB module for SQL query support.
 *
 * DuckDB is an optional dependency used for SQL queries against topic
 * parquet files. This function ensures the module is loaded at most once,
 * using a shared promise to prevent concurrent import attempts.
 *
 * @returns true if DuckDB was successfully loaded, false if unavailable
 */
async function ensureDuckDB() {
    if (duckdbLoaded) {
        return duckdbModule !== null;
    }
    // Early exit if not in Node.js environment
    if (!isNodeEnvironment()) {
        duckdbLoaded = true;
        return false;
    }
    // Avoid multiple concurrent load attempts
    if (duckdbLoadPromise) {
        return duckdbLoadPromise;
    }
    duckdbLoadPromise = (async () => {
        try {
            duckdbModule = await import('duckdb-async');
            duckdbLoaded = true;
            return true;
        }
        catch {
            // DuckDB not available
            duckdbLoaded = true;
            return false;
        }
    })();
    return duckdbLoadPromise;
}
/**
 * Lazily load Node.js filesystem modules and ParquetTopicStorage.
 *
 * Dynamically imports `node:fs`, `node:path`, and the ParquetTopicStorage
 * class. These modules are only available in Node.js environments and will
 * fail gracefully in Cloudflare Workers. Uses a shared promise to prevent
 * concurrent import attempts (TOCTOU-safe).
 *
 * @returns true if all Node.js modules were successfully loaded, false otherwise
 */
async function ensureNodeModules() {
    if (nodeModulesLoaded) {
        return nodeFs !== null;
    }
    // Early exit if not in Node.js environment
    if (!isNodeEnvironment()) {
        nodeModulesLoaded = true;
        return false;
    }
    // Avoid multiple concurrent load attempts
    if (nodeModulesLoadPromise) {
        return nodeModulesLoadPromise;
    }
    nodeModulesLoadPromise = (async () => {
        try {
            // Try to dynamically import Node.js modules
            // These imports will only work in Node.js environment
            const fsModule = await import('node:fs');
            const pathModule = await import('node:path');
            // Only import parquet-topic if fs is available
            if (typeof fsModule.mkdirSync !== 'function') {
                throw new Error('fs.mkdirSync not available');
            }
            const parquetModule = await import('./parquet-topic.js');
            nodeFs = fsModule;
            nodePath = pathModule;
            ParquetTopicStorageClass = parquetModule.ParquetTopicStorage;
            nodeModulesLoaded = true;
            return true;
        }
        catch {
            // Running in an environment without Node.js fs module (e.g., Cloudflare Workers)
            nodeModulesLoaded = true;
            return false;
        }
    })();
    return nodeModulesLoadPromise;
}
/**
 * Synchronously check whether the current runtime is Node.js.
 *
 * Detects Node.js by checking for `process.versions.node`. This is used
 * during construction (before async operations are available) to decide
 * whether filesystem persistence should be attempted.
 *
 * @returns true if running in a Node.js environment, false otherwise
 */
function isNodeEnvironment() {
    try {
        // Check if process.versions.node exists (Node.js indicator)
        return typeof process !== 'undefined' && typeof process.versions?.node === 'string';
    }
    catch {
        return false;
    }
}
/** Default local storage path */
const DEFAULT_LOCAL_PATH = '.';
/** File size threshold for auto-escalation to partitioned mode (100MB) */
const ESCALATION_THRESHOLD = DEFAULT_CONFIG.local.maxSimpleFileSizeBytes;
/** Singleton storage instances per basePath */
const storageInstances = new Map();
/** Promise-based singleton creation to prevent TOCTOU race conditions */
const storageInstancePromises = new Map();
/**
 * Local storage backend using single parquet file per topic
 */
export class LocalStorage {
    basePath;
    parquetStorage = null;
    messageCache = new Map();
    metadataCache = new Map();
    consumerGroupCache = new Map();
    groupMutexes = new Map();
    activeConsumers = new Map(); // partition key -> consumer ID
    loadedTopics = new Set(); // tracks topics loaded from disk
    // Separate map for tracking claimed offsets (for concurrent consumer coordination)
    // These are NOT persisted and are separate from committed offsets
    claimedOffsets = new Map();
    // Track active consumer count per group (for detecting when claimed offsets are stale)
    activeConsumerCount = new Map(); // "groupId:topic:partition" -> count
    persistEnabled;
    nodeModulesChecked = false;
    constructor(basePath, persistEnabled = true) {
        this.basePath = basePath;
        // Persistence will be lazily initialized when needed
        this.persistEnabled = persistEnabled && isNodeEnvironment();
    }
    /**
     * Initialize parquet storage (called lazily on first use)
     */
    async initParquetStorage() {
        if (this.parquetStorage !== null) {
            return true;
        }
        if (!this.persistEnabled) {
            return false;
        }
        if (this.nodeModulesChecked) {
            return this.parquetStorage !== null;
        }
        const hasNodeModules = await ensureNodeModules();
        this.nodeModulesChecked = true;
        if (hasNodeModules && ParquetTopicStorageClass) {
            this.parquetStorage = new ParquetTopicStorageClass(this.basePath);
            return true;
        }
        else {
            // Disable persistence if Node modules aren't available
            this.persistEnabled = false;
            return false;
        }
    }
    /**
     * Get or create a storage instance for the given path (synchronous version).
     *
     * Note: This method has a potential TOCTOU race condition under extreme concurrency.
     * For guaranteed singleton behavior under concurrent initialization, use getInstanceAsync().
     * In practice, this method is safe because:
     * 1. The constructor is lightweight (no async operations)
     * 2. Duplicate instances would be functionally equivalent
     * 3. The instance is cached after first creation
     */
    static getInstance(basePath = DEFAULT_LOCAL_PATH, persistEnabled = true) {
        const cacheKey = `${basePath}:${persistEnabled}`;
        const existing = storageInstances.get(cacheKey);
        if (existing) {
            return existing;
        }
        const instance = new LocalStorage(basePath, persistEnabled);
        storageInstances.set(cacheKey, instance);
        return instance;
    }
    /**
     * Get or create a storage instance for the given path (async version).
     *
     * Uses Promise-based lazy initialization to ensure single instance creation
     * even under concurrent calls. This prevents TOCTOU race conditions.
     */
    static getInstanceAsync(basePath = DEFAULT_LOCAL_PATH, persistEnabled = true) {
        const cacheKey = `${basePath}:${persistEnabled}`;
        // Fast path: return existing instance
        const existing = storageInstances.get(cacheKey);
        if (existing) {
            return Promise.resolve(existing);
        }
        // Check if instance creation is already in progress
        const existingPromise = storageInstancePromises.get(cacheKey);
        if (existingPromise) {
            return existingPromise;
        }
        // Create new instance with Promise-based synchronization
        const instancePromise = (async () => {
            // Double-check after acquiring the "lock" (promise creation)
            const doubleCheck = storageInstances.get(cacheKey);
            if (doubleCheck) {
                return doubleCheck;
            }
            const instance = new LocalStorage(basePath, persistEnabled);
            storageInstances.set(cacheKey, instance);
            return instance;
        })();
        // Store the promise to prevent concurrent creation attempts
        storageInstancePromises.set(cacheKey, instancePromise);
        // Clean up the promise after resolution (keep only the instance in cache)
        void (async () => {
            try {
                await instancePromise;
            }
            finally {
                // Remove the promise whether it succeeded or failed, so retry is possible on error
                storageInstancePromises.delete(cacheKey);
            }
        })();
        return instancePromise;
    }
    /**
     * Clear all cached data.
     *
     * @internal This method is intended for testing only. It clears all in-memory
     * caches including messages, metadata, consumer groups, and active consumers.
     * Do not call this in production code.
     */
    clearAll() {
        this.messageCache.clear();
        this.metadataCache.clear();
        this.consumerGroupCache.clear();
        this.groupMutexes.clear();
        this.activeConsumers.clear();
        this.loadedTopics.clear();
        this.claimedOffsets.clear();
        this.activeConsumerCount.clear();
    }
    /**
     * Clear all storage instances.
     *
     * @internal This method is intended for testing only. It clears data from all
     * LocalStorage singleton instances and resets pending instance promises. This
     * ensures clean state between test runs. Do not call this in production code.
     */
    static clearAllInstances() {
        // Clear data from all instances but keep the instances themselves
        // This ensures all clients (including singleton default client) share the same cleared state
        storageInstances.forEach(storage => storage.clearAll());
        // Clear pending instance promises to ensure clean state
        storageInstancePromises.clear();
        // Don't clear the storageInstances map itself - we want to reuse instances
    }
    /**
     * Get the parquet file path for a topic (private)
     */
    getTopicPath(topic) {
        return `${this.basePath}/${topic}.parquet`;
    }
    /**
     * Get the kafkalake directory path
     */
    getKafkalakeDir() {
        if (nodePath) {
            return nodePath.join(this.basePath, '.kafkalake');
        }
        return `${this.basePath}/.kafkalake`;
    }
    /**
     * Get the parquet file path for a topic (public, for SQL queries)
     */
    getParquetPath(topic) {
        // Sanitize topic name for filesystem safety
        const sanitized = topic.replace(/[/\\:*?"<>|]/g, '_');
        if (nodePath) {
            return nodePath.join(this.basePath, '.kafkalake', `${sanitized}.parquet`);
        }
        return `${this.basePath}/.kafkalake/${sanitized}.parquet`;
    }
    /**
     * List all available topics by scanning the kafkalake directory
     */
    async listTopics() {
        await this.initParquetStorage();
        if (!this.persistEnabled || !nodeFs) {
            // Return topics from in-memory cache if no persistence
            return Array.from(this.messageCache.keys());
        }
        const kafkalakeDir = this.getKafkalakeDir();
        if (!nodeFs.existsSync(kafkalakeDir)) {
            return [];
        }
        const files = nodeFs.readdirSync(kafkalakeDir);
        const topics = [];
        for (const file of files) {
            if (file.endsWith('.parquet')) {
                // Remove .parquet extension to get topic name
                const topic = file.slice(0, -8);
                topics.push(topic);
            }
        }
        return topics;
    }
    /**
     * Get the base path for this storage instance
     */
    getBasePath() {
        return this.basePath;
    }
    /**
     * Check if persistence is enabled
     */
    isPersistEnabled() {
        return this.persistEnabled;
    }
    /**
     * Get consumer group metadata path
     */
    getConsumerGroupPath(groupId) {
        if (nodePath) {
            return nodePath.join(this.basePath, '.kafkalake', '_metadata', 'consumer-groups', `${groupId}.json`);
        }
        // Fallback for non-Node environments (shouldn't be reached if persistence is disabled)
        return `${this.basePath}/.kafkalake/_metadata/consumer-groups/${groupId}.json`;
    }
    /**
     * Load topic data from disk into cache if not already loaded
     */
    async ensureTopicLoaded(topic) {
        if (this.loadedTopics.has(topic)) {
            return;
        }
        // Mark as loaded to prevent re-entry
        this.loadedTopics.add(topic);
        // Try to initialize parquet storage
        const hasParquet = await this.initParquetStorage();
        if (!hasParquet || !this.parquetStorage) {
            return;
        }
        // Try to read existing messages from parquet file
        try {
            const storedMessages = await this.parquetStorage.read(topic, {
                startOffset: 0n,
                maxMessages: Number.MAX_SAFE_INTEGER,
            });
            if (storedMessages.length > 0) {
                // Convert stored messages to KafkaLakeMessage format
                const messages = storedMessages.map(msg => ({
                    _offset: toOffset(msg.offset),
                    _ts: toTimestampNs(msg.timestamp),
                    _partition: toPartitionId(0),
                    _key: msg.key ?? undefined,
                    _headers: msg.headers,
                    _value: msg.value,
                }));
                this.messageCache.set(topic, messages);
                // Update metadata cache
                const lowWatermark = messages[0]._offset;
                const highWatermark = messages[messages.length - 1]._offset + 1n;
                this.metadataCache.set(topic, { lowWatermark, highWatermark });
            }
        }
        catch (error) {
            // File doesn't exist or is corrupted - start fresh
        }
    }
    /**
     * Read messages from local parquet file
     */
    async read(topic, _partition, startOffset, maxMessages) {
        // Ensure topic data is loaded from disk
        await this.ensureTopicLoaded(topic);
        const cacheKey = topic;
        const cached = this.messageCache.get(cacheKey) ?? [];
        // Filter messages by offset range
        const filtered = cached.filter((msg) => msg._offset >= startOffset);
        return filtered.slice(0, maxMessages);
    }
    /**
     * Write messages to local parquet file
     */
    async write(topic, _partition, messages) {
        // Ensure topic data is loaded from disk first
        await this.ensureTopicLoaded(topic);
        const cacheKey = topic;
        const existing = this.messageCache.get(cacheKey) ?? [];
        // Append new messages
        const updated = [...existing, ...messages];
        this.messageCache.set(cacheKey, updated);
        // Update metadata
        const lowWatermark = updated.length > 0 ? updated[0]._offset : 0n;
        const highWatermark = updated.length > 0 ? updated[updated.length - 1]._offset + 1n : 0n;
        this.metadataCache.set(cacheKey, { lowWatermark, highWatermark });
        // Persist to parquet file if available
        if (this.persistEnabled && this.parquetStorage) {
            // Convert KafkaLakeMessage to TopicMessage format for ParquetTopicStorage
            const topicMessages = messages.map(msg => ({
                key: typeof msg._key === 'string' || msg._key instanceof Uint8Array ? msg._key : msg._key !== undefined ? String(msg._key) : null,
                value: msg._value,
                timestamp: Number(msg._ts / 1000000n), // Convert nanoseconds to milliseconds
                headers: msg._headers ?? {},
            }));
            await this.parquetStorage.appendBatch(topic, topicMessages);
        }
    }
    /**
     * Get partition metadata
     */
    async getMetadata(topic, _partition) {
        // Ensure topic data is loaded from disk
        await this.ensureTopicLoaded(topic);
        const cacheKey = topic;
        return this.metadataCache.get(cacheKey) ?? { lowWatermark: 0n, highWatermark: 0n };
    }
    /**
     * Find messages with predicate pushdown.
     *
     * When parquet storage is available, this uses hyparquet's filtering capabilities
     * to skip row groups that don't match the filter (using column statistics).
     * For in-memory cache, it falls back to post-read filtering.
     *
     * @param topic - Topic name
     * @param filter - MongoDB-style filter
     * @param options - Find options (limit, skip)
     * @returns Matching messages
     */
    async findWithFilter(topic, filter, options) {
        // If parquet storage is available, use predicate pushdown
        if (this.persistEnabled && this.parquetStorage) {
            await this.initParquetStorage();
            if (this.parquetStorage) {
                const storedMessages = await this.parquetStorage.findWithFilter(topic, {
                    filter,
                    limit: options?.limit,
                    skip: options?.skip,
                });
                // Convert to KafkaLakeMessage format
                return storedMessages.map(msg => ({
                    _offset: toOffset(msg.offset),
                    _ts: toTimestampNs(msg.timestamp),
                    _partition: toPartitionId(0),
                    _key: msg.key ?? undefined,
                    _headers: msg.headers,
                    _value: msg.value,
                }));
            }
        }
        // Fall back to in-memory filtering
        await this.ensureTopicLoaded(topic);
        const cached = this.messageCache.get(topic) ?? [];
        // Apply filter
        let filtered = cached;
        if (filter) {
            filtered = cached.filter(msg => matchesValueFilter(msg._value, filter));
        }
        // Apply skip and limit
        const skip = options?.skip ?? 0;
        const limit = options?.limit ?? filtered.length;
        return filtered.slice(skip, skip + limit);
    }
    /**
     * Load consumer group state
     */
    async loadConsumerGroup(groupId) {
        // Check cache first
        const cached = this.consumerGroupCache.get(groupId);
        if (cached) {
            return cached;
        }
        // Initialize parquet storage to ensure nodeFs/nodePath are loaded
        await this.initParquetStorage();
        // Try to load from disk if persistence is enabled and Node.js fs is available
        if (this.persistEnabled && nodeFs) {
            try {
                const groupPath = this.getConsumerGroupPath(groupId);
                if (nodeFs.existsSync(groupPath)) {
                    const data = nodeFs.readFileSync(groupPath, 'utf-8');
                    const parsed = JSON.parse(data, bigintReviver);
                    // Validate the loaded state to ensure schema compliance
                    const validated = validateConsumerGroupState(parsed);
                    this.consumerGroupCache.set(groupId, validated);
                    return validated;
                }
            }
            catch (error) {
                // Re-throw validation errors with context
                if (error instanceof ConsumerGroupValidationError) {
                    throw new ConsumerGroupValidationError(`Failed to load consumer group "${groupId}": ${error.message}`);
                }
                // File doesn't exist or is corrupted - return null
            }
        }
        return null;
    }
    /**
     * Register an active consumer for coordination
     */
    registerConsumer(groupId, topic, partition) {
        const key = `${groupId}:${topic}:${partition}`;
        const current = this.activeConsumerCount.get(key) ?? 0;
        this.activeConsumerCount.set(key, current + 1);
    }
    /**
     * Unregister a consumer when it finishes
     */
    unregisterConsumer(groupId, topic, partition) {
        const key = `${groupId}:${topic}:${partition}`;
        const current = this.activeConsumerCount.get(key) ?? 0;
        if (current > 0) {
            this.activeConsumerCount.set(key, current - 1);
        }
        // If no more active consumers, clear the claimed offset
        if (current <= 1) {
            this.claimedOffsets.delete(key);
        }
    }
    /**
     * Save consumer group state
     */
    async saveConsumerGroup(state) {
        this.consumerGroupCache.set(state.groupId, state);
        // Also update claimedOffsets to keep them in sync with committed offsets
        // This ensures that claimedOffsets is at least as high as committed offsets
        for (const [topic, partitionOffsets] of Object.entries(state.offsets)) {
            for (const [partition, offset] of Object.entries(partitionOffsets)) {
                const claimKey = `${state.groupId}:${topic}:${partition}`;
                const currentClaimed = this.claimedOffsets.get(claimKey) ?? 0n;
                // Only update if committed offset is higher
                if (offset > currentClaimed) {
                    this.claimedOffsets.set(claimKey, offset);
                }
            }
        }
        // Persist to disk if enabled and Node.js fs is available
        if (this.persistEnabled && nodeFs && nodePath) {
            const groupPath = this.getConsumerGroupPath(state.groupId);
            const groupDir = nodePath.dirname(groupPath);
            // Ensure directory exists
            if (!nodeFs.existsSync(groupDir)) {
                nodeFs.mkdirSync(groupDir, { recursive: true });
            }
            // Convert bigints to strings for JSON serialization
            const json = JSON.stringify(state, bigintReplacer, 2);
            nodeFs.writeFileSync(groupPath, json, 'utf-8');
        }
    }
    /**
     * Get or create a mutex for the given key
     */
    getMutex(key) {
        let mutex = this.groupMutexes.get(key);
        if (!mutex) {
            mutex = new Mutex();
            this.groupMutexes.set(key, mutex);
        }
        return mutex;
    }
    /**
     * Atomically fetch messages for a consumer group with proper offset management.
     * This ensures two consumers in the same group don't read the same messages.
     * Uses a proper mutex to prevent race conditions between checking and acquiring the lock.
     * Messages are claimed immediately by updating the claimed offset before returning.
     *
     * Note: This method updates `claimedOffsets` for coordination, NOT `consumerGroupCache`.
     * The `consumerGroupCache` is only updated by explicit commits (saveConsumerGroup).
     */
    async atomicGroupFetch(groupId, topic, partition, startOffset, maxMessages) {
        const lockKey = `${groupId}:${topic}:${partition}:fetch`;
        const claimKey = `${groupId}:${topic}:${partition}`;
        // Use a proper mutex to avoid race condition between check and acquire
        const mutex = this.getMutex(lockKey);
        const release = await mutex.acquire();
        try {
            // Get committed offset (the official persisted offset)
            const state = this.consumerGroupCache.get(groupId);
            const committedOffset = state?.offsets[topic]?.[partition] ?? 0n;
            // Get claimed offset (for concurrent consumer coordination)
            let claimedOffset = this.claimedOffsets.get(claimKey) ?? 0n;
            // Check if there are other active consumers in this group
            const activeCount = this.activeConsumerCount.get(claimKey) ?? 0;
            // Handle offset synchronization:
            // - If there are active consumers, use claimed offset for coordination
            // - If no active consumers and committed offset is 0, ignore stale claimed offset
            // - If committed offset exists, use it as the floor
            if (activeCount === 0 && committedOffset === 0n && claimedOffset > 0n) {
                // No active consumers and no commits - claimed offset is stale
                claimedOffset = 0n;
                this.claimedOffsets.delete(claimKey);
            }
            else if (committedOffset > 0n && claimedOffset < committedOffset) {
                // Committed offset exists - ensure claimed is at least as high
                claimedOffset = committedOffset;
                this.claimedOffsets.set(claimKey, committedOffset);
            }
            // Use the max of requested offset and claimed offset for coordination
            const fetchOffset = claimedOffset > startOffset ? claimedOffset : startOffset;
            // Read messages from offset
            const messages = await this.read(topic, partition, fetchOffset, maxMessages);
            // Calculate next offset to claim (reserve these messages for this consumer)
            const nextOffset = messages.length > 0
                ? messages[messages.length - 1]._offset + 1n
                : fetchOffset;
            // Update the claimed offset for coordination
            // This is separate from the committed offset and is NOT persisted
            if (messages.length > 0) {
                this.claimedOffsets.set(claimKey, nextOffset);
            }
            return { messages, claimedOffset: nextOffset };
        }
        finally {
            // Release the mutex
            release();
        }
    }
}
/**
 * Local KafkaLake client for simple single-file mode
 */
export class LocalKafkaLake {
    storage;
    offsetCounters = new Map();
    lastTimestamp = 0n;
    produceMutex = new MutexManager();
    constructor(options) {
        // Handle both old-style string basePath and new options object
        const opts = typeof options === 'string'
            ? { basePath: options }
            : options ?? {};
        const persistEnabled = opts.persist !== false;
        this.storage = LocalStorage.getInstance(opts.basePath, persistEnabled);
        // Clear storage on init if explicitly requested (useful for tests)
        if (opts.clearStorageOnInit) {
            this.storage.clearAll();
        }
    }
    /**
     * Get a unique timestamp that's guaranteed to be greater than the last one
     */
    getUniqueTimestamp() {
        const now = getTimestampNano();
        // Ensure timestamp is always increasing
        if (now <= this.lastTimestamp) {
            this.lastTimestamp = this.lastTimestamp + 1n;
        }
        else {
            this.lastTimestamp = now;
        }
        return this.lastTimestamp;
    }
    /**
     * Produce a message to a topic
     */
    async produce(topic, value, key) {
        // Validate topic name
        validateTopicName(topic);
        // Validate and serialize value
        const serializedValue = serializeValue(value);
        const partition = 0; // Local mode uses single partition
        // Use mutex to ensure atomic offset assignment for concurrent produces
        return await this.produceMutex.withLock(`produce:${topic}`, async () => {
            // Get next offset from storage (ensures consistency across client instances)
            const metadata = await this.storage.getMetadata(topic, partition);
            const offset = metadata.highWatermark;
            this.offsetCounters.set(topic, offset + 1n);
            // Get unique timestamp (ensure it's always increasing)
            const timestamp = this.getUniqueTimestamp();
            // Create message with nanosecond precision timestamp
            const message = {
                _offset: toOffset(offset),
                _ts: toTimestampNs(timestamp),
                _partition: toPartitionId(partition),
                _key: key,
                _value: serializedValue,
            };
            // Write to storage
            await this.storage.write(topic, partition, [message]);
            return { offset, partition };
        });
    }
    /**
     * Produce multiple messages
     */
    async produceMany(topic, values) {
        // Validate topic name
        validateTopicName(topic);
        const partition = 0;
        // Use mutex to ensure atomic offset assignment for concurrent produces
        return await this.produceMutex.withLock(`produce:${topic}`, async () => {
            const offsets = [];
            const messages = [];
            // Get next offset from storage (ensures consistency across client instances)
            const metadata = await this.storage.getMetadata(topic, partition);
            const baseOffset = metadata.highWatermark;
            const baseTimestamp = this.getUniqueTimestamp();
            for (let i = 0; i < values.length; i++) {
                const offset = baseOffset + BigInt(i);
                offsets.push(offset);
                messages.push({
                    _offset: toOffset(offset),
                    _ts: toTimestampNs(baseTimestamp + BigInt(i)),
                    _partition: toPartitionId(partition),
                    _value: values[i],
                });
            }
            // Update last timestamp to account for all messages in batch
            this.lastTimestamp = baseTimestamp + BigInt(values.length - 1);
            this.offsetCounters.set(topic, baseOffset + BigInt(values.length));
            await this.storage.write(topic, partition, messages);
            return { offsets, partition };
        });
    }
    /**
     * Produce multiple messages with keys and headers
     */
    async produceManyWithKeys(topic, messages) {
        // Validate topic name
        validateTopicName(topic);
        const partition = 0;
        // Use mutex to ensure atomic offset assignment for concurrent produces
        return await this.produceMutex.withLock(`produce:${topic}`, async () => {
            const offsets = [];
            const kafkaMessages = [];
            // Get next offset from storage (ensures consistency across client instances)
            const metadata = await this.storage.getMetadata(topic, partition);
            const baseOffset = metadata.highWatermark;
            const baseTimestamp = this.getUniqueTimestamp();
            for (let i = 0; i < messages.length; i++) {
                const msg = messages[i];
                const offset = baseOffset + BigInt(i);
                offsets.push(offset);
                // Validate and serialize value
                const serializedValue = serializeValue(msg.value);
                kafkaMessages.push({
                    _offset: toOffset(offset),
                    _ts: toTimestampNs(baseTimestamp + BigInt(i)),
                    _partition: toPartitionId(partition),
                    _key: msg.key,
                    _headers: msg.headers,
                    _value: serializedValue,
                });
            }
            // Update last timestamp to account for all messages in batch
            this.lastTimestamp = baseTimestamp + BigInt(messages.length - 1);
            this.offsetCounters.set(topic, baseOffset + BigInt(messages.length));
            await this.storage.write(topic, partition, kafkaMessages);
            return { offsets, partition };
        });
    }
    /**
     * Find messages matching a filter.
     *
     * This method uses predicate pushdown when parquet storage is available:
     * - Filters on system fields (_offset, _ts) are pushed to parquet row group level
     * - Row groups that don't match are skipped entirely (using column statistics)
     * - Value-based filters are applied after deserialization
     *
     * For in-memory cache, standard post-read filtering is used.
     */
    async *find(topic, filter, options) {
        // Use predicate pushdown through LocalStorage.findWithFilter
        const messages = await this.storage.findWithFilter(topic, filter, options);
        for (const msg of messages) {
            yield msg;
        }
    }
    /**
     * Find a single message
     */
    async findOne(topic, filter) {
        for await (const msg of this.find(topic, filter, { limit: 1 })) {
            return msg;
        }
        return null;
    }
    /**
     * Count messages matching filter
     */
    async count(topic, filter) {
        let count = 0;
        for await (const _msg of this.find(topic, filter)) {
            count++;
        }
        return count;
    }
    /**
     * Execute SQL query against topics using DuckDB.
     *
     * Topic parquet files are registered as virtual tables automatically.
     * The query can reference topics by name (e.g., SELECT * FROM my_topic).
     *
     * System fields available in queries:
     * - _offset: Message offset (bigint)
     * - _ts: Timestamp in nanoseconds (bigint)
     * - _partition: Partition number (int)
     * - All value fields are accessible by name (extracted from JSON value column)
     *
     * @param query - SQL query string
     * @param params - Optional positional parameters ($1, $2, etc.)
     * @returns Query results as typed array
     */
    async sql(query, params) {
        // Validate query
        if (!query || typeof query !== 'string' || query.trim().length === 0) {
            throw new ValidationError('SQL query cannot be empty');
        }
        // Ensure DuckDB is available
        const hasDuckDB = await ensureDuckDB();
        if (!hasDuckDB || !duckdbModule) {
            throw new Error('DuckDB is not available in this environment');
        }
        // Get the kafkalake directory
        const kafkalakeDir = this.storage.getKafkalakeDir();
        // Create an in-memory DuckDB database
        const db = await duckdbModule.Database.create(':memory:');
        try {
            // Enable JSON extension for parsing value column
            await db.run('INSTALL json; LOAD json;');
            // Get list of topics to register as tables
            const topics = await this.storage.listTopics();
            // Extract topic names referenced in the query
            // This is a simple regex-based approach to find table references
            const referencedTopics = this.extractTopicReferences(query, topics);
            // Register each referenced topic as a view
            for (const topic of referencedTopics) {
                const parquetPath = this.storage.getParquetPath(topic);
                // Check if the parquet file exists
                const hasFs = await ensureNodeModules();
                if (hasFs && nodeFs && !nodeFs.existsSync(parquetPath)) {
                    // Topic doesn't exist, create an empty view
                    const escapedViewName = escapeSqlIdentifier(topic);
                    await db.run(`
            CREATE VIEW ${escapedViewName} AS
            SELECT
              CAST(0 AS BIGINT) AS _offset,
              CAST(0 AS BIGINT) AS _ts,
              CAST(0 AS INTEGER) AS _partition,
              NULL AS _key,
              '{}' AS _value
            WHERE FALSE
          `);
                    continue;
                }
                // Register the parquet file and create a view that unpacks the JSON value
                await this.registerTopicView(db, topic, parquetPath);
            }
            // Execute the query
            let results;
            if (params && params.length > 0) {
                // Use prepared statement for parameterized queries
                const stmt = await db.prepare(query);
                try {
                    results = await stmt.all(...params);
                }
                finally {
                    await stmt.finalize();
                }
            }
            else {
                results = await db.all(query);
            }
            return results;
        }
        catch (error) {
            // Re-throw with more context
            if (error instanceof Error) {
                throw new Error(`SQL query error: ${error.message}`);
            }
            throw error;
        }
        finally {
            // Close the database
            await db.close();
        }
    }
    /**
     * Extract topic names referenced in a SQL query by pattern-matching
     * `FROM`, `JOIN`, and `INTO` clauses.
     *
     * Uses regex to parse both unquoted and double-quoted identifiers after
     * SQL table-reference keywords. Filters out SQL reserved words to avoid
     * false positives (e.g., `FROM SELECT` would not add "SELECT" as a topic).
     *
     * @param query - The raw SQL query string
     * @param availableTopics - Known topic names used to disambiguate identifiers
     * @returns Deduplicated array of topic names found in the query
     */
    extractTopicReferences(query, availableTopics) {
        const topics = new Set();
        // Simple regex to find FROM, JOIN, INTO clauses
        // This handles: FROM topic, JOIN topic, INTO topic
        const tableRefRegex = /(?:FROM|JOIN|INTO)\s+["']?([a-zA-Z_][a-zA-Z0-9_-]*)["']?/gi;
        let match;
        while ((match = tableRefRegex.exec(query)) !== null) {
            const topicName = match[1];
            if (topicName === undefined)
                continue;
            // Check if this is an available topic or could be one
            if (availableTopics.includes(topicName) || !this.isReservedWord(topicName)) {
                topics.add(topicName);
            }
        }
        // Also check for quoted identifiers with special characters
        const quotedRefRegex = /(?:FROM|JOIN|INTO)\s+"([^"]+)"/gi;
        while ((match = quotedRefRegex.exec(query)) !== null) {
            const topicName = match[1];
            if (topicName === undefined)
                continue;
            if (availableTopics.includes(topicName) || !this.isReservedWord(topicName)) {
                topics.add(topicName);
            }
        }
        return Array.from(topics);
    }
    /**
     * Check if a word is a SQL reserved keyword.
     *
     * Used by `extractTopicReferences` to avoid treating SQL keywords
     * (e.g., `SELECT`, `WHERE`, `GROUP`) as topic names when they appear
     * after `FROM`, `JOIN`, or `INTO` in a query.
     *
     * @param word - The word to check (case-insensitive)
     * @returns `true` if the word is a recognized SQL reserved keyword
     */
    isReservedWord(word) {
        const reserved = new Set([
            'SELECT', 'FROM', 'WHERE', 'JOIN', 'LEFT', 'RIGHT', 'INNER', 'OUTER',
            'ON', 'AND', 'OR', 'NOT', 'IN', 'IS', 'NULL', 'TRUE', 'FALSE',
            'GROUP', 'BY', 'HAVING', 'ORDER', 'ASC', 'DESC', 'LIMIT', 'OFFSET',
            'UNION', 'ALL', 'DISTINCT', 'AS', 'CASE', 'WHEN', 'THEN', 'ELSE', 'END',
            'COUNT', 'SUM', 'AVG', 'MIN', 'MAX', 'WITH', 'CREATE', 'TABLE', 'VIEW',
            'INSERT', 'UPDATE', 'DELETE', 'DROP', 'ALTER', 'INDEX', 'PRIMARY', 'KEY',
        ]);
        return reserved.has(word.toUpperCase());
    }
    /**
     * Register a topic as a view in DuckDB.
     *
     * The view unpacks the JSON value column and adds system fields.
     * Uses DuckDB's JSON functions to properly extract and type values.
     *
     * SECURITY: All identifiers and strings are properly escaped to prevent SQL injection.
     */
    async registerTopicView(db, topic, parquetPath) {
        // First, read the parquet file to discover the schema
        // We need to know what fields are in the value JSON
        // Escape single quotes in path for SQL string literal
        const escapedPath = escapeSqlString(parquetPath);
        // Create a raw table from the parquet file
        // Sanitize topic for use as part of identifier (only allow alphanumeric and underscore)
        const sanitizedTopic = topic.replace(/[^a-zA-Z0-9_]/g, '_');
        const rawTableName = escapeSqlIdentifier(`_raw_${sanitizedTopic}`);
        await db.run(`CREATE TABLE ${rawTableName} AS SELECT * FROM read_parquet('${escapedPath}')`);
        // Check if the raw table has any rows to discover schema
        const countResult = await db.all(`SELECT COUNT(*) as cnt FROM ${rawTableName}`);
        const rowCount = Number(countResult[0]?.cnt ?? 0);
        // Properly escape topic name for use as view name
        const escapedTopicIdentifier = escapeSqlIdentifier(topic);
        if (rowCount === 0) {
            // No rows, create a simple view with system fields only
            await db.run(`
        CREATE VIEW ${escapedTopicIdentifier} AS
        SELECT
          "offset" AS _offset,
          "timestamp" AS _ts,
          0 AS _partition,
          "key" AS _key
        FROM ${rawTableName}
      `);
            return;
        }
        // Sample one row to discover JSON schema and types
        const sampleRows = await db.all(`SELECT value FROM ${rawTableName} LIMIT 1`);
        const sampleValue = sampleRows[0]?.value;
        const valueFields = [];
        if (sampleValue) {
            try {
                const parsed = JSON.parse(sampleValue);
                if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
                    for (const [key, val] of Object.entries(parsed)) {
                        let fieldType = 'string';
                        if (val === null) {
                            fieldType = 'null';
                        }
                        else if (typeof val === 'number') {
                            fieldType = 'number';
                        }
                        else if (typeof val === 'boolean') {
                            fieldType = 'boolean';
                        }
                        else if (Array.isArray(val)) {
                            fieldType = 'array';
                        }
                        else if (typeof val === 'object') {
                            fieldType = 'object';
                        }
                        valueFields.push({ name: key, type: fieldType });
                    }
                }
            }
            catch {
                // Not valid JSON, skip value extraction
            }
        }
        // Build the view SQL
        // System fields
        const selectClauses = [
            `"offset" AS _offset`,
            `"timestamp" AS _ts`,
            `0 AS _partition`,
            `"key" AS _key`,
        ];
        // Extract value fields from JSON with proper type casting
        // Use json_extract_string for strings, CAST for numbers/booleans
        // SECURITY: All field names are properly escaped for both SQL identifiers and JSON paths
        for (const field of valueFields) {
            // Escape field name for use as SQL identifier (column alias)
            const escapedFieldIdentifier = escapeSqlIdentifier(field.name);
            // Escape field name for use in JSON path (SQL string context)
            const escapedFieldForPath = escapeJsonFieldName(field.name);
            const jsonPath = `'$.${escapedFieldForPath}'`;
            switch (field.type) {
                case 'string':
                    // Use value->>path for string extraction (removes quotes)
                    selectClauses.push(`value->>'$.${escapedFieldForPath}' AS ${escapedFieldIdentifier}`);
                    break;
                case 'number':
                    // Cast to DOUBLE for numeric values
                    selectClauses.push(`CAST(value->>'$.${escapedFieldForPath}' AS DOUBLE) AS ${escapedFieldIdentifier}`);
                    break;
                case 'boolean':
                    // Cast to BOOLEAN
                    selectClauses.push(`CAST(value->>'$.${escapedFieldForPath}' AS BOOLEAN) AS ${escapedFieldIdentifier}`);
                    break;
                case 'array':
                    // Keep as JSON for arrays
                    selectClauses.push(`json_extract(value, ${jsonPath}) AS ${escapedFieldIdentifier}`);
                    break;
                case 'object':
                    // Keep as JSON for nested objects
                    selectClauses.push(`json_extract(value, ${jsonPath}) AS ${escapedFieldIdentifier}`);
                    break;
                default:
                    // Default: use string extraction
                    selectClauses.push(`value->>'$.${escapedFieldForPath}' AS ${escapedFieldIdentifier}`);
            }
        }
        // Create the view
        await db.run(`
      CREATE VIEW ${escapedTopicIdentifier} AS
      SELECT ${selectClauses.join(', ')}
      FROM ${rawTableName}
    `);
    }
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
    async aggregate(topic, pipeline) {
        // Extract initial $match for optimization (predicate pushdown)
        const { match, remainingPipeline } = extractInitialMatch(pipeline);
        // Create message fetcher that uses find() with optional filter
        const messageFetcher = () => this.find(topic, match);
        // Create and execute pipeline
        const aggregationPipeline = createPipeline(remainingPipeline, messageFetcher);
        return aggregationPipeline.toArray();
    }
    /**
     * Consume messages from a topic
     */
    async *consume(topic, groupId, fromBeginning = false) {
        // Load consumer group state if provided
        let startOffset = 0n;
        if (groupId && !fromBeginning) {
            const state = await this.storage.loadConsumerGroup(groupId);
            if (state?.offsets[topic]?.[0] !== undefined) {
                startOffset = state.offsets[topic][0];
            }
        }
        const { highWatermark } = await this.storage.getMetadata(topic, 0);
        const messages = await this.storage.read(topic, 0, startOffset, Number(highWatermark - startOffset));
        for (const msg of messages) {
            yield msg;
            // Update consumer group offset
            if (groupId) {
                await this.storage.saveConsumerGroup({
                    groupId,
                    offsets: { [topic]: { 0: msg._offset + 1n } },
                    updatedAt: Date.now(),
                });
            }
        }
    }
    /**
     * Create a consume iterator with full async iterator support
     */
    consumeIterator(topic, options) {
        const storage = this.storage;
        const groupId = options.groupId;
        const partition = 0; // Local mode uses single partition
        let registered = false;
        // Register consumer when iteration starts, unregister when it ends
        const registerIfNeeded = () => {
            if (groupId && !registered) {
                storage.registerConsumer(groupId, topic, partition);
                registered = true;
            }
        };
        const unregisterIfNeeded = () => {
            if (groupId && registered) {
                storage.unregisterConsumer(groupId, topic, partition);
                registered = false;
            }
        };
        // For consumer groups, we need atomic fetch to prevent duplicate reads
        const atomicFetch = async (topic, requestedOffset, maxMessages) => {
            // Register on first fetch
            registerIfNeeded();
            // Only bypass group coordination for explicit offset (not fromBeginning)
            // fromBeginning means "start from 0" but still coordinate within the group
            const bypassGroupCoordination = options.offset !== undefined;
            if (options.groupId && !bypassGroupCoordination) {
                // For consumer groups, use atomic fetch which locks and coordinates access
                const { messages } = await storage.atomicGroupFetch(options.groupId, topic, 0, requestedOffset, maxMessages);
                return messages;
            }
            else {
                // No group, or explicit offset positioning requested - just read normally from the requested offset
                return await storage.read(topic, 0, requestedOffset, maxMessages);
            }
        };
        const baseIterator = createConsumeIterator(topic, options, atomicFetch, async (topic) => {
            const { highWatermark } = await storage.getMetadata(topic, 0);
            return highWatermark;
        }, async (groupId) => {
            const state = await storage.loadConsumerGroup(groupId);
            return state?.offsets[topic]?.[0] ?? undefined;
        }, async (groupId, offset) => {
            // Update the committed offset for the group
            await storage.saveConsumerGroup({
                groupId,
                offsets: { [topic]: { 0: offset } },
                updatedAt: Date.now(),
            });
        });
        // Wrap the iterator to handle consumer registration/unregistration
        const wrappedIterator = {
            [Symbol.asyncIterator]() {
                const inner = baseIterator[Symbol.asyncIterator]();
                return {
                    async next() {
                        return inner.next();
                    },
                    async return(value) {
                        unregisterIfNeeded();
                        return inner.return?.(value) ?? { value: undefined, done: true };
                    },
                    async throw(error) {
                        unregisterIfNeeded();
                        if (inner.throw) {
                            return inner.throw(error);
                        }
                        throw error;
                    },
                };
            },
            commit: baseIterator.commit,
        };
        return wrappedIterator;
    }
    /**
     * List all available topics
     */
    async listTopics() {
        return await this.storage.listTopics();
    }
}
/**
 * Get current timestamp in nanoseconds with high precision.
 *
 * Converts `Date.now()` (milliseconds since Unix epoch) to nanoseconds
 * by multiplying by 1,000,000. Does not use `performance.now()` because
 * its epoch differs from `Date.now()`, which would cause timestamp
 * inconsistencies across messages.
 *
 * @returns Current wall-clock time as a BigInt in nanoseconds
 */
function getTimestampNano() {
    const now = Date.now();
    // Convert milliseconds to nanoseconds
    // Note: We don't use performance.now() here because it has a different epoch
    // than Date.now(), which would cause timestamp inconsistencies
    return BigInt(now) * 1000000n;
}
/**
 * Validate that a topic name is well-formed.
 *
 * Rejects empty strings, whitespace-only strings, and names containing
 * path separator characters (`/` or `\`) which could cause file-system
 * traversal issues in local storage mode.
 *
 * @param topic - The topic name to validate
 * @throws Error if the topic name is empty, whitespace-only, or contains invalid characters
 */
function validateTopicName(topic) {
    if (!topic || typeof topic !== 'string') {
        throw new Error('Topic name must be a non-empty string');
    }
    const trimmed = topic.trim();
    if (trimmed.length === 0) {
        throw new Error('Topic name cannot be empty or whitespace-only');
    }
    // Check for invalid characters
    if (topic.includes('/') || topic.includes('\\')) {
        throw new Error('Topic name cannot contain / or \\ characters');
    }
}
/**
 * Check if an error is a circular reference error from `JSON.stringify`.
 *
 * Different JS engines produce different error messages for circular references:
 * - V8 (Chrome/Node.js): "Converting circular structure to JSON"
 * - SpiderMonkey (Firefox): "cyclic object value"
 * - JavaScriptCore (Safari): "JSON.stringify cannot serialize cyclic structures"
 *
 * This function checks for keywords common across all engines to ensure
 * reliable detection in any runtime environment.
 *
 * @param error - The caught error to inspect
 * @returns `true` if the error indicates a circular reference, `false` otherwise
 */
function isCircularReferenceError(error) {
    if (!(error instanceof Error)) {
        return false;
    }
    const message = error.message.toLowerCase();
    // Check for common circular reference error messages across JS engines
    // V8 (Chrome, Node.js): "Converting circular structure to JSON"
    // SpiderMonkey (Firefox): "cyclic object value"
    // JavaScriptCore (Safari): "JSON.stringify cannot serialize cyclic structures"
    return (message.includes('circular') ||
        message.includes('cyclic') ||
        message.includes('converting circular structure'));
}
/**
 * Normalize a value into a JSON-safe representation for Parquet storage.
 *
 * Handles special JavaScript types that are not natively JSON-serializable:
 * - `BigInt` is converted to its string representation
 * - `Date` is converted to an ISO 8601 string
 * - `Uint8Array` is converted to a plain number array
 * - `Map` is converted to a plain object via `Object.fromEntries`
 * - `Set` is converted to an array
 *
 * Also validates that the value does not contain circular references,
 * functions, or symbols, throwing a `SerializationError` for invalid inputs.
 *
 * @param value - The value to serialize
 * @returns A JSON-safe version of the value, preserving the original type parameter
 * @throws SerializationError if the value is `undefined`, circular, or contains functions/symbols
 */
function serializeValue(value) {
    // Check for undefined
    if (value === undefined) {
        throw new SerializationError('Cannot produce undefined value');
    }
    // Handle primitives - these are fine as-is
    if (value === null || typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') {
        return value;
    }
    // Handle BigInt - convert to string representation
    if (typeof value === 'bigint') {
        return String(value);
    }
    // Handle Date - convert to ISO string
    if (value instanceof Date) {
        return value.toISOString();
    }
    // Handle Uint8Array - convert to array for JSON serialization
    if (value instanceof Uint8Array) {
        return Array.from(value);
    }
    // Handle Map - convert to object
    if (value instanceof Map) {
        return Object.fromEntries(value);
    }
    // Handle Set - convert to array
    if (value instanceof Set) {
        return Array.from(value);
    }
    // Handle arrays
    if (Array.isArray(value)) {
        // Check each element
        for (const item of value) {
            checkSerializable(item);
        }
        return value;
    }
    // Handle objects
    if (typeof value === 'object') {
        // Check for circular references by attempting JSON.stringify with BigInt handling
        try {
            JSON.stringify(value, (_, v) => typeof v === 'bigint' ? String(v) : v);
        }
        catch (error) {
            // Check for circular reference error using multiple detection strategies
            // This is more robust than just checking error.message string
            if (isCircularReferenceError(error)) {
                throw new SerializationError('Cannot produce value with circular reference');
            }
            throw error;
        }
        // Check for functions and symbols in object properties
        checkSerializable(value);
        // Recursively convert BigInt values in objects to strings
        return convertBigIntsToStrings(value);
    }
    throw new SerializationError(`Cannot serialize value of type ${typeof value}`);
}
/**
 * Recursively convert all `BigInt` values in a nested object or array to strings.
 *
 * Walks the entire value tree depth-first, replacing any `BigInt` leaf with
 * its `String()` representation. Primitives other than `BigInt` and `null`/
 * `undefined` pass through unchanged. This is necessary because `JSON.stringify`
 * throws on BigInt values by default.
 *
 * @param value - The value to process (object, array, primitive, or BigInt)
 * @returns A structurally identical copy with all BigInts replaced by strings
 */
function convertBigIntsToStrings(value) {
    if (value === null || value === undefined) {
        return value;
    }
    if (typeof value === 'bigint') {
        return String(value);
    }
    if (Array.isArray(value)) {
        return value.map(convertBigIntsToStrings);
    }
    if (typeof value === 'object') {
        const result = {};
        for (const key in value) {
            result[key] = convertBigIntsToStrings(value[key]);
        }
        return result;
    }
    return value;
}
/**
 * Recursively verify that a value contains only JSON-serializable types.
 *
 * Walks the value tree and throws a `SerializationError` if it encounters
 * a `function` or `symbol`, which cannot be represented in JSON or Parquet.
 * Primitives (`null`, `undefined`, `string`, `number`, `boolean`, `bigint`)
 * are considered valid leaves.
 *
 * @param value - The value to validate
 * @throws SerializationError if the value contains functions or symbols
 */
function checkSerializable(value) {
    if (value === null || value === undefined) {
        return;
    }
    if (typeof value === 'function') {
        throw new SerializationError('Cannot produce value containing functions');
    }
    if (typeof value === 'symbol') {
        throw new SerializationError('Cannot produce value containing symbols');
    }
    if (typeof value === 'object') {
        for (const key in value) {
            const prop = value[key];
            checkSerializable(prop);
        }
    }
}
/** Export the local storage class */
export default LocalStorage;
// ============================================================================
// Iceberg Catalog Integration (Optional)
// ============================================================================
/**
 * Re-export Iceberg catalog integration
 *
 * These exports are available when @dotdo/iceberg is installed.
 * Use `isIcebergAvailable()` to check if the module is available.
 */
export { createIcebergCatalog, isIcebergAvailable, createKafkaLakeTableSchema, createKafkaLakePartitionSpec, createKafkaLakeSortOrder, } from './iceberg-catalog.js';
//# sourceMappingURL=index.js.map