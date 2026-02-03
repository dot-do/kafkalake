/**
 * KafkaLake Query Client Module
 *
 * Handles find(), findOne(), count(), sql(), aggregate() and related functionality.
 */
import { createPipeline, extractInitialMatch, } from '../aggregation/index.js';
import { QueryError, createErrorFromResponse, wrapError, } from '../errors.js';
import { toOffset, toTimestampNs } from '../types/branded-types.js';
import { encodeTopicForUrl } from '../validation.js';
import { fetchWithRetry, extractErrorMessage, getPartitionCircuitBreaker, getRemoteCircuitBreaker, } from '../utils/retry.js';
import { VERSION_HEADER, API_VERSION, } from '../api/index.js';
/**
 * Find messages from Cloudflare Workers (Durable Objects)
 *
 * Queries all partitions in parallel and merges results.
 * Results are sorted by timestamp for consistent global ordering.
 */
export async function* findFromCloud(bindings, topic, getPartitionCount, filter, options) {
    const partitionCount = await getPartitionCount();
    const limit = options?.limit ?? 100;
    const skip = options?.skip ?? 0;
    // For single partition, use simple path
    if (partitionCount === 1) {
        yield* findFromSinglePartition(bindings, topic, 0, filter, { limit, skip });
        return;
    }
    // Multi-partition: query all partitions in parallel and merge
    // Collect all messages from all partitions, then sort/limit/skip
    const allMessages = [];
    // Create promises for all partitions
    const partitionPromises = [];
    for (let partition = 0; partition < partitionCount; partition++) {
        partitionPromises.push(fetchAllFromPartition(bindings, topic, partition, filter));
    }
    // Wait for all partitions to complete
    const partitionResults = await Promise.all(partitionPromises);
    // Merge all results
    for (const messages of partitionResults) {
        allMessages.push(...messages);
    }
    // Sort by timestamp (global ordering across partitions)
    // This provides a consistent ordering when querying multiple partitions
    allMessages.sort((a, b) => {
        // Primary sort by timestamp
        if (a._ts < b._ts)
            return -1;
        if (a._ts > b._ts)
            return 1;
        // Secondary sort by partition (for deterministic ordering)
        if (a._partition < b._partition)
            return -1;
        if (a._partition > b._partition)
            return 1;
        // Tertiary sort by offset within partition
        if (a._offset < b._offset)
            return -1;
        if (a._offset > b._offset)
            return 1;
        return 0;
    });
    // Apply skip and limit
    let skipped = 0;
    let yielded = 0;
    for (const msg of allMessages) {
        if (skipped < skip) {
            skipped++;
            continue;
        }
        if (yielded >= limit) {
            return;
        }
        yield msg;
        yielded++;
    }
}
/**
 * Fetch all messages from a single partition (for multi-partition queries)
 */
async function fetchAllFromPartition(bindings, topic, partition, filter) {
    const partitionKey = `${topic}-${partition}`;
    const circuitBreaker = getPartitionCircuitBreaker(partitionKey);
    const allMessages = [];
    let offset = 0;
    const pageSize = 100;
    // Paginate through all messages from this partition
    while (true) {
        const messages = await circuitBreaker.execute(async () => {
            const partitionId = bindings.PARTITION.idFromName(partitionKey);
            const partitionStub = bindings.PARTITION.get(partitionId);
            const response = await partitionStub.fetch(new Request('http://partition/find', {
                method: 'POST',
                headers: {
                    'Content-Type': 'application/json',
                    [VERSION_HEADER]: API_VERSION,
                },
                body: JSON.stringify({
                    filter,
                    options: {
                        limit: pageSize,
                        skip: offset,
                    },
                }),
            }));
            if (!response.ok) {
                const errorMessage = await extractErrorMessage(response);
                throw createErrorFromResponse(response, `Find from partition ${partitionKey} failed: ${errorMessage}`);
            }
            const result = await response.json();
            return result.messages.map((msg) => ({
                ...msg,
                _offset: toOffset(BigInt(msg._offset)),
                _ts: toTimestampNs(BigInt(msg._ts)),
            }));
        });
        if (messages.length === 0) {
            break;
        }
        allMessages.push(...messages);
        offset += messages.length;
        // If we got fewer messages than requested, we've reached the end
        if (messages.length < pageSize) {
            break;
        }
    }
    return allMessages;
}
/**
 * Find messages from a single partition (simple case)
 */
async function* findFromSinglePartition(bindings, topic, partition, filter, options) {
    const partitionKey = `${topic}-${partition}`;
    const circuitBreaker = getPartitionCircuitBreaker(partitionKey);
    const limit = options?.limit ?? 100;
    const skip = options?.skip ?? 0;
    let offset = 0;
    let totalYielded = 0;
    // Paginate through results
    while (true) {
        const messages = await circuitBreaker.execute(async () => {
            const partitionId = bindings.PARTITION.idFromName(partitionKey);
            const partitionStub = bindings.PARTITION.get(partitionId);
            const response = await partitionStub.fetch(new Request('http://partition/find', {
                method: 'POST',
                headers: {
                    'Content-Type': 'application/json',
                    [VERSION_HEADER]: API_VERSION,
                },
                body: JSON.stringify({
                    filter,
                    options: {
                        limit: Math.min(limit - totalYielded, 100), // Fetch in pages of 100
                        skip: skip + offset,
                    },
                }),
            }));
            if (!response.ok) {
                const errorMessage = await extractErrorMessage(response);
                throw createErrorFromResponse(response, `Find from partition ${partitionKey} failed: ${errorMessage}`);
            }
            const result = await response.json();
            return result.messages.map((msg) => ({
                ...msg,
                _offset: toOffset(BigInt(msg._offset)),
                _ts: toTimestampNs(BigInt(msg._ts)),
            }));
        });
        if (messages.length === 0) {
            break;
        }
        for (const msg of messages) {
            yield msg;
            totalYielded++;
            if (totalYielded >= limit) {
                return;
            }
        }
        offset += messages.length;
        // If we got fewer messages than requested, we've reached the end
        if (messages.length < Math.min(limit - totalYielded + messages.length, 100)) {
            break;
        }
    }
}
/**
 * Find messages from remote API endpoint with circuit breaker
 */
export async function* findFromRemote(endpoint, apiKey, retryConfig, topic, filter, options, customFetch) {
    const circuitBreaker = getRemoteCircuitBreaker(endpoint);
    const encodedTopic = encodeTopicForUrl(topic);
    const limit = options?.limit ?? 100;
    const skip = options?.skip ?? 0;
    let offset = 0;
    let totalYielded = 0;
    // Paginate through results
    while (true) {
        const pageLimit = Math.min(limit - totalYielded, 100); // Fetch in pages of 100
        const url = `${endpoint}/topics/${encodedTopic}/find`;
        let messages;
        try {
            messages = await circuitBreaker.execute(async () => {
                const response = await fetchWithRetry(url, {
                    method: 'POST',
                    headers: {
                        'Content-Type': 'application/json',
                        [VERSION_HEADER]: API_VERSION,
                        ...(apiKey && { Authorization: `Bearer ${apiKey}` }),
                    },
                    body: JSON.stringify({
                        filter,
                        options: {
                            limit: pageLimit,
                            skip: skip + offset,
                        },
                    }),
                }, retryConfig, customFetch);
                const result = await response.json();
                return result.messages.map((msg) => ({
                    ...msg,
                    _offset: toOffset(BigInt(msg._offset)),
                    _ts: toTimestampNs(BigInt(msg._ts)),
                }));
            });
        }
        catch (error) {
            throw wrapError(error, QueryError, 'Find query failed');
        }
        if (messages.length === 0) {
            break;
        }
        for (const msg of messages) {
            yield msg;
            totalYielded++;
            if (totalYielded >= limit) {
                return;
            }
        }
        offset += messages.length;
        // If we got fewer messages than requested, we've reached the end
        if (messages.length < pageLimit) {
            break;
        }
    }
}
/**
 * Execute SQL query in cloud mode using PartitionDO
 *
 * Parses the query to extract the topic name, then routes to the appropriate
 * partition(s) for execution. Currently supports single-partition queries.
 */
export async function sqlFromCloud(bindings, query) {
    // Parse the query to extract the topic name from "FROM topic_name"
    const trimmedQuery = query.trim();
    const fromMatch = trimmedQuery.match(/\bFROM\s+["'`]?(\w+)["'`]?/i);
    if (!fromMatch) {
        throw new QueryError('Could not parse topic name from SQL query');
    }
    const topic = fromMatch[1];
    // For now, route to partition 0 (single partition support)
    // Future: support multi-partition queries with aggregation
    const partition = 0;
    const partitionKey = `${topic}-${partition}`;
    const circuitBreaker = getPartitionCircuitBreaker(partitionKey);
    return circuitBreaker.execute(async () => {
        const partitionId = bindings.PARTITION.idFromName(partitionKey);
        const partitionStub = bindings.PARTITION.get(partitionId);
        const response = await partitionStub.fetch(new Request('http://partition/query', {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json',
                [VERSION_HEADER]: API_VERSION,
            },
            body: JSON.stringify({ query }),
        }));
        if (!response.ok) {
            const errorMessage = await extractErrorMessage(response);
            throw createErrorFromResponse(response, `SQL query to partition ${partitionKey} failed: ${errorMessage}`);
        }
        const result = await response.json();
        // Convert BigInt-like values
        return result.rows.map((row) => {
            if (typeof row === 'object' && row !== null) {
                const converted = {};
                for (const [key, value] of Object.entries(row)) {
                    if (typeof value === 'number' && Number.isInteger(value)) {
                        // Keep as number for small integers, they'll be converted later if needed
                        converted[key] = value;
                    }
                    else {
                        converted[key] = value;
                    }
                }
                return converted;
            }
            return row;
        });
    });
}
/**
 * Execute SQL query on remote endpoint
 */
export async function sqlFromRemote(endpoint, apiKey, retryConfig, query, customFetch) {
    const circuitBreaker = getRemoteCircuitBreaker(endpoint);
    const url = `${endpoint}/sql`;
    return circuitBreaker.execute(async () => {
        try {
            const response = await fetchWithRetry(url, {
                method: 'POST',
                headers: {
                    'Content-Type': 'application/json',
                    [VERSION_HEADER]: API_VERSION,
                    ...(apiKey && { Authorization: `Bearer ${apiKey}` }),
                },
                body: JSON.stringify({ query }),
            }, retryConfig, customFetch);
            const result = await response.json();
            return result.rows;
        }
        catch (error) {
            throw wrapError(error, QueryError, 'SQL query failed');
        }
    });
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
export async function executeAggregate(topic, pipeline, find) {
    // Extract initial $match for optimization (predicate pushdown)
    const { match, remainingPipeline } = extractInitialMatch(pipeline);
    // Create message fetcher that uses find() with optional filter
    const messageFetcher = () => find(topic, match);
    // Create and execute pipeline
    const aggregationPipeline = createPipeline(remainingPipeline, messageFetcher);
    return aggregationPipeline.toArray();
}
//# sourceMappingURL=query-client.js.map