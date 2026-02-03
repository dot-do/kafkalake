/**
 * KafkaLake Query Client Module
 *
 * Handles find(), findOne(), count(), sql(), aggregate() and related functionality.
 */

import type {
  KafkaLakeMessage,
  KafkaLakeOptions,
  QueryFilter,
  FindOptions,
  AggregatePipelineStage,
  AggregateResult,
} from '../types.js'
import { DEFAULT_CONFIG } from '../config.js'
import {
  createPipeline,
  extractInitialMatch,
  type PipelineStage,
} from '../aggregation/index.js'
import {
  QueryError,
  createErrorFromResponse,
  wrapError,
} from '../errors.js'
import { toOffset, toTimestampNs } from '../types/branded-types.js'
import { encodeTopicForUrl } from '../validation.js'
import {
  fetchWithRetry,
  extractErrorMessage,
  getPartitionCircuitBreaker,
  getRemoteCircuitBreaker,
  type RetryConfig,
  type FetchFunction,
} from '../utils/retry.js'
import {
  VERSION_HEADER,
  API_VERSION,
} from '../api/index.js'

/**
 * Find messages from Cloudflare Workers (Durable Objects)
 *
 * Queries all partitions in parallel and merges results.
 * Results are sorted by timestamp for consistent global ordering.
 */
export async function* findFromCloud<T>(
  bindings: NonNullable<KafkaLakeOptions['bindings']>,
  topic: string,
  getPartitionCount: () => Promise<number>,
  filter?: QueryFilter,
  options?: FindOptions
): AsyncIterable<KafkaLakeMessage<T>> {
  const partitionCount = await getPartitionCount()
  // Use config default limit to prevent unbounded queries
  const limit = options?.limit ?? DEFAULT_CONFIG.query.defaultFindLimit
  const skip = options?.skip ?? 0

  // For single partition, use simple path
  if (partitionCount === 1) {
    yield* findFromSinglePartition<T>(bindings, topic, 0, filter, { limit, skip })
    return
  }

  // Multi-partition: query all partitions in parallel and merge
  // Collect all messages from all partitions, then sort/limit/skip
  const allMessages: KafkaLakeMessage<T>[] = []

  // Calculate per-partition limit: we need enough messages to satisfy skip + limit
  // but cap at maxFindLimit to prevent OOM
  const totalNeeded = skip + limit
  const perPartitionLimit = Math.min(totalNeeded, DEFAULT_CONFIG.query.maxFindLimit)

  // Create promises for all partitions
  const partitionPromises: Promise<KafkaLakeMessage<T>[]>[] = []
  for (let partition = 0; partition < partitionCount; partition++) {
    partitionPromises.push(
      fetchAllFromPartition<T>(bindings, topic, partition, filter, perPartitionLimit)
    )
  }

  // Wait for all partitions to complete
  const partitionResults = await Promise.all(partitionPromises)

  // Merge all results
  for (const messages of partitionResults) {
    allMessages.push(...messages)
  }

  // Sort by timestamp (global ordering across partitions)
  // This provides a consistent ordering when querying multiple partitions
  allMessages.sort((a, b) => {
    // Primary sort by timestamp
    if (a._ts < b._ts) return -1
    if (a._ts > b._ts) return 1
    // Secondary sort by partition (for deterministic ordering)
    if (a._partition < b._partition) return -1
    if (a._partition > b._partition) return 1
    // Tertiary sort by offset within partition
    if (a._offset < b._offset) return -1
    if (a._offset > b._offset) return 1
    return 0
  })

  // Apply skip and limit
  let skipped = 0
  let yielded = 0

  for (const msg of allMessages) {
    if (skipped < skip) {
      skipped++
      continue
    }

    if (yielded >= limit) {
      return
    }

    yield msg
    yielded++
  }
}

/**
 * Fetch all messages from a single partition (for multi-partition queries)
 *
 * Enforces a maximum message limit to prevent unbounded memory usage.
 * Uses maxFindLimit from config as the upper bound.
 */
async function fetchAllFromPartition<T>(
  bindings: NonNullable<KafkaLakeOptions['bindings']>,
  topic: string,
  partition: number,
  filter?: QueryFilter,
  maxMessages?: number
): Promise<KafkaLakeMessage<T>[]> {
  const partitionKey = `${topic}-${partition}`
  const circuitBreaker = getPartitionCircuitBreaker(partitionKey)
  const allMessages: KafkaLakeMessage<T>[] = []

  let offset = 0
  const pageSize = 100
  // Use provided maxMessages or fall back to config limit to prevent OOM
  const effectiveMaxMessages = maxMessages ?? DEFAULT_CONFIG.query.maxFindLimit

  // Paginate through messages from this partition with early termination
  while (allMessages.length < effectiveMaxMessages) {
    // Calculate remaining messages needed to avoid fetching more than necessary
    const remaining = effectiveMaxMessages - allMessages.length
    const currentPageSize = Math.min(pageSize, remaining)

    const messages = await circuitBreaker.execute(async () => {
      const partitionId = bindings.PARTITION.idFromName(partitionKey)
      const partitionStub = bindings.PARTITION.get(partitionId)

      const response = await partitionStub.fetch(
        new Request('http://partition/find', {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            [VERSION_HEADER]: API_VERSION,
          },
          body: JSON.stringify({
            filter,
            options: {
              limit: currentPageSize,
              skip: offset,
            },
          }),
        })
      )

      if (!response.ok) {
        const errorMessage = await extractErrorMessage(response)
        throw createErrorFromResponse(
          response,
          `Find from partition ${partitionKey} failed: ${errorMessage}`
        )
      }

      const result = await response.json() as { messages: KafkaLakeMessage<T>[] }
      return result.messages.map((msg) => ({
        ...msg,
        _offset: toOffset(BigInt(msg._offset)),
        _ts: toTimestampNs(BigInt(msg._ts)),
      }))
    })

    if (messages.length === 0) {
      break
    }

    allMessages.push(...messages)
    offset += messages.length

    // If we got fewer messages than requested, we've reached the end
    if (messages.length < currentPageSize) {
      break
    }
  }

  return allMessages
}

/**
 * Find messages from a single partition (simple case)
 */
async function* findFromSinglePartition<T>(
  bindings: NonNullable<KafkaLakeOptions['bindings']>,
  topic: string,
  partition: number,
  filter?: QueryFilter,
  options?: { limit: number; skip: number }
): AsyncIterable<KafkaLakeMessage<T>> {
  const partitionKey = `${topic}-${partition}`
  const circuitBreaker = getPartitionCircuitBreaker(partitionKey)

  // Use config default to prevent unbounded queries
  const limit = options?.limit ?? DEFAULT_CONFIG.query.defaultFindLimit
  const skip = options?.skip ?? 0
  let offset = 0
  let totalYielded = 0

  // Paginate through results
  while (true) {
    const messages = await circuitBreaker.execute(async () => {
      const partitionId = bindings.PARTITION.idFromName(partitionKey)
      const partitionStub = bindings.PARTITION.get(partitionId)

      const response = await partitionStub.fetch(
        new Request('http://partition/find', {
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
        })
      )

      if (!response.ok) {
        const errorMessage = await extractErrorMessage(response)
        throw createErrorFromResponse(
          response,
          `Find from partition ${partitionKey} failed: ${errorMessage}`
        )
      }

      const result = await response.json() as { messages: KafkaLakeMessage<T>[] }
      return result.messages.map((msg) => ({
        ...msg,
        _offset: toOffset(BigInt(msg._offset)),
        _ts: toTimestampNs(BigInt(msg._ts)),
      }))
    })

    if (messages.length === 0) {
      break
    }

    for (const msg of messages) {
      yield msg
      totalYielded++

      if (totalYielded >= limit) {
        return
      }
    }

    offset += messages.length

    // If we got fewer messages than requested, we've reached the end
    if (messages.length < Math.min(limit - totalYielded + messages.length, 100)) {
      break
    }
  }
}

/**
 * Find messages from remote API endpoint with circuit breaker
 */
export async function* findFromRemote<T>(
  endpoint: string,
  apiKey: string | undefined,
  retryConfig: Partial<RetryConfig>,
  topic: string,
  filter?: QueryFilter,
  options?: FindOptions,
  customFetch?: FetchFunction
): AsyncIterable<KafkaLakeMessage<T>> {
  const circuitBreaker = getRemoteCircuitBreaker(endpoint)
  const encodedTopic = encodeTopicForUrl(topic)
  // Use config default to prevent unbounded queries
  const limit = options?.limit ?? DEFAULT_CONFIG.query.defaultFindLimit
  const skip = options?.skip ?? 0
  let offset = 0
  let totalYielded = 0

  // Paginate through results
  while (true) {
    const pageLimit = Math.min(limit - totalYielded, 100) // Fetch in pages of 100
    const url = `${endpoint}/topics/${encodedTopic}/find`

    let messages: KafkaLakeMessage<T>[]
    try {
      messages = await circuitBreaker.execute(async () => {
        const response = await fetchWithRetry(
          url,
          {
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
          },
          retryConfig,
          customFetch
        )

        const result = await response.json() as { messages: KafkaLakeMessage<T>[] }
        return result.messages.map((msg) => ({
          ...msg,
          _offset: toOffset(BigInt(msg._offset)),
          _ts: toTimestampNs(BigInt(msg._ts)),
        }))
      })
    } catch (error) {
      throw wrapError(error, QueryError, 'Find query failed')
    }

    if (messages.length === 0) {
      break
    }

    for (const msg of messages) {
      yield msg
      totalYielded++

      if (totalYielded >= limit) {
        return
      }
    }

    offset += messages.length

    // If we got fewer messages than requested, we've reached the end
    if (messages.length < pageLimit) {
      break
    }
  }
}

/**
 * Execute SQL query in cloud mode using PartitionDO
 *
 * Parses the query to extract the topic name, then routes to the appropriate
 * partition(s) for execution. Currently supports single-partition queries.
 */
export async function sqlFromCloud<T>(
  bindings: NonNullable<KafkaLakeOptions['bindings']>,
  query: string
): Promise<T[]> {
  // Parse the query to extract the topic name from "FROM topic_name"
  const trimmedQuery = query.trim()
  const fromMatch = trimmedQuery.match(/\bFROM\s+["'`]?(\w+)["'`]?/i)
  if (!fromMatch) {
    throw new QueryError('Could not parse topic name from SQL query')
  }

  const topic = fromMatch[1]

  // For now, route to partition 0 (single partition support)
  // Future: support multi-partition queries with aggregation
  const partition = 0
  const partitionKey = `${topic}-${partition}`
  const circuitBreaker = getPartitionCircuitBreaker(partitionKey)

  return circuitBreaker.execute(async () => {
    const partitionId = bindings.PARTITION.idFromName(partitionKey)
    const partitionStub = bindings.PARTITION.get(partitionId)

    const response = await partitionStub.fetch(
      new Request('http://partition/query', {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          [VERSION_HEADER]: API_VERSION,
        },
        body: JSON.stringify({ query }),
      })
    )

    if (!response.ok) {
      const errorMessage = await extractErrorMessage(response)
      throw createErrorFromResponse(
        response,
        `SQL query to partition ${partitionKey} failed: ${errorMessage}`
      )
    }

    const result = await response.json() as { rows: T[] }

    // Convert BigInt-like values
    return result.rows.map((row) => {
      if (typeof row === 'object' && row !== null) {
        const converted: Record<string, unknown> = {}
        for (const [key, value] of Object.entries(row as Record<string, unknown>)) {
          if (typeof value === 'number' && Number.isInteger(value)) {
            // Keep as number for small integers, they'll be converted later if needed
            converted[key] = value
          } else {
            converted[key] = value
          }
        }
        return converted as T
      }
      return row
    })
  })
}

/**
 * Execute SQL query on remote endpoint
 */
export async function sqlFromRemote<T>(
  endpoint: string,
  apiKey: string | undefined,
  retryConfig: Partial<RetryConfig>,
  query: string,
  customFetch?: FetchFunction
): Promise<T[]> {
  const circuitBreaker = getRemoteCircuitBreaker(endpoint)
  const url = `${endpoint}/sql`

  return circuitBreaker.execute(async () => {
    try {
      const response = await fetchWithRetry(
        url,
        {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            [VERSION_HEADER]: API_VERSION,
            ...(apiKey && { Authorization: `Bearer ${apiKey}` }),
          },
          body: JSON.stringify({ query }),
        },
        retryConfig,
        customFetch
      )

      const result = await response.json() as { rows: T[] }
      return result.rows
    } catch (error) {
      throw wrapError(error, QueryError, 'SQL query failed')
    }
  })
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
export async function executeAggregate<T = AggregateResult>(
  topic: string,
  pipeline: AggregatePipelineStage[],
  find: (topic: string, filter?: QueryFilter) => AsyncIterable<KafkaLakeMessage<unknown>>
): Promise<T[]> {
  // Extract initial $match for optimization (predicate pushdown)
  const { match, remainingPipeline } = extractInitialMatch(pipeline as PipelineStage[])

  // Create message fetcher that uses find() with optional filter
  const messageFetcher = () => find(topic, match)

  // Create and execute pipeline
  const aggregationPipeline = createPipeline(
    remainingPipeline,
    messageFetcher
  )

  return aggregationPipeline.toArray() as Promise<T[]>
}
