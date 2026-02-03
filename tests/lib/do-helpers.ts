/**
 * Durable Object stub helpers for KafkaLake integration tests.
 *
 * Provides shared helpers to get partition/consumer group DO stubs and
 * interact with them via HTTP, eliminating duplication across test files.
 *
 * These helpers require the `cloudflare:test` env to be available, which
 * means they only work in vitest-pool-workers integration tests.
 */

import { env } from 'cloudflare:test'

// ============================================================================
// Test ID Helpers (Workers-compatible, no Node.js imports)
// ============================================================================

/**
 * Generates a short unique ID for test isolation.
 *
 * Workers-compatible alternative to the version in test-utils.ts (which
 * pulls in Node.js modules that are unavailable in the Workers runtime).
 *
 * @returns An 8-character hex string
 */
export function uniqueTestId(): string {
  return crypto.randomUUID().replace(/-/g, '').slice(0, 8)
}

// ============================================================================
// Stub Access Helpers
// ============================================================================

/**
 * Gets a PartitionDO stub for the given topic and partition.
 *
 * Uses the naming convention `{topic}-{partition}` for the DO ID.
 *
 * @param topic - Topic name
 * @param partition - Partition number
 * @returns A DurableObjectStub for the partition
 *
 * @example
 * ```typescript
 * const stub = getPartitionStub('events', 0)
 * ```
 */
export function getPartitionStub(topic: string, partition: number): DurableObjectStub {
  const id = env.PARTITION.idFromName(`${topic}-${partition}`)
  return env.PARTITION.get(id)
}

/**
 * Gets a ConsumerGroupDO stub for the given group ID.
 *
 * @param groupId - Consumer group identifier
 * @returns A DurableObjectStub for the consumer group
 *
 * @example
 * ```typescript
 * const stub = getConsumerGroupStub('my-consumer-group')
 * ```
 */
export function getConsumerGroupStub(groupId: string): DurableObjectStub {
  const id = env.CONSUMER_GROUP.idFromName(groupId)
  return env.CONSUMER_GROUP.get(id)
}

// ============================================================================
// HTTP Interaction Helpers
// ============================================================================

/**
 * Produces messages to a partition DO via HTTP.
 *
 * @param stub - The PartitionDO stub
 * @param topic - Topic name
 * @param partition - Partition number
 * @param messages - Array of messages to produce
 * @returns The produce response with assigned offsets
 *
 * @example
 * ```typescript
 * const stub = getPartitionStub('events', 0)
 * const result = await produceViaHttp(stub, 'events', 0, [
 *   { key: 'user-1', value: { action: 'click' } },
 *   { value: { action: 'view' } },
 * ])
 * // result.offsets = [0, 1]
 * ```
 */
export async function produceViaHttp(
  stub: DurableObjectStub,
  topic: string,
  partition: number,
  messages: Array<{ key?: string; value: unknown }>
): Promise<{ offsets: number[] }> {
  const response = await stub.fetch(
    new Request('http://partition/produce', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ topic, partition, messages }),
    })
  )
  return response.json() as Promise<{ offsets: number[] }>
}

/**
 * Reads messages from a partition DO via HTTP.
 *
 * @param stub - The PartitionDO stub
 * @param startOffset - Offset to start reading from
 * @param maxMessages - Maximum number of messages to return
 * @returns The read response with messages
 *
 * @example
 * ```typescript
 * const stub = getPartitionStub('events', 0)
 * const { messages } = await readViaHttp(stub, 0, 10)
 * ```
 */
export async function readViaHttp(
  stub: DurableObjectStub,
  startOffset: bigint | number,
  maxMessages: number
): Promise<{
  messages: Array<{
    _offset: number
    _ts: number
    _partition: number
    _key?: string
    _value: unknown
  }>
}> {
  const response = await stub.fetch(
    new Request(
      `http://partition/read?startOffset=${startOffset}&maxMessages=${maxMessages}`,
      { method: 'GET' }
    )
  )
  return response.json() as Promise<{
    messages: Array<{
      _offset: number
      _ts: number
      _partition: number
      _key?: string
      _value: unknown
    }>
  }>
}

/**
 * Gets metadata from a partition DO via HTTP.
 *
 * @param stub - The PartitionDO stub
 * @returns The partition metadata
 *
 * @example
 * ```typescript
 * const stub = getPartitionStub('events', 0)
 * const meta = await getPartitionMetadata(stub)
 * console.log(meta.highWatermark, meta.lowWatermark)
 * ```
 */
export async function getPartitionMetadata(stub: DurableObjectStub): Promise<{
  topic: string
  partition: number
  highWatermark: number
  lowWatermark: number
  bufferSize: number
}> {
  const response = await stub.fetch(
    new Request('http://partition/metadata', { method: 'GET' })
  )
  return response.json() as Promise<{
    topic: string
    partition: number
    highWatermark: number
    lowWatermark: number
    bufferSize: number
  }>
}

/**
 * Flushes buffered messages in a partition DO to R2 via HTTP.
 *
 * @param stub - The PartitionDO stub
 * @returns The flush response
 *
 * @example
 * ```typescript
 * const stub = getPartitionStub('events', 0)
 * const result = await flushViaHttp(stub)
 * expect(result.success).toBe(true)
 * ```
 */
export async function flushViaHttp(stub: DurableObjectStub): Promise<{ success: boolean }> {
  const response = await stub.fetch(
    new Request('http://partition/flush', { method: 'POST' })
  )
  return response.json() as Promise<{ success: boolean }>
}

/**
 * Finds messages in a partition DO using MongoDB-style filters via HTTP.
 *
 * @param stub - The PartitionDO stub
 * @param filter - Optional MongoDB-style query filter
 * @param options - Optional limit and skip parameters
 * @returns The find response with matching messages
 *
 * @example
 * ```typescript
 * const stub = getPartitionStub('events', 0)
 * const { messages } = await findViaHttp(stub, { type: 'click' }, { limit: 10 })
 * ```
 */
export async function findViaHttp(
  stub: DurableObjectStub,
  filter?: Record<string, unknown>,
  options?: { limit?: number; skip?: number }
): Promise<{
  messages: Array<{
    _offset: number
    _ts: number
    _partition: number
    _key?: string
    _value: unknown
  }>
}> {
  const response = await stub.fetch(
    new Request('http://partition/find', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ filter, options }),
    })
  )
  return response.json() as Promise<{
    messages: Array<{
      _offset: number
      _ts: number
      _partition: number
      _key?: string
      _value: unknown
    }>
  }>
}

/**
 * Sets up a partition with a given number of messages for testing.
 *
 * Convenience helper that creates a partition stub, produces messages, and
 * returns the stub for further operations.
 *
 * @param topic - Topic name
 * @param partition - Partition number
 * @param messageCount - Number of messages to produce
 * @returns The PartitionDO stub with messages already produced
 *
 * @example
 * ```typescript
 * const stub = await setupPartitionWithMessages('events', 0, 100)
 * const { messages } = await readViaHttp(stub, 50, 10)
 * ```
 */
export async function setupPartitionWithMessages(
  topic: string,
  partition: number,
  messageCount: number
): Promise<DurableObjectStub> {
  const stub = getPartitionStub(topic, partition)
  const messages = Array.from({ length: messageCount }, (_, i) => ({
    value: { index: i, data: `message-${i}` },
  }))
  await produceViaHttp(stub, topic, partition, messages)
  return stub
}
