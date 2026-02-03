/**
 * KafkaLake Streaming Client Module
 *
 * Handles stream(), tail(), SSE streaming, and related functionality.
 */

import type {
  KafkaLakeMessage,
  QueryFilter,
  StreamOptions,
  FindOptions,
} from '../types.js'
import {
  StreamingError,
  SSEParseError,
  SSEMessageTooLargeError,
} from '../errors.js'
import { encodeTopicForUrl, DEFAULT_LIMITS } from '../validation.js'
import { DEFAULT_CONFIG } from '../config.js'
import {
  fetchWithRetry,
  type RetryConfig,
} from '../utils/retry.js'
import {
  VERSION_HEADER,
  API_VERSION,
} from '../api/index.js'

/**
 * Maximum size for SSE messages in bytes (1MB by default, matching MAX_MESSAGE_SIZE)
 * Messages larger than this will throw SSEMessageTooLargeError to prevent memory exhaustion
 */
export const MAX_SSE_MESSAGE_SIZE = DEFAULT_LIMITS.MAX_MESSAGE_SIZE

/**
 * Parse an SSE message data string into a KafkaLakeMessage
 *
 * Validates message size before parsing to prevent memory exhaustion attacks
 * from malicious servers sending huge JSON objects through SSE.
 *
 * @throws SSEMessageTooLargeError if message exceeds MAX_SSE_MESSAGE_SIZE
 */
export function parseSSEMessage<T>(data: string): KafkaLakeMessage<T> {
  // Check message size BEFORE parsing to prevent memory exhaustion
  const dataSize = data.length
  if (dataSize > MAX_SSE_MESSAGE_SIZE) {
    throw new SSEMessageTooLargeError(
      `SSE message size ${dataSize} bytes exceeds maximum allowed size of ${MAX_SSE_MESSAGE_SIZE} bytes`,
      {
        size: dataSize,
        maxSize: MAX_SSE_MESSAGE_SIZE,
      }
    )
  }

  // Parse JSON, handling BigInt values
  const parsed = JSON.parse(data, (key, value) => {
    // Convert numeric strings that look like BigInts back to BigInt
    if (typeof value === 'number' && (key === '_offset' || key === '_ts')) {
      return BigInt(value)
    }
    return value
  }) as KafkaLakeMessage<T>

  return parsed
}

/**
 * Stream messages from an SSE endpoint
 *
 * Implements proper error handling to prevent silent data loss:
 * - Calls onSSEError callback for parse failures
 * - Tracks error count and throws SSEParseError after threshold
 * - Supports error count reset after consecutive successes
 * - Configurable connection timeout with AbortController
 * - Automatic reconnection with exponential backoff on connection drops
 */
export async function* streamFromSSE<T>(
  endpoint: string,
  apiKey: string | undefined,
  topic: string,
  startOffset: bigint,
  filter?: QueryFilter,
  options?: StreamOptions
): AsyncIterable<KafkaLakeMessage<T>> {
  const encodedTopic = encodeTopicForUrl(topic)
  const baseUrl = `${endpoint}/topics/${encodedTopic}/stream`
  const filterParam = filter ? `&filter=${encodeURIComponent(JSON.stringify(filter))}` : ''

  // SSE error handling configuration
  const onSSEError = options?.onSSEError
  const maxParseErrors = options?.maxParseErrors ?? DEFAULT_CONFIG.streaming.defaultMaxParseErrors
  const resetErrorCountAfter = options?.resetErrorCountAfter
  const errorResetIntervalMs = options?.errorResetIntervalMs

  // Connection timeout and reconnection configuration
  const connectionTimeoutMs = options?.connectionTimeoutMs ?? DEFAULT_CONFIG.streaming.connectionTimeoutMs
  const maxReconnectAttempts = options?.maxReconnectAttempts ?? DEFAULT_CONFIG.streaming.maxReconnectAttempts
  const onReconnect = options?.onReconnect

  let parseErrorCount = 0
  let consecutiveSuccesses = 0
  let lastErrorTime: number | undefined
  let currentOffset = startOffset
  let reconnectAttempt = 0

  while (true) {
    const url = `${baseUrl}?offset=${currentOffset}${filterParam}`

    // Create AbortController for connection timeout
    const controller = new AbortController()
    const timeoutId = setTimeout(() => controller.abort(), connectionTimeoutMs)

    let response: Response
    try {
      // Use fetch to create an SSE connection with timeout
      response = await fetch(url, {
        headers: {
          Accept: 'text/event-stream',
          [VERSION_HEADER]: API_VERSION,
          ...(apiKey && { Authorization: `Bearer ${apiKey}` }),
        },
        signal: controller.signal,
      })
      clearTimeout(timeoutId)

      // Reset reconnect attempts on successful connection
      reconnectAttempt = 0
    } catch (error) {
      clearTimeout(timeoutId)

      // Handle timeout/abort errors
      if (error instanceof Error && error.name === 'AbortError') {
        const timeoutError = new StreamingError(
          `SSE connection timed out after ${connectionTimeoutMs}ms`,
          { cause: error }
        )

        // Attempt reconnection if within limits
        if (reconnectAttempt < maxReconnectAttempts) {
          reconnectAttempt++
          if (onReconnect) {
            onReconnect(reconnectAttempt, maxReconnectAttempts, timeoutError)
          }
          // Exponential backoff with jitter
          const delay = Math.min(
            DEFAULT_CONFIG.streaming.reconnectBaseDelayMs * Math.pow(2, reconnectAttempt - 1),
            DEFAULT_CONFIG.streaming.reconnectMaxDelayMs
          )
          const jitteredDelay = delay * (0.5 + Math.random() * 0.5)
          await new Promise((resolve) => setTimeout(resolve, jitteredDelay))
          continue // Retry connection
        }
        throw timeoutError
      }

      // Handle other fetch errors (network issues, etc.)
      if (reconnectAttempt < maxReconnectAttempts) {
        reconnectAttempt++
        const fetchError = error instanceof Error ? error : new Error(String(error))
        if (onReconnect) {
          onReconnect(reconnectAttempt, maxReconnectAttempts, fetchError)
        }
        // Exponential backoff with jitter
        const delay = Math.min(
          DEFAULT_CONFIG.streaming.reconnectBaseDelayMs * Math.pow(2, reconnectAttempt - 1),
          DEFAULT_CONFIG.streaming.reconnectMaxDelayMs
        )
        const jitteredDelay = delay * (0.5 + Math.random() * 0.5)
        await new Promise((resolve) => setTimeout(resolve, jitteredDelay))
        continue // Retry connection
      }

      throw error
    }

    if (!response.ok) {
      throw new StreamingError(`SSE connection failed: ${response.status} ${response.statusText}`)
    }

    if (!response.body) {
      throw new StreamingError('SSE response has no body')
    }

    // Parse SSE stream
    const reader = response.body.getReader()
    const decoder = new TextDecoder()
    let buffer = ''
    let connectionDropped = false

    try {
      while (true) {
        const { done, value } = await reader.read()
        if (done) {
          // Stream ended - might be intentional close or connection drop
          connectionDropped = true
          break
        }

        buffer += decoder.decode(value, { stream: true })

        // Process complete SSE messages
        const lines = buffer.split('\n')
        buffer = lines.pop() ?? '' // Keep incomplete line in buffer

        for (const line of lines) {
          if (line.startsWith('data: ')) {
            const data = line.slice(6) // Remove 'data: ' prefix
            if (data.trim()) {
              try {
                const msg = parseSSEMessage<T>(data)
                if (msg) {
                  yield msg
                  // Track current offset for reconnection
                  currentOffset = msg._offset + 1n
                  // Track consecutive successes for error count reset
                  consecutiveSuccesses++
                  if (resetErrorCountAfter && consecutiveSuccesses >= resetErrorCountAfter) {
                    parseErrorCount = 0
                    consecutiveSuccesses = 0
                  }
                }
              } catch (error) {
                // SSEMessageTooLargeError is a security-critical error that should be
                // re-thrown immediately - don't count it as a regular parse error
                if (error instanceof SSEMessageTooLargeError) {
                  throw error
                }

                // Reset consecutive successes on error
                consecutiveSuccesses = 0

                // Time-based error count reset: if sufficient time has passed since
                // the last error, reset the count to 1 instead of incrementing
                const now = Date.now()
                if (
                  errorResetIntervalMs &&
                  lastErrorTime !== undefined &&
                  now - lastErrorTime >= errorResetIntervalMs
                ) {
                  parseErrorCount = 1
                } else {
                  parseErrorCount++
                }
                lastErrorTime = now

                // Create SSEParseError for tracking
                const parseError = new SSEParseError(
                  `Failed to parse SSE message: ${error instanceof Error ? error.message : String(error)}`,
                  {
                    rawData: data,
                    errorCount: parseErrorCount,
                    maxErrors: maxParseErrors,
                    ...(error instanceof Error && { cause: error }),
                  }
                )

                // Call error callback if provided
                if (onSSEError) {
                  onSSEError(parseError, data)
                }

                // Check if error threshold exceeded
                if (parseErrorCount >= maxParseErrors) {
                  throw new SSEParseError(
                    `SSE parse error threshold exceeded: ${parseErrorCount} errors (max: ${maxParseErrors})`,
                    {
                      rawData: data,
                      errorCount: parseErrorCount,
                      maxErrors: maxParseErrors,
                      ...(error instanceof Error && { cause: error }),
                    }
                  )
                }
              }
            }
          }
        }
      }
    } catch (error) {
      reader.releaseLock()

      // Handle read errors (connection issues during streaming)
      if (reconnectAttempt < maxReconnectAttempts) {
        reconnectAttempt++
        const readError = error instanceof Error ? error : new Error(String(error))
        if (onReconnect) {
          onReconnect(reconnectAttempt, maxReconnectAttempts, readError)
        }
        // Exponential backoff with jitter
        const delay = Math.min(
          DEFAULT_CONFIG.streaming.reconnectBaseDelayMs * Math.pow(2, reconnectAttempt - 1),
          DEFAULT_CONFIG.streaming.reconnectMaxDelayMs
        )
        const jitteredDelay = delay * (0.5 + Math.random() * 0.5)
        await new Promise((resolve) => setTimeout(resolve, jitteredDelay))
        continue // Retry connection from current offset
      }

      throw error
    } finally {
      reader.releaseLock()
    }

    // If connection dropped, attempt reconnection
    if (connectionDropped && reconnectAttempt < maxReconnectAttempts) {
      reconnectAttempt++
      const dropError = new StreamingError('SSE connection dropped unexpectedly')
      if (onReconnect) {
        onReconnect(reconnectAttempt, maxReconnectAttempts, dropError)
      }
      // Exponential backoff with jitter
      const delay = Math.min(
        DEFAULT_CONFIG.streaming.reconnectBaseDelayMs * Math.pow(2, reconnectAttempt - 1),
        DEFAULT_CONFIG.streaming.reconnectMaxDelayMs
      )
      const jitteredDelay = delay * (0.5 + Math.random() * 0.5)
      await new Promise((resolve) => setTimeout(resolve, jitteredDelay))
      continue // Retry connection from current offset
    }

    // Clean exit (server intentionally closed or max reconnect attempts exceeded)
    break
  }
}

/**
 * Stream messages in local mode using polling
 *
 * Note: Local mode filtering on _offset is done manually since the
 * local storage filter only applies to _value fields.
 */
export async function* streamLocal<T>(
  find: (topic: string, filter?: QueryFilter, options?: FindOptions) => AsyncIterable<KafkaLakeMessage<T>>,
  topic: string,
  startOffset: bigint,
  filter?: QueryFilter,
  follow = true
): AsyncIterable<KafkaLakeMessage<T>> {
  let currentOffset = startOffset

  // First pass: yield all existing messages from startOffset
  for await (const msg of find(topic, filter)) {
    if (msg._offset >= currentOffset) {
      yield msg
      currentOffset = msg._offset + 1n
    }
  }

  // If not following, we're done after yielding existing messages
  if (!follow) {
    return
  }

  // Follow mode: poll for new messages
  while (true) {
    let hasNewMessages = false

    for await (const msg of find(topic, filter)) {
      if (msg._offset >= currentOffset) {
        yield msg
        currentOffset = msg._offset + 1n
        hasNewMessages = true
      }
    }

    if (!hasNewMessages) {
      await new Promise((resolve) => setTimeout(resolve, DEFAULT_CONFIG.streaming.localPollIntervalMs))
    }
  }
}

/**
 * Tail a topic (like tail -f)
 *
 * When follow mode is enabled and a remote endpoint is available,
 * this will use SSE streaming for efficient real-time delivery.
 */
export async function* tail<T>(
  find: (topic: string, filter?: QueryFilter, options?: FindOptions) => AsyncIterable<KafkaLakeMessage<T>>,
  streamFromSSEFn: (
    topic: string,
    startOffset: bigint,
    filter?: QueryFilter,
    options?: StreamOptions
  ) => AsyncIterable<KafkaLakeMessage<T>>,
  hasRemoteEndpoint: boolean,
  topic: string,
  options?: { follow?: boolean }
): AsyncIterable<KafkaLakeMessage<T>> {
  const follow = options?.follow ?? false

  // First, yield existing messages
  let lastOffset = 0n
  for await (const msg of find(topic)) {
    yield msg
    lastOffset = msg._offset
  }

  // If follow mode, use SSE streaming when available
  if (follow) {
    // For remote endpoints, use SSE for real-time streaming
    if (hasRemoteEndpoint) {
      // Stream new messages via SSE starting from the last seen offset
      yield* streamFromSSEFn(topic, lastOffset + 1n)
      return
    }

    // For local/cloud mode, fall back to polling
    while (true) {
      const filter: QueryFilter = { _offset: { $gt: lastOffset } }
      for await (const msg of find(topic, filter)) {
        yield msg
        lastOffset = msg._offset
      }
      await new Promise((resolve) => setTimeout(resolve, DEFAULT_CONFIG.streaming.cloudPollIntervalMs))
    }
  }
}

/**
 * Stream messages in real-time using SSE (Server-Sent Events)
 *
 * This provides efficient real-time message delivery when connected
 * to a remote KafkaLake server that supports SSE streaming.
 * Falls back to polling for local/cloud modes without SSE support.
 */
export async function* stream<T>(
  find: (topic: string, filter?: QueryFilter, options?: FindOptions) => AsyncIterable<KafkaLakeMessage<T>>,
  streamFromSSEFn: (
    topic: string,
    startOffset: bigint,
    filter?: QueryFilter,
    options?: StreamOptions
  ) => AsyncIterable<KafkaLakeMessage<T>>,
  streamLocalFn: (
    topic: string,
    startOffset: bigint,
    filter?: QueryFilter,
    follow?: boolean
  ) => AsyncIterable<KafkaLakeMessage<T>>,
  getMetadata: (topic: string) => Promise<{ highWatermark?: string } | null>,
  hasRemoteEndpoint: boolean,
  hasLocal: boolean,
  topic: string,
  options?: StreamOptions
): AsyncIterable<KafkaLakeMessage<T>> {
  const offset = options?.offset ?? 0n
  const filter = options?.filter
  const follow = options?.follow ?? false

  // For remote endpoints, use SSE
  if (hasRemoteEndpoint) {
    // If follow is true and no explicit offset, start from latest
    let startOffset = offset
    if (follow && options?.offset === undefined) {
      // Get high watermark
      try {
        const metadata = await getMetadata(topic)
        if (metadata?.highWatermark) {
          startOffset = BigInt(metadata.highWatermark)
        }
      } catch {
        // Failed to get metadata, start from 0
      }
    }

    yield* streamFromSSEFn(topic, startOffset, filter, options)
    return
  }

  // For local mode, use polling-based streaming
  if (hasLocal) {
    yield* streamLocalFn(topic, offset, filter, follow)
    return
  }

  // For cloud mode with bindings, use polling for now
  // Future: Implement WebSocket connection directly to partition DO
  let currentOffset = offset
  while (true) {
    const combinedFilter: QueryFilter = {
      ...filter,
      _offset: { $gte: currentOffset },
    }
    let hasMessages = false
    for await (const msg of find(topic, combinedFilter, { limit: 100 })) {
      yield msg
      currentOffset = msg._offset + 1n
      hasMessages = true
    }
    if (!hasMessages) {
      if (!follow) return // If not following, exit when no messages
      await new Promise((resolve) => setTimeout(resolve, DEFAULT_CONFIG.streaming.localPollIntervalMs))
    }
  }
}
