/**
 * KafkaLake Consume Client Module
 *
 * Handles consumeStream(), consume iterator creation, and related functionality.
 */

import type { KafkaLakeMessage, KafkaLakeOptions, Logger } from '../types.js'
import { noopLogger } from '../logging/index.js'
import {
  ConsumerError,
  CircuitBreakerOpenError,
  createErrorFromResponse,
  wrapError,
} from '../errors.js'
import { encodeTopicForUrl } from '../validation.js'
import {
  fetchWithRetry,
  getRemoteCircuitBreaker,
  type RetryConfig,
} from '../utils/retry.js'
import { createConsumeIterator, type ConsumeIterator, type ConsumeOptions } from './consume-iterator.js'
import {
  VERSION_HEADER,
  API_VERSION,
} from '../api/index.js'

/**
 * Helper to handle remote fetch errors and wrap them as ConsumerError
 * Protected by circuit breaker for the endpoint
 */
export async function handleRemoteFetch<R>(
  endpoint: string,
  apiKey: string | undefined,
  retryConfig: Partial<RetryConfig>,
  url: string,
  options: RequestInit,
  context: string,
  processResponse: (response: Response) => Promise<R>
): Promise<R> {
  const circuitBreaker = getRemoteCircuitBreaker(endpoint)

  try {
    return await circuitBreaker.execute(async () => {
      const response = await fetchWithRetry(url, options, retryConfig)
      return await processResponse(response)
    })
  } catch (error) {
    // Don't wrap CircuitBreakerOpenError - let it propagate
    if (error instanceof CircuitBreakerOpenError) {
      throw error
    }
    throw wrapError(error, ConsumerError, context)
  }
}

/**
 * Create a consume iterator for remote endpoints
 */
export function createRemoteConsumeIterator<T>(
  topic: string,
  config: ConsumeOptions,
  endpoint: string,
  apiKey: string | undefined,
  retryConfig: Partial<RetryConfig>,
  logger: Logger = noopLogger,
): ConsumeIterator<T> {
  const apiKeyHeader: Record<string, string> = {
    [VERSION_HEADER]: API_VERSION,
    ...(apiKey && { Authorization: `Bearer ${apiKey}` }),
  }

  return createConsumeIterator<T>(
    topic,
    config,
    async (topic, startOffset, maxMessages) => {
      const encodedTopic = encodeTopicForUrl(topic)
      const url = `${endpoint}/topics/${encodedTopic}/messages?offset=${startOffset}&limit=${maxMessages}`

      return handleRemoteFetch(
        endpoint,
        apiKey,
        retryConfig,
        url,
        { headers: apiKeyHeader },
        'Failed to fetch messages',
        async (response) => {
          const data = await response.json() as { messages: KafkaLakeMessage<T>[] }
          return data.messages
        }
      )
    },
    async (topic) => {
      const encodedTopic = encodeTopicForUrl(topic)
      const url = `${endpoint}/topics/${encodedTopic}/watermark`

      return handleRemoteFetch(
        endpoint,
        apiKey,
        retryConfig,
        url,
        { headers: apiKeyHeader },
        'Failed to get watermark',
        async (response) => {
          const data = await response.json() as { highWatermark: string }
          return BigInt(data.highWatermark)
        }
      )
    },
    async (groupId) => {
      const encodedTopic = encodeTopicForUrl(topic)
      const encodedGroupId = encodeURIComponent(groupId)
      const url = `${endpoint}/consumer-groups/${encodedGroupId}/offsets/${encodedTopic}`

      const circuitBreaker = getRemoteCircuitBreaker(endpoint)

      try {
        return await circuitBreaker.execute(async () => {
          const response = await fetchWithRetry(url, { headers: apiKeyHeader }, retryConfig)

          // Special handling for 404 (group not found) - this is not an error
          if (response.status === 404) {
            return undefined
          }

          if (!response.ok) {
            throw createErrorFromResponse(response, 'Failed to load consumer group')
          }

          const data = await response.json() as { offset: string }
          return BigInt(data.offset)
        })
      } catch (error) {
        // Don't wrap CircuitBreakerOpenError - let it propagate
        if (error instanceof CircuitBreakerOpenError) {
          throw error
        }
        throw wrapError(error, ConsumerError, 'Failed to load consumer group')
      }
    },
    async (groupId, offset) => {
      const encodedTopic = encodeTopicForUrl(topic)
      const encodedGroupId = encodeURIComponent(groupId)
      const url = `${endpoint}/consumer-groups/${encodedGroupId}/offsets/${encodedTopic}`

      await handleRemoteFetch(
        endpoint,
        apiKey,
        retryConfig,
        url,
        {
          method: 'PUT',
          headers: {
            'Content-Type': 'application/json',
            ...apiKeyHeader,
          },
          body: JSON.stringify({ offset: offset.toString() }),
        },
        'Failed to save consumer group',
        async () => undefined
      )
    },
    logger,
  )
}
