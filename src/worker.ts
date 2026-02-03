/**
 * KafkaLake Worker Entry Point
 *
 * This is the main entry point for deploying KafkaLake to Cloudflare Workers.
 * It routes HTTP requests to the appropriate Durable Objects.
 *
 * The Worker handles the REST API routing and transforms external API paths
 * to the internal DO paths:
 *
 * External API (REST)                              -> Internal DO API
 * POST /topics/{topic}/partitions/{partition}/messages -> POST /produce
 * GET  /topics/{topic}/partitions/{partition}/messages -> GET /read
 * GET  /topics/{topic}/partitions/{partition}/watermarks -> GET /metadata
 * GET  /topics/{topic}/partitions/{partition}/stream -> GET /stream
 * POST /topics/{topic}/partitions/{partition}/find -> POST /find
 *
 * @module worker
 */

import { PartitionDO, type PartitionEnv } from './partition/index.js'
import { ConsumerGroupDO, type ConsumerGroupEnv } from './consumer/index.js'
import { WebhookDO, type WebhookEnv } from './webhook/webhook-do.js'
import { WebhookQueueDO, type WebhookQueueEnv } from './webhook/queue-do.js'
import { MetadataDO, type MetadataEnv } from './metadata/index.js'

/**
 * Worker environment bindings
 */
export interface Env extends PartitionEnv, ConsumerGroupEnv, WebhookEnv, WebhookQueueEnv, MetadataEnv {
  PARTITION: DurableObjectNamespace
  CONSUMER_GROUP: DurableObjectNamespace
  WEBHOOK: DurableObjectNamespace
  WEBHOOK_QUEUE: DurableObjectNamespace
  METADATA: DurableObjectNamespace
  BUCKET: R2Bucket
}

/**
 * Parse topic and partition from URL path
 * Format: /topics/{topic}/partitions/{partition}/...
 */
function parseTopicPartition(pathname: string): { topic: string; partition: number; subpath: string } | null {
  const match = pathname.match(/^\/topics\/([^/]+)\/partitions\/(\d+)(?:\/(.*))?$/)
  if (!match) return null
  const topic = match[1]
  const partitionStr = match[2]
  if (!topic || !partitionStr) return null
  return { topic, partition: parseInt(partitionStr, 10), subpath: match[3] ?? '' }
}

/**
 * Parse consumer group from URL path
 * Format: /consumer-groups/{groupId}/...
 */
function parseConsumerGroup(pathname: string): { groupId: string; subpath: string } | null {
  const match = pathname.match(/^\/consumer-groups\/([^/]+)(?:\/(.*))?$/)
  if (!match || !match[1]) return null
  return { groupId: match[1], subpath: match[2] ?? '' }
}

/**
 * Parse webhook subscription from URL path
 * Format: /webhooks/{subscriptionId}/...
 */
function parseWebhook(pathname: string): string | null {
  const match = pathname.match(/^\/webhooks\/([^/]+)/)
  return match?.[1] ?? null
}

/**
 * Transform request for Partition DO
 * Maps external REST API paths to internal DO paths
 */
async function transformPartitionRequest(
  request: Request,
  topic: string,
  partition: number,
  subpath: string,
  searchParams: URLSearchParams
): Promise<Request> {
  const baseUrl = new URL(request.url).origin

  // Map external paths to internal DO paths
  if (request.method === 'POST' && subpath === 'messages') {
    // POST /topics/{topic}/partitions/{partition}/messages -> POST /produce
    // Transform body to include topic and partition if not present
    const body = await request.json() as { messages?: unknown[]; topic?: string; partition?: number }
    const transformedBody = {
      topic: body.topic ?? topic,
      partition: body.partition ?? partition,
      messages: body.messages ?? [body], // Support both { messages: [...] } and single message
    }
    return new Request(`${baseUrl}/produce`, {
      method: 'POST',
      headers: request.headers,
      body: JSON.stringify(transformedBody),
    })
  }

  if (request.method === 'GET' && subpath === 'messages') {
    // GET /topics/{topic}/partitions/{partition}/messages -> GET /read
    const readUrl = new URL(`${baseUrl}/read`)
    // Forward query params
    searchParams.forEach((value, key) => readUrl.searchParams.set(key, value))
    return new Request(readUrl.toString(), {
      method: 'GET',
      headers: request.headers,
    })
  }

  if (request.method === 'GET' && subpath === 'watermarks') {
    // GET /topics/{topic}/partitions/{partition}/watermarks -> GET /metadata
    return new Request(`${baseUrl}/metadata`, {
      method: 'GET',
      headers: request.headers,
    })
  }

  if (request.method === 'GET' && subpath === 'stream') {
    // GET /topics/{topic}/partitions/{partition}/stream -> GET /stream
    const streamUrl = new URL(`${baseUrl}/stream`)
    searchParams.forEach((value, key) => streamUrl.searchParams.set(key, value))
    return new Request(streamUrl.toString(), {
      method: 'GET',
      headers: request.headers,
    })
  }

  if (request.method === 'POST' && subpath === 'find') {
    // POST /topics/{topic}/partitions/{partition}/find -> POST /find
    return new Request(`${baseUrl}/find`, {
      method: 'POST',
      headers: request.headers,
      body: request.body,
    })
  }

  // For any other paths, forward directly
  return request
}

/**
 * Transform request for Consumer Group DO
 * Maps external REST API paths to internal DO paths
 */
function transformConsumerGroupRequest(
  request: Request,
  groupId: string,
  subpath: string
): Request {
  const baseUrl = new URL(request.url).origin

  // Map subpaths directly - consumer group DO expects /join, /leave, etc.
  if (subpath) {
    return new Request(`${baseUrl}/${subpath}`, {
      method: request.method,
      headers: request.headers,
      body: request.body,
    })
  }

  return request
}

/**
 * Main fetch handler for KafkaLake Worker
 */
async function handleFetch(request: Request, env: Env): Promise<Response> {
  const url = new URL(request.url)
  const { pathname, searchParams } = url

  // Health check endpoint
  if (pathname === '/health' || pathname === '/') {
    return new Response(JSON.stringify({
      status: 'ok',
      service: 'kafkalake',
      version: '0.0.1',
    }), {
      headers: { 'Content-Type': 'application/json' },
    })
  }

  // Route to Partition DO for topic/partition operations
  const topicPartition = parseTopicPartition(pathname)
  if (topicPartition) {
    const { topic, partition, subpath } = topicPartition
    const doId = env.PARTITION.idFromName(`${topic}:${partition}`)
    const stub = env.PARTITION.get(doId)

    // Transform the request to internal DO format
    const transformedRequest = await transformPartitionRequest(
      request,
      topic,
      partition,
      subpath,
      searchParams
    )
    return stub.fetch(transformedRequest)
  }

  // Route to Consumer Group DO
  const consumerGroup = parseConsumerGroup(pathname)
  if (consumerGroup) {
    const { groupId, subpath } = consumerGroup
    const doId = env.CONSUMER_GROUP.idFromName(groupId)
    const stub = env.CONSUMER_GROUP.get(doId)

    // Transform the request
    const transformedRequest = transformConsumerGroupRequest(request, groupId, subpath)
    return stub.fetch(transformedRequest)
  }

  // Route to Webhook DO
  const webhookId = parseWebhook(pathname)
  if (webhookId) {
    const doId = env.WEBHOOK.idFromName(webhookId)
    const stub = env.WEBHOOK.get(doId)
    return stub.fetch(request)
  }

  // Route to Webhook Queue DO for queue status and management
  // Format: /webhook-queue/{topic}/...
  const webhookQueueMatch = pathname.match(/^\/webhook-queue\/([^/]+)(?:\/(.*))?$/)
  if (webhookQueueMatch) {
    const topic = webhookQueueMatch[1]
    const subpath = webhookQueueMatch[2] ?? ''
    if (topic) {
      const doId = env.WEBHOOK_QUEUE.idFromName(topic)
      const stub = env.WEBHOOK_QUEUE.get(doId)

      // Transform to internal DO path
      const baseUrl = new URL(request.url).origin
      const internalPath = subpath ? `/${subpath}` : '/stats'
      return stub.fetch(
        new Request(`${baseUrl}${internalPath}`, {
          method: request.method,
          headers: request.headers,
          body: request.body,
        })
      )
    }
  }

  // Topics CRUD endpoints - route to MetadataDO
  if (pathname === '/topics' || pathname.startsWith('/topics/')) {
    // Use singleton MetadataDO (named 'default')
    const doId = env.METADATA.idFromName('default')
    const stub = env.METADATA.get(doId)
    return stub.fetch(request)
  }

  // Topic names only (for quick listing)
  if (pathname === '/topic-names' && request.method === 'GET') {
    const doId = env.METADATA.idFromName('default')
    const stub = env.METADATA.get(doId)
    return stub.fetch(request)
  }

  // Ensure topic exists (auto-create if needed)
  if (pathname === '/ensure-topic' && request.method === 'POST') {
    const doId = env.METADATA.idFromName('default')
    const stub = env.METADATA.get(doId)
    return stub.fetch(request)
  }

  // API documentation endpoint
  if (pathname === '/api') {
    return new Response(JSON.stringify({
      name: 'KafkaLake API',
      version: '0.0.1',
      endpoints: {
        health: 'GET /',
        topics: {
          list: 'GET /topics',
          create: 'POST /topics',
          get: 'GET /topics/{name}',
          delete: 'DELETE /topics/{name}',
          updateConfig: 'PUT /topics/{name}/config',
          getPartitions: 'GET /topics/{name}/partitions',
          setPartitions: 'PUT /topics/{name}/partitions',
          ensure: 'POST /ensure-topic',
        },
        partition: {
          produce: 'POST /topics/{topic}/partitions/{partition}/messages',
          fetch: 'GET /topics/{topic}/partitions/{partition}/messages',
          stream: 'GET /topics/{topic}/partitions/{partition}/stream',
          watermarks: 'GET /topics/{topic}/partitions/{partition}/watermarks',
          find: 'POST /topics/{topic}/partitions/{partition}/find',
        },
        consumerGroups: {
          join: 'POST /consumer-groups/{groupId}/join',
          leave: 'POST /consumer-groups/{groupId}/leave',
          heartbeat: 'POST /consumer-groups/{groupId}/heartbeat',
          commit: 'POST /consumer-groups/{groupId}/commit',
          offsets: 'GET /consumer-groups/{groupId}/offsets',
        },
        webhooks: {
          create: 'POST /webhooks/{subscriptionId}',
          delete: 'DELETE /webhooks/{subscriptionId}',
          status: 'GET /webhooks/{subscriptionId}',
        },
        webhookQueue: {
          stats: 'GET /webhook-queue/{topic}/stats',
          status: 'GET /webhook-queue/{topic}/status/{entryId}',
          deadLetter: 'GET /webhook-queue/{topic}/dead-letter',
          retry: 'POST /webhook-queue/{topic}/retry/{entryId}',
          delete: 'DELETE /webhook-queue/{topic}/entry/{entryId}',
        },
      },
    }), {
      headers: { 'Content-Type': 'application/json' },
    })
  }

  return new Response(JSON.stringify({
    error: 'Not Found',
    message: `Unknown endpoint: ${pathname}`,
  }), {
    status: 404,
    headers: { 'Content-Type': 'application/json' },
  })
}

/**
 * Worker module exports
 */
export default {
  fetch: handleFetch,
}

// Re-export Durable Object classes for wrangler
export { PartitionDO, ConsumerGroupDO, WebhookDO, WebhookQueueDO, MetadataDO }
