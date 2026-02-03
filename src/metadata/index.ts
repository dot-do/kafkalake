/**
 * Metadata Durable Object for KafkaLake
 *
 * Provides centralized topic registry and metadata management for the KafkaLake system.
 * This DO serves as the source of truth for:
 * - Topic existence and configuration
 * - Partition counts per topic
 * - Topic-level settings (retention, cleanup policy, etc.)
 *
 * Features:
 * - **Topic Registry**: Central store for all topic metadata
 * - **Configuration Storage**: Topic-level settings (retention, cleanup policy, etc.)
 * - **Partition Tracking**: Authoritative partition counts per topic
 * - **Future ACL Support**: Foundation for access control lists
 *
 * @module metadata
 *
 * @example Basic usage
 * ```typescript
 * // Create a new topic
 * const metadata = await metadataDO.createTopic('events', {
 *   cleanupPolicy: 'delete',
 *   retentionMs: 604800000, // 7 days
 * })
 *
 * // Get topic metadata
 * const topic = await metadataDO.getTopic('events')
 *
 * // List all topics
 * const topics = await metadataDO.listTopics()
 *
 * // Update partition count
 * await metadataDO.setPartitionCount('events', 4)
 * ```
 */

import type { Logger } from '../types.js'
import { noopLogger } from '../logging/index.js'
import { ValidationError } from '../errors.js'
import { validateTopicName } from '../validation.js'

// =============================================================================
// Types
// =============================================================================

/**
 * Topic configuration options
 *
 * Controls topic-level behavior like retention and compaction.
 */
export interface TopicConfig {
  /**
   * Cleanup policy for the topic
   * - 'delete': Delete old segments when retention is exceeded
   * - 'compact': Keep only the latest value for each key
   */
  cleanupPolicy: 'delete' | 'compact'

  /**
   * Retention time in milliseconds
   * Messages older than this will be eligible for deletion.
   * Only applies when cleanupPolicy is 'delete'.
   */
  retentionMs?: number

  /**
   * Maximum message size in bytes
   * Messages larger than this will be rejected.
   */
  maxMessageBytes?: number
}

/**
 * Complete topic metadata
 *
 * Contains all information about a topic including its configuration
 * and partition details.
 */
export interface TopicMetadata {
  /** Topic name (unique identifier) */
  name: string

  /** Number of partitions for this topic */
  partitionCount: number

  /**
   * Replication factor for this topic
   * Always 1 for KafkaLake (Cloudflare handles durability)
   */
  replicationFactor: number

  /** Topic configuration */
  config: TopicConfig

  /** Timestamp when the topic was created (Unix ms) */
  createdAt: number

  /** Timestamp when the topic was last updated (Unix ms) */
  updatedAt: number
}

/**
 * Serialized format for storage
 */
interface StoredTopicMetadata {
  name: string
  partitionCount: number
  replicationFactor: number
  config: TopicConfig
  createdAt: number
  updatedAt: number
}

/**
 * Environment bindings for Metadata DO
 */
export interface MetadataEnv {
  /** Optional structured logger */
  LOGGER?: Logger
}

// =============================================================================
// Default Configuration
// =============================================================================

/**
 * Default topic configuration values
 */
const DEFAULT_TOPIC_CONFIG: TopicConfig = {
  cleanupPolicy: 'delete',
  retentionMs: 604800000, // 7 days
  maxMessageBytes: 1048576, // 1MB
}

/**
 * Default partition count for new topics
 */
const DEFAULT_PARTITION_COUNT = 1

/**
 * Replication factor (always 1 for KafkaLake)
 */
const REPLICATION_FACTOR = 1

// =============================================================================
// Metadata Durable Object
// =============================================================================

/**
 * Metadata Durable Object - Centralized Topic Registry
 *
 * This DO maintains the authoritative registry of all topics in the KafkaLake
 * system. It provides CRUD operations for topics and serves as the source of
 * truth for topic metadata.
 *
 * Key responsibilities:
 * - Managing topic lifecycle (create, update, delete)
 * - Storing topic configuration
 * - Tracking partition counts
 * - Providing topic discovery for clients and protocol translators
 *
 * @implements {DurableObject}
 */
export class MetadataDO implements DurableObject {
  private state: DurableObjectState
  private env: MetadataEnv
  private logger: Logger

  // In-memory cache of topics (loaded from storage on init)
  private topics: Map<string, TopicMetadata> = new Map()
  private initialized: boolean = false

  constructor(state: DurableObjectState, env: MetadataEnv) {
    this.state = state
    this.env = env
    this.logger = env.LOGGER ?? noopLogger

    // Load state on first access
    this.state.blockConcurrencyWhile(async () => {
      await this.loadState()
    })
  }

  // ===========================================================================
  // State Persistence
  // ===========================================================================

  /**
   * Load topic metadata from durable storage
   */
  private async loadState(): Promise<void> {
    if (this.initialized) return

    const stored = await this.state.storage.get<Record<string, StoredTopicMetadata>>('topics')
    if (stored) {
      this.topics = new Map(
        Object.entries(stored).map(([name, data]) => [name, data as TopicMetadata])
      )
    }

    this.initialized = true
  }

  /**
   * Save topic metadata to durable storage
   */
  private async saveState(): Promise<void> {
    const data: Record<string, StoredTopicMetadata> = {}
    for (const [name, metadata] of this.topics) {
      data[name] = metadata
    }
    await this.state.storage.put('topics', data)
  }

  // ===========================================================================
  // Topic CRUD Operations
  // ===========================================================================

  /**
   * Create a new topic
   *
   * @param name - Topic name (must be valid according to Kafka naming rules)
   * @param config - Optional topic configuration (merged with defaults)
   * @returns The created topic metadata
   * @throws ValidationError if topic already exists or name is invalid
   */
  async createTopic(name: string, config?: Partial<TopicConfig>): Promise<TopicMetadata> {
    // Validate topic name
    const validatedName = validateTopicName(name)

    // Check if topic already exists
    if (this.topics.has(validatedName)) {
      throw new ValidationError(`Topic '${validatedName}' already exists`)
    }

    const now = Date.now()
    const metadata: TopicMetadata = {
      name: validatedName,
      partitionCount: DEFAULT_PARTITION_COUNT,
      replicationFactor: REPLICATION_FACTOR,
      config: {
        ...DEFAULT_TOPIC_CONFIG,
        ...config,
      },
      createdAt: now,
      updatedAt: now,
    }

    this.topics.set(validatedName, metadata)
    await this.saveState()

    this.logger.info('Topic created', { topic: validatedName, partitionCount: metadata.partitionCount })
    return metadata
  }

  /**
   * Get topic metadata
   *
   * @param name - Topic name
   * @returns Topic metadata or null if not found
   */
  async getTopic(name: string): Promise<TopicMetadata | null> {
    return this.topics.get(name) ?? null
  }

  /**
   * List all topics
   *
   * @returns Array of all topic metadata
   */
  async listTopics(): Promise<TopicMetadata[]> {
    return Array.from(this.topics.values())
  }

  /**
   * List topic names only
   *
   * @returns Array of topic names
   */
  async listTopicNames(): Promise<string[]> {
    return Array.from(this.topics.keys())
  }

  /**
   * Delete a topic
   *
   * Note: This only removes the topic from the registry. Actual data cleanup
   * should be handled separately (e.g., by marking partitions for deletion).
   *
   * @param name - Topic name to delete
   * @throws ValidationError if topic does not exist
   */
  async deleteTopic(name: string): Promise<void> {
    if (!this.topics.has(name)) {
      throw new ValidationError(`Topic '${name}' does not exist`)
    }

    this.topics.delete(name)
    await this.saveState()

    this.logger.info('Topic deleted', { topic: name })
  }

  /**
   * Update topic configuration
   *
   * @param name - Topic name
   * @param config - Partial configuration to merge with existing
   * @returns Updated topic metadata
   * @throws ValidationError if topic does not exist
   */
  async updateTopicConfig(name: string, config: Partial<TopicConfig>): Promise<TopicMetadata> {
    const existing = this.topics.get(name)
    if (!existing) {
      throw new ValidationError(`Topic '${name}' does not exist`)
    }

    const updated: TopicMetadata = {
      ...existing,
      config: {
        ...existing.config,
        ...config,
      },
      updatedAt: Date.now(),
    }

    this.topics.set(name, updated)
    await this.saveState()

    this.logger.info('Topic config updated', { topic: name, config: updated.config })
    return updated
  }

  // ===========================================================================
  // Partition Management
  // ===========================================================================

  /**
   * Set the partition count for a topic
   *
   * Note: Partition count can only be increased, not decreased (Kafka semantics).
   *
   * @param topic - Topic name
   * @param count - New partition count (must be >= current count)
   * @throws ValidationError if topic does not exist or count is less than current
   */
  async setPartitionCount(topic: string, count: number): Promise<void> {
    const existing = this.topics.get(topic)
    if (!existing) {
      throw new ValidationError(`Topic '${topic}' does not exist`)
    }

    if (count < existing.partitionCount) {
      throw new ValidationError(
        `Cannot decrease partition count from ${existing.partitionCount} to ${count}. ` +
        `Partition count can only be increased.`
      )
    }

    if (count < 1) {
      throw new ValidationError('Partition count must be at least 1')
    }

    const updated: TopicMetadata = {
      ...existing,
      partitionCount: count,
      updatedAt: Date.now(),
    }

    this.topics.set(topic, updated)
    await this.saveState()

    this.logger.info('Partition count updated', { topic, partitionCount: count })
  }

  /**
   * Get the partition count for a topic
   *
   * @param topic - Topic name
   * @returns Partition count, or null if topic does not exist
   */
  async getPartitionCount(topic: string): Promise<number | null> {
    const metadata = this.topics.get(topic)
    return metadata?.partitionCount ?? null
  }

  // ===========================================================================
  // Auto-creation Support
  // ===========================================================================

  /**
   * Ensure a topic exists, creating it with defaults if necessary
   *
   * This is used for auto-topic creation when a producer sends to a
   * non-existent topic (if auto-creation is enabled).
   *
   * @param name - Topic name
   * @param config - Optional configuration for new topic
   * @returns Topic metadata (existing or newly created)
   */
  async ensureTopic(name: string, config?: Partial<TopicConfig>): Promise<TopicMetadata> {
    const existing = this.topics.get(name)
    if (existing) {
      return existing
    }

    return await this.createTopic(name, config)
  }

  // ===========================================================================
  // HTTP API Handler
  // ===========================================================================

  /**
   * HTTP fetch handler for the Durable Object
   *
   * Routes requests to appropriate methods based on path and method:
   * - GET /topics - List all topics
   * - POST /topics - Create a new topic
   * - GET /topics/{name} - Get topic metadata
   * - DELETE /topics/{name} - Delete a topic
   * - PUT /topics/{name}/config - Update topic configuration
   * - PUT /topics/{name}/partitions - Set partition count
   */
  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url)
    const path = url.pathname

    try {
      // List all topics
      if (request.method === 'GET' && path === '/topics') {
        const topics = await this.listTopics()
        return Response.json({ topics })
      }

      // List topic names only
      if (request.method === 'GET' && path === '/topic-names') {
        const names = await this.listTopicNames()
        return Response.json({ topics: names })
      }

      // Create a new topic
      if (request.method === 'POST' && path === '/topics') {
        const body = await request.json() as { name: string; config?: Partial<TopicConfig>; partitionCount?: number }
        if (!body.name) {
          return Response.json({ error: 'Missing required field: name' }, { status: 400 })
        }

        const metadata = await this.createTopic(body.name, body.config)

        // Set partition count if specified
        if (body.partitionCount && body.partitionCount > 1) {
          await this.setPartitionCount(body.name, body.partitionCount)
          metadata.partitionCount = body.partitionCount
        }

        return Response.json(metadata, { status: 201 })
      }

      // Topic-specific operations
      const topicMatch = path.match(/^\/topics\/([^/]+)(?:\/(.*))?$/)
      if (topicMatch) {
        const topicName = decodeURIComponent(topicMatch[1] ?? '')
        const subpath = topicMatch[2] ?? ''

        // Get topic metadata
        if (request.method === 'GET' && !subpath) {
          const metadata = await this.getTopic(topicName)
          if (!metadata) {
            return Response.json({ error: `Topic '${topicName}' not found` }, { status: 404 })
          }
          return Response.json(metadata)
        }

        // Delete topic
        if (request.method === 'DELETE' && !subpath) {
          try {
            await this.deleteTopic(topicName)
            return Response.json({ success: true })
          } catch (error) {
            if (error instanceof ValidationError) {
              return Response.json({ error: error.message }, { status: 404 })
            }
            throw error
          }
        }

        // Update topic configuration
        if (request.method === 'PUT' && subpath === 'config') {
          const body = await request.json() as Partial<TopicConfig>
          try {
            const metadata = await this.updateTopicConfig(topicName, body)
            return Response.json(metadata)
          } catch (error) {
            if (error instanceof ValidationError) {
              return Response.json({ error: error.message }, { status: 404 })
            }
            throw error
          }
        }

        // Set partition count
        if (request.method === 'PUT' && subpath === 'partitions') {
          const body = await request.json() as { count: number }
          if (typeof body.count !== 'number') {
            return Response.json({ error: 'Missing required field: count' }, { status: 400 })
          }
          try {
            await this.setPartitionCount(topicName, body.count)
            const metadata = await this.getTopic(topicName)
            return Response.json(metadata)
          } catch (error) {
            if (error instanceof ValidationError) {
              return Response.json({ error: error.message }, { status: 400 })
            }
            throw error
          }
        }

        // Get partition count
        if (request.method === 'GET' && subpath === 'partitions') {
          const count = await this.getPartitionCount(topicName)
          if (count === null) {
            return Response.json({ error: `Topic '${topicName}' not found` }, { status: 404 })
          }
          return Response.json({ topic: topicName, partitionCount: count })
        }
      }

      // Ensure topic exists (auto-create if needed)
      if (request.method === 'POST' && path === '/ensure-topic') {
        const body = await request.json() as { name: string; config?: Partial<TopicConfig> }
        if (!body.name) {
          return Response.json({ error: 'Missing required field: name' }, { status: 400 })
        }

        const metadata = await this.ensureTopic(body.name, body.config)
        return Response.json(metadata)
      }

      return Response.json({ error: 'Not Found' }, { status: 404 })
    } catch (error) {
      if (error instanceof ValidationError) {
        return Response.json({ error: error.message, code: 'VALIDATION_ERROR' }, { status: 400 })
      }

      this.logger.error('MetadataDO error', error)
      return Response.json(
        { error: error instanceof Error ? error.message : 'Unknown error' },
        { status: 500 }
      )
    }
  }
}

export default MetadataDO
