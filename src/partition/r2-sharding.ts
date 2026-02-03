/**
 * R2 Bucket Sharding Strategy
 *
 * Distributes partition data across multiple R2 buckets to avoid
 * single-bucket bottlenecks with high partition counts.
 *
 * Sharding is based on partition ID using consistent hashing (modulo).
 *
 * @module partition/r2-sharding
 *
 * @example Basic usage with sharded buckets
 * ```typescript
 * const config: R2ShardingConfig = {
 *   bucketCount: 4,
 *   bucketPrefix: 'kafkalake-shard',
 * }
 *
 * // Get bucket for partition 7 (will use shard 3)
 * const bucket = getShardBucket(env, 7, config)
 *
 * // Get path within the bucket
 * const path = getShardPath('my-topic', 7, 'data.parquet')
 * // Returns: 'my-topic/partition-7/data.parquet'
 *
 * await bucket.put(path, data)
 * ```
 *
 * @example wrangler.toml configuration
 * ```toml
 * [[r2_buckets]]
 * binding = "R2_SHARD_0"
 * bucket_name = "kafkalake-shard-0"
 *
 * [[r2_buckets]]
 * binding = "R2_SHARD_1"
 * bucket_name = "kafkalake-shard-1"
 *
 * [[r2_buckets]]
 * binding = "R2_SHARD_2"
 * bucket_name = "kafkalake-shard-2"
 *
 * [[r2_buckets]]
 * binding = "R2_SHARD_3"
 * bucket_name = "kafkalake-shard-3"
 * ```
 */

// =============================================================================
// Types
// =============================================================================

/**
 * R2 bucket interface (matches Cloudflare R2Bucket type)
 */
export interface R2Bucket {
  put(key: string, value: ArrayBuffer | string): Promise<void>
  get(key: string): Promise<{ arrayBuffer(): Promise<ArrayBuffer> } | null>
  list(options?: { prefix?: string }): Promise<{ objects: { key: string }[] }>
  delete(key: string): Promise<void>
}

/**
 * Configuration for R2 bucket sharding.
 *
 * @example 4-bucket sharding
 * ```typescript
 * const config: R2ShardingConfig = {
 *   bucketCount: 4,
 *   bucketPrefix: 'kafkalake-shard',
 * }
 * ```
 */
export interface R2ShardingConfig {
  /** Number of R2 buckets to shard across */
  bucketCount: number
  /** Bucket name prefix (buckets are named {prefix}-0, {prefix}-1, etc.) */
  bucketPrefix: string
}

/**
 * Environment with sharded R2 bucket bindings.
 *
 * Buckets are bound as R2_SHARD_0, R2_SHARD_1, etc.
 * The number of shards should match R2ShardingConfig.bucketCount.
 *
 * @example
 * ```typescript
 * interface Env extends ShardedR2Env {
 *   // Other bindings...
 * }
 * ```
 */
export interface ShardedR2Env {
  /** Dynamic bucket references keyed by shard index */
  [key: `R2_SHARD_${number}`]: R2Bucket
}

// =============================================================================
// Core Functions
// =============================================================================

/**
 * Get the R2 bucket for a given partition ID.
 *
 * Uses consistent hashing (modulo) to map partitions to buckets.
 * This ensures the same partition always maps to the same bucket.
 *
 * @param env - Environment containing sharded bucket bindings
 * @param partitionId - The partition ID to get the bucket for
 * @param config - Sharding configuration
 * @returns The R2 bucket for this partition
 *
 * @throws {Error} If the shard bucket is not found in the environment
 *
 * @example
 * ```typescript
 * const bucket = getShardBucket(env, partitionId, {
 *   bucketCount: 4,
 *   bucketPrefix: 'kafkalake-shard',
 * })
 * ```
 */
export function getShardBucket(
  env: ShardedR2Env,
  partitionId: number,
  config: R2ShardingConfig
): R2Bucket {
  const shardIndex = partitionId % config.bucketCount
  const bucketKey = `R2_SHARD_${shardIndex}` as const
  const bucket = env[bucketKey]

  if (!bucket) {
    throw new Error(
      `R2 shard bucket not found: ${bucketKey}. ` +
      `Ensure you have configured ${config.bucketCount} buckets in wrangler.toml ` +
      `with bindings R2_SHARD_0 through R2_SHARD_${config.bucketCount - 1}.`
    )
  }

  return bucket
}

/**
 * Get the shard index for a given partition ID.
 *
 * Useful for logging and debugging which shard a partition uses.
 *
 * @param partitionId - The partition ID
 * @param bucketCount - Number of shards
 * @returns The shard index (0 to bucketCount - 1)
 *
 * @example
 * ```typescript
 * const shardIndex = getShardIndex(partitionId, 4)
 * console.log(`Partition ${partitionId} uses shard ${shardIndex}`)
 * ```
 */
export function getShardIndex(partitionId: number, bucketCount: number): number {
  return partitionId % bucketCount
}

/**
 * Generate the R2 path for a file within a partitioned topic.
 *
 * Creates a consistent path structure regardless of sharding.
 * The topic and partition are encoded in the path for easy navigation.
 *
 * @param topic - Topic name
 * @param partitionId - Partition ID
 * @param filename - Filename (e.g., 'data.parquet', '0-100.parquet')
 * @returns Full path within the bucket
 *
 * @example
 * ```typescript
 * const path = getShardPath('events', 3, 'data.parquet')
 * // Returns: 'events/partition-3/data.parquet'
 *
 * const dataPath = getShardPath('orders', 7, '0-1000.parquet')
 * // Returns: 'orders/partition-7/0-1000.parquet'
 * ```
 */
export function getShardPath(
  topic: string,
  partitionId: number,
  filename: string
): string {
  return `${topic}/partition-${partitionId}/${filename}`
}

/**
 * Generate the commit marker path for atomic writes.
 *
 * @param topic - Topic name
 * @param partitionId - Partition ID
 * @param startOffset - Start offset of the data file
 * @param endOffset - End offset of the data file
 * @returns Full path for the commit marker
 *
 * @example
 * ```typescript
 * const commitPath = getCommitMarkerPath('events', 3, 0n, 100n)
 * // Returns: 'events/partition-3/_commit/0-100.json'
 * ```
 */
export function getCommitMarkerPath(
  topic: string,
  partitionId: number,
  startOffset: bigint,
  endOffset: bigint
): string {
  return `${topic}/partition-${partitionId}/_commit/${startOffset}-${endOffset}.json`
}

/**
 * Generate the data file path for a range of offsets.
 *
 * @param topic - Topic name
 * @param partitionId - Partition ID
 * @param startOffset - Start offset (inclusive)
 * @param endOffset - End offset (inclusive)
 * @returns Full path for the data file
 *
 * @example
 * ```typescript
 * const dataPath = getDataFilePath('events', 3, 0n, 100n)
 * // Returns: 'events/partition-3/_data/0-100.parquet'
 * ```
 */
export function getDataFilePath(
  topic: string,
  partitionId: number,
  startOffset: bigint,
  endOffset: bigint
): string {
  return `${topic}/partition-${partitionId}/_data/${startOffset}-${endOffset}.parquet`
}

// =============================================================================
// Utility Functions
// =============================================================================

/**
 * Create a sharding config from defaults and optional overrides.
 *
 * @param overrides - Optional partial configuration
 * @returns Complete sharding configuration
 *
 * @example
 * ```typescript
 * const config = createShardingConfig({ bucketCount: 8 })
 * // Uses default prefix with custom bucket count
 * ```
 */
export function createShardingConfig(
  overrides?: Partial<R2ShardingConfig>
): R2ShardingConfig {
  return {
    bucketCount: overrides?.bucketCount ?? 4,
    bucketPrefix: overrides?.bucketPrefix ?? 'kafkalake-shard',
  }
}

/**
 * Validate that all required shard buckets are present in the environment.
 *
 * @param env - Environment to validate
 * @param config - Sharding configuration
 * @returns Array of missing bucket binding names, empty if all present
 *
 * @example
 * ```typescript
 * const missing = validateShardBuckets(env, config)
 * if (missing.length > 0) {
 *   throw new Error(`Missing R2 shard buckets: ${missing.join(', ')}`)
 * }
 * ```
 */
export function validateShardBuckets(
  env: ShardedR2Env,
  config: R2ShardingConfig
): string[] {
  const missing: string[] = []

  for (let i = 0; i < config.bucketCount; i++) {
    const bucketKey = `R2_SHARD_${i}` as const
    if (!env[bucketKey]) {
      missing.push(bucketKey)
    }
  }

  return missing
}

/**
 * Get all partition IDs that map to a specific shard.
 *
 * Useful for rebalancing or debugging shard distribution.
 *
 * @param shardIndex - The shard index
 * @param bucketCount - Total number of shards
 * @param maxPartitions - Maximum partition ID to check
 * @returns Array of partition IDs that map to this shard
 *
 * @example
 * ```typescript
 * const partitions = getPartitionsForShard(0, 4, 16)
 * // Returns: [0, 4, 8, 12]
 * ```
 */
export function getPartitionsForShard(
  shardIndex: number,
  bucketCount: number,
  maxPartitions: number
): number[] {
  const partitions: number[] = []

  for (let i = shardIndex; i < maxPartitions; i += bucketCount) {
    partitions.push(i)
  }

  return partitions
}
