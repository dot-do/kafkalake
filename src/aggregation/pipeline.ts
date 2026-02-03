/**
 * Aggregation Pipeline Executor
 *
 * Executes MongoDB-style aggregation pipelines on KafkaLake messages.
 * Optimizes $match stages at the beginning for predicate pushdown.
 */

import type { KafkaLakeMessage, QueryFilter } from '../types.js'
import {
  createStageExecutor,
  type PipelineStage,
  type AggregateDocument,
  type MatchStage,
} from './stages.js'

/**
 * Pipeline execution options
 */
export interface PipelineOptions {
  /** Maximum documents to process (before pipeline) */
  maxInputDocs?: number
  /** Allow disk use for large aggregations (not yet implemented) */
  allowDiskUse?: boolean
}

/**
 * Extract the first $match stage from pipeline if present
 * This allows for predicate pushdown optimization
 */
export function extractInitialMatch(
  pipeline: PipelineStage[]
): { match?: QueryFilter; remainingPipeline: PipelineStage[] } {
  if (pipeline.length === 0) {
    return { remainingPipeline: [] }
  }

  const firstStage = pipeline[0]!
  if ('$match' in firstStage) {
    return {
      match: firstStage.$match,
      remainingPipeline: pipeline.slice(1),
    }
  }

  return { remainingPipeline: pipeline }
}

/**
 * Convert a KafkaLake message to an aggregate document
 * Flattens _value into the document for easier field access
 */
export function messageToDocument<T>(msg: KafkaLakeMessage<T>): AggregateDocument {
  const doc: AggregateDocument = {
    _offset: msg._offset,
    _ts: msg._ts,
    _partition: msg._partition,
  }

  if (msg._key !== undefined) {
    doc._key = msg._key
  }

  if (msg._headers !== undefined) {
    doc._headers = msg._headers
  }

  // Flatten _value into document
  if (typeof msg._value === 'object' && msg._value !== null && !Array.isArray(msg._value)) {
    Object.assign(doc, msg._value as Record<string, unknown>)
  } else {
    doc._value = msg._value
  }

  return doc
}

/**
 * Execute an aggregation pipeline on documents
 */
export function executePipeline(
  docs: AggregateDocument[],
  pipeline: PipelineStage[]
): AggregateDocument[] {
  let result = docs

  for (const stage of pipeline) {
    const executor = createStageExecutor(stage)
    result = executor(result)
  }

  return result
}

/**
 * Aggregation Pipeline class for fluent API
 */
export class AggregationPipeline<T = unknown> {
  private stages: PipelineStage[] = []
  private messageFetcher: () => AsyncIterable<KafkaLakeMessage<T>>

  constructor(messageFetcher: () => AsyncIterable<KafkaLakeMessage<T>>) {
    this.messageFetcher = messageFetcher
  }

  /**
   * Add a $match stage
   */
  match(filter: QueryFilter): AggregationPipeline<T> {
    this.stages.push({ $match: filter })
    return this
  }

  /**
   * Add a $group stage
   */
  group(spec: { _id: unknown; [key: string]: unknown }): AggregationPipeline<T> {
    this.stages.push({ $group: spec })
    return this
  }

  /**
   * Add a $sort stage
   */
  sort(spec: Record<string, 1 | -1>): AggregationPipeline<T> {
    this.stages.push({ $sort: spec })
    return this
  }

  /**
   * Add a $limit stage
   */
  limit(n: number): AggregationPipeline<T> {
    this.stages.push({ $limit: n })
    return this
  }

  /**
   * Add a $skip stage
   */
  skip(n: number): AggregationPipeline<T> {
    this.stages.push({ $skip: n })
    return this
  }

  /**
   * Add a $project stage
   */
  project(spec: Record<string, 0 | 1 | unknown>): AggregationPipeline<T> {
    this.stages.push({ $project: spec })
    return this
  }

  /**
   * Add a $unwind stage
   */
  unwind(path: string | { path: string; preserveNullAndEmptyArrays?: boolean }): AggregationPipeline<T> {
    this.stages.push({ $unwind: path })
    return this
  }

  /**
   * Add a $count stage
   */
  count(fieldName: string): AggregationPipeline<T> {
    this.stages.push({ $count: fieldName })
    return this
  }

  /**
   * Get the pipeline stages (for inspection/testing)
   */
  getStages(): PipelineStage[] {
    return [...this.stages]
  }

  /**
   * Execute the pipeline and return results
   */
  async toArray(): Promise<AggregateDocument[]> {
    // Collect all messages
    const docs: AggregateDocument[] = []
    for await (const msg of this.messageFetcher()) {
      docs.push(messageToDocument(msg))
    }

    // Execute pipeline
    return executePipeline(docs, this.stages)
  }

  /**
   * Execute the pipeline and yield results as async iterator
   */
  async *[Symbol.asyncIterator](): AsyncIterator<AggregateDocument> {
    const results = await this.toArray()
    for (const doc of results) {
      yield doc
    }
  }
}

/**
 * Create an aggregation pipeline from an array of stages
 */
export function createPipeline<T>(
  stages: PipelineStage[],
  messageFetcher: () => AsyncIterable<KafkaLakeMessage<T>>
): AggregationPipeline<T> {
  const pipeline = new AggregationPipeline<T>(messageFetcher)

  for (const stage of stages) {
    if ('$match' in stage) {
      pipeline.match(stage.$match)
    } else if ('$group' in stage) {
      pipeline.group(stage.$group)
    } else if ('$sort' in stage) {
      pipeline.sort(stage.$sort)
    } else if ('$limit' in stage) {
      pipeline.limit(stage.$limit)
    } else if ('$skip' in stage) {
      pipeline.skip(stage.$skip)
    } else if ('$project' in stage) {
      pipeline.project(stage.$project)
    } else if ('$unwind' in stage) {
      pipeline.unwind(stage.$unwind)
    } else if ('$count' in stage) {
      pipeline.count(stage.$count)
    }
  }

  return pipeline
}
