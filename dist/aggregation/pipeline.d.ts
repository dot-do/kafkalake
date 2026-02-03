/**
 * Aggregation Pipeline Executor
 *
 * Executes MongoDB-style aggregation pipelines on KafkaLake messages.
 * Optimizes $match stages at the beginning for predicate pushdown.
 */
import type { KafkaLakeMessage, QueryFilter } from '../types.js';
import { type PipelineStage, type AggregateDocument } from './stages.js';
/**
 * Pipeline execution options
 */
export interface PipelineOptions {
    /** Maximum documents to process (before pipeline) */
    maxInputDocs?: number;
    /** Allow disk use for large aggregations (not yet implemented) */
    allowDiskUse?: boolean;
}
/**
 * Extract the first $match stage from pipeline if present
 * This allows for predicate pushdown optimization
 */
export declare function extractInitialMatch(pipeline: PipelineStage[]): {
    match?: QueryFilter;
    remainingPipeline: PipelineStage[];
};
/**
 * Convert a KafkaLake message to an aggregate document
 * Flattens _value into the document for easier field access
 */
export declare function messageToDocument<T>(msg: KafkaLakeMessage<T>): AggregateDocument;
/**
 * Execute an aggregation pipeline on documents
 */
export declare function executePipeline(docs: AggregateDocument[], pipeline: PipelineStage[]): AggregateDocument[];
/**
 * Aggregation Pipeline class for fluent API
 */
export declare class AggregationPipeline<T = unknown> {
    private stages;
    private messageFetcher;
    constructor(messageFetcher: () => AsyncIterable<KafkaLakeMessage<T>>);
    /**
     * Add a $match stage
     */
    match(filter: QueryFilter): AggregationPipeline<T>;
    /**
     * Add a $group stage
     */
    group(spec: {
        _id: unknown;
        [key: string]: unknown;
    }): AggregationPipeline<T>;
    /**
     * Add a $sort stage
     */
    sort(spec: Record<string, 1 | -1>): AggregationPipeline<T>;
    /**
     * Add a $limit stage
     */
    limit(n: number): AggregationPipeline<T>;
    /**
     * Add a $skip stage
     */
    skip(n: number): AggregationPipeline<T>;
    /**
     * Add a $project stage
     */
    project(spec: Record<string, 0 | 1 | unknown>): AggregationPipeline<T>;
    /**
     * Add a $unwind stage
     */
    unwind(path: string | {
        path: string;
        preserveNullAndEmptyArrays?: boolean;
    }): AggregationPipeline<T>;
    /**
     * Add a $count stage
     */
    count(fieldName: string): AggregationPipeline<T>;
    /**
     * Get the pipeline stages (for inspection/testing)
     */
    getStages(): PipelineStage[];
    /**
     * Execute the pipeline and return results
     */
    toArray(): Promise<AggregateDocument[]>;
    /**
     * Execute the pipeline and yield results as async iterator
     */
    [Symbol.asyncIterator](): AsyncIterator<AggregateDocument>;
}
/**
 * Create an aggregation pipeline from an array of stages
 */
export declare function createPipeline<T>(stages: PipelineStage[], messageFetcher: () => AsyncIterable<KafkaLakeMessage<T>>): AggregationPipeline<T>;
//# sourceMappingURL=pipeline.d.ts.map