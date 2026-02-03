/**
 * Aggregation Pipeline Executor
 *
 * Executes MongoDB-style aggregation pipelines on KafkaLake messages.
 * Optimizes $match stages at the beginning for predicate pushdown.
 */
import { createStageExecutor, } from './stages.js';
/**
 * Extract the first $match stage from pipeline if present
 * This allows for predicate pushdown optimization
 */
export function extractInitialMatch(pipeline) {
    if (pipeline.length === 0) {
        return { remainingPipeline: [] };
    }
    const firstStage = pipeline[0];
    if ('$match' in firstStage) {
        return {
            match: firstStage.$match,
            remainingPipeline: pipeline.slice(1),
        };
    }
    return { remainingPipeline: pipeline };
}
/**
 * Convert a KafkaLake message to an aggregate document
 * Flattens _value into the document for easier field access
 */
export function messageToDocument(msg) {
    const doc = {
        _offset: msg._offset,
        _ts: msg._ts,
        _partition: msg._partition,
    };
    if (msg._key !== undefined) {
        doc._key = msg._key;
    }
    if (msg._headers !== undefined) {
        doc._headers = msg._headers;
    }
    // Flatten _value into document
    if (typeof msg._value === 'object' && msg._value !== null && !Array.isArray(msg._value)) {
        Object.assign(doc, msg._value);
    }
    else {
        doc._value = msg._value;
    }
    return doc;
}
/**
 * Execute an aggregation pipeline on documents
 */
export function executePipeline(docs, pipeline) {
    let result = docs;
    for (const stage of pipeline) {
        const executor = createStageExecutor(stage);
        result = executor(result);
    }
    return result;
}
/**
 * Aggregation Pipeline class for fluent API
 */
export class AggregationPipeline {
    stages = [];
    messageFetcher;
    constructor(messageFetcher) {
        this.messageFetcher = messageFetcher;
    }
    /**
     * Add a $match stage
     */
    match(filter) {
        this.stages.push({ $match: filter });
        return this;
    }
    /**
     * Add a $group stage
     */
    group(spec) {
        this.stages.push({ $group: spec });
        return this;
    }
    /**
     * Add a $sort stage
     */
    sort(spec) {
        this.stages.push({ $sort: spec });
        return this;
    }
    /**
     * Add a $limit stage
     */
    limit(n) {
        this.stages.push({ $limit: n });
        return this;
    }
    /**
     * Add a $skip stage
     */
    skip(n) {
        this.stages.push({ $skip: n });
        return this;
    }
    /**
     * Add a $project stage
     */
    project(spec) {
        this.stages.push({ $project: spec });
        return this;
    }
    /**
     * Add a $unwind stage
     */
    unwind(path) {
        this.stages.push({ $unwind: path });
        return this;
    }
    /**
     * Add a $count stage
     */
    count(fieldName) {
        this.stages.push({ $count: fieldName });
        return this;
    }
    /**
     * Get the pipeline stages (for inspection/testing)
     */
    getStages() {
        return [...this.stages];
    }
    /**
     * Execute the pipeline and return results
     */
    async toArray() {
        // Collect all messages
        const docs = [];
        for await (const msg of this.messageFetcher()) {
            docs.push(messageToDocument(msg));
        }
        // Execute pipeline
        return executePipeline(docs, this.stages);
    }
    /**
     * Execute the pipeline and yield results as async iterator
     */
    async *[Symbol.asyncIterator]() {
        const results = await this.toArray();
        for (const doc of results) {
            yield doc;
        }
    }
}
/**
 * Create an aggregation pipeline from an array of stages
 */
export function createPipeline(stages, messageFetcher) {
    const pipeline = new AggregationPipeline(messageFetcher);
    for (const stage of stages) {
        if ('$match' in stage) {
            pipeline.match(stage.$match);
        }
        else if ('$group' in stage) {
            pipeline.group(stage.$group);
        }
        else if ('$sort' in stage) {
            pipeline.sort(stage.$sort);
        }
        else if ('$limit' in stage) {
            pipeline.limit(stage.$limit);
        }
        else if ('$skip' in stage) {
            pipeline.skip(stage.$skip);
        }
        else if ('$project' in stage) {
            pipeline.project(stage.$project);
        }
        else if ('$unwind' in stage) {
            pipeline.unwind(stage.$unwind);
        }
        else if ('$count' in stage) {
            pipeline.count(stage.$count);
        }
    }
    return pipeline;
}
//# sourceMappingURL=pipeline.js.map