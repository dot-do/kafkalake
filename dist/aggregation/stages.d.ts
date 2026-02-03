/**
 * Aggregation Pipeline Stages
 *
 * Implements MongoDB-style aggregation stages for analytics queries.
 */
import type { QueryFilter } from '../types.js';
/**
 * Document type for aggregation pipeline
 */
export type AggregateDocument = Record<string, unknown>;
/**
 * Stage executor function type
 */
export type StageExecutor = (docs: AggregateDocument[]) => AggregateDocument[];
/**
 * $match stage - filters documents
 */
export interface MatchStage {
    $match: QueryFilter;
}
/**
 * $group stage - groups documents and computes aggregations
 */
export interface GroupStage {
    $group: {
        _id: unknown;
        [key: string]: unknown;
    };
}
/**
 * $sort stage - sorts documents
 */
export interface SortStage {
    $sort: Record<string, 1 | -1>;
}
/**
 * $limit stage - limits output documents
 */
export interface LimitStage {
    $limit: number;
}
/**
 * $skip stage - skips documents
 */
export interface SkipStage {
    $skip: number;
}
/**
 * $project stage - reshapes documents
 */
export interface ProjectStage {
    $project: Record<string, 0 | 1 | unknown>;
}
/**
 * $unwind stage - deconstructs array field
 */
export interface UnwindStage {
    $unwind: string | {
        path: string;
        preserveNullAndEmptyArrays?: boolean;
    };
}
/**
 * $count stage - counts documents
 */
export interface CountStage {
    $count: string;
}
/**
 * Union of all stage types
 */
export type PipelineStage = MatchStage | GroupStage | SortStage | LimitStage | SkipStage | ProjectStage | UnwindStage | CountStage;
/**
 * Execute $match stage
 */
export declare function executeMatch(filter: QueryFilter): StageExecutor;
/**
 * Execute $group stage
 */
export declare function executeGroup(groupSpec: GroupStage['$group']): StageExecutor;
/**
 * Execute $sort stage
 */
export declare function executeSort(sortSpec: Record<string, 1 | -1>): StageExecutor;
/**
 * Execute $limit stage
 */
export declare function executeLimit(limit: number): StageExecutor;
/**
 * Execute $skip stage
 */
export declare function executeSkip(skip: number): StageExecutor;
/**
 * Execute $project stage
 */
export declare function executeProject(projectSpec: Record<string, 0 | 1 | unknown>): StageExecutor;
/**
 * Execute $unwind stage
 */
export declare function executeUnwind(unwindSpec: string | {
    path: string;
    preserveNullAndEmptyArrays?: boolean;
}): StageExecutor;
/**
 * Execute $count stage
 */
export declare function executeCount(fieldName: string): StageExecutor;
/**
 * Create a stage executor from a stage specification
 */
export declare function createStageExecutor(stage: PipelineStage): StageExecutor;
//# sourceMappingURL=stages.d.ts.map