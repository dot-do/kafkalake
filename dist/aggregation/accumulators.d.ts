/**
 * Aggregation Accumulators
 *
 * Implements MongoDB-style group accumulators for the aggregation pipeline.
 * These are used by $group stage to compute aggregated values.
 */
/**
 * Accumulator state for tracking aggregation values
 */
export interface AccumulatorState {
    /** Accumulated value */
    value: unknown;
    /** Count for avg calculation */
    count?: number;
    /** Sum for avg calculation */
    sum?: number;
    /** Array for $push accumulator */
    values?: unknown[];
}
/**
 * Accumulator factory creates initial state and update function
 */
export interface AccumulatorFactory {
    /** Create initial accumulator state */
    init(): AccumulatorState;
    /** Accumulate a new value */
    accumulate(state: AccumulatorState, value: unknown): AccumulatorState;
    /** Get final value from state */
    finalize(state: AccumulatorState): unknown;
}
/**
 * $sum accumulator - adds up numeric values
 */
export declare const sumAccumulator: AccumulatorFactory;
/**
 * $avg accumulator - computes average of numeric values
 */
export declare const avgAccumulator: AccumulatorFactory;
/**
 * $min accumulator - finds minimum value
 */
export declare const minAccumulator: AccumulatorFactory;
/**
 * $max accumulator - finds maximum value
 */
export declare const maxAccumulator: AccumulatorFactory;
/**
 * $count accumulator - counts documents
 */
export declare const countAccumulator: AccumulatorFactory;
/**
 * $first accumulator - keeps first value
 */
export declare const firstAccumulator: AccumulatorFactory;
/**
 * $last accumulator - keeps last value
 */
export declare const lastAccumulator: AccumulatorFactory;
/**
 * $push accumulator - collects values into an array
 */
export declare const pushAccumulator: AccumulatorFactory;
/**
 * $addToSet accumulator - collects unique values into an array
 */
export declare const addToSetAccumulator: AccumulatorFactory;
/**
 * Get accumulator factory by operator name
 */
export declare function getAccumulator(operator: string): AccumulatorFactory;
/**
 * Extract field path from expression
 * Handles "$fieldName" syntax
 */
export declare function extractFieldPath(expr: unknown): string | null;
/**
 * Get nested field value from document
 */
export declare function getFieldValue(doc: Record<string, unknown>, path: string): unknown;
/**
 * Evaluate an expression against a document
 * Supports field references ($field) and literal values
 */
export declare function evaluateExpression(expr: unknown, doc: Record<string, unknown>): unknown;
//# sourceMappingURL=accumulators.d.ts.map