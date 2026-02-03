/**
 * Deep semantic validation for aggregation pipelines.
 *
 * Validates stage names, $group accumulators, $sort values,
 * $limit/$skip values, and overall pipeline structure.
 */
/**
 * Validate an aggregation pipeline for semantic correctness.
 *
 * Checks:
 * - Pipeline is a non-empty array
 * - Each stage is an object with exactly one recognized stage key
 * - $match stages have valid query filters
 * - $group stages have _id and valid accumulators
 * - $sort values are 1 or -1
 * - $limit/$skip are positive/non-negative integers
 * - $project has valid projection values
 * - $unwind has a valid path string or config object
 * - $count has a non-empty string value
 *
 * @param pipeline - The aggregation pipeline to validate
 * @throws ValidationError if the pipeline is semantically invalid
 */
export declare function validatePipeline(pipeline: unknown): void;
//# sourceMappingURL=pipeline-validator.d.ts.map