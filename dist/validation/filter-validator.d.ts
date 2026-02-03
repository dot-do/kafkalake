/**
 * Deep semantic validation for MongoDB-style query filters.
 *
 * Validates operator names, operator value types, and nested
 * $and/$or/$not logical operator structure.
 */
/**
 * Validate a query filter object for semantic correctness.
 *
 * Checks:
 * - All operator names are recognized
 * - Operator value types are appropriate (e.g. $gt requires comparable)
 * - $and/$or/$nor are arrays of filter objects
 * - $not is an object with valid operators
 * - $in/$nin values are arrays
 * - $exists values are booleans
 * - $regex values are strings or RegExp
 *
 * @param filter - The filter object to validate
 * @param path - Optional path prefix for error messages (used in recursion)
 * @throws ValidationError if the filter is semantically invalid
 */
export declare function validateQueryFilter(filter: unknown, path?: string): void;
//# sourceMappingURL=filter-validator.d.ts.map