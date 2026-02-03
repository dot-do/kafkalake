/**
 * Shared filter matching utilities for KafkaLake
 *
 * These functions implement MongoDB-style query filter matching used across:
 * - local/index.ts - for in-memory filtering
 * - webhook/index.ts - for message filtering before delivery
 * - partition/index.ts - for real-time message filtering
 *
 * Supports all comparison operators:
 * - $eq, $ne: Equality comparisons
 * - $gt, $gte, $lt, $lte: Numeric/bigint comparisons
 * - $in, $nin: Array membership tests
 * - $exists: Field existence check
 * - $regex: Regular expression matching
 */
import { isComparable, safeGreaterThan, safeGreaterThanOrEqual, safeLessThan, safeLessThanOrEqual, } from './type-guards.js';
/**
 * Known system fields that are stored as typed columns in Parquet.
 * These are handled by predicate pushdown at the message level, not value level.
 */
const SYSTEM_FIELDS = new Set(['_offset', '_ts', '_partition', '_key']);
/**
 * Check if a value matches a MongoDB-style filter
 *
 * Filters on the value object's fields. Returns false for non-object values.
 *
 * Note: Only true system fields (_offset, _ts, _partition, _key) are skipped.
 * CDC fields like _op and _seq are value fields and should be matched.
 *
 * @param value - The value to check (typically a message _value)
 * @param filter - MongoDB-style filter to apply
 * @returns True if the value matches all filter conditions
 *
 * @example
 * ```typescript
 * matchesValueFilter({ action: 'click', count: 5 }, { action: 'click' }) // true
 * matchesValueFilter({ count: 10 }, { count: { $gt: 5 } }) // true
 * matchesValueFilter({ status: 'active' }, { status: { $in: ['active', 'pending'] } }) // true
 * matchesValueFilter({ _op: 'insert' }, { _op: 'insert' }) // true (CDC field)
 * ```
 */
export function matchesValueFilter(value, filter) {
    // Handle empty filter - matches everything
    if (Object.keys(filter).length === 0) {
        return true;
    }
    // Handle top-level logical operators
    if ('$and' in filter) {
        const conditions = filter.$and;
        if (conditions.length === 0)
            return true; // Empty $and matches all
        return conditions.every((cond) => matchesValueFilter(value, cond));
    }
    if ('$or' in filter) {
        const conditions = filter.$or;
        if (conditions.length === 0)
            return false; // Empty $or matches nothing
        return conditions.some((cond) => matchesValueFilter(value, cond));
    }
    if ('$not' in filter) {
        const condition = filter.$not;
        return !matchesValueFilter(value, condition);
    }
    // Non-object values cannot be filtered (except for empty filter and top-level logical ops)
    if (typeof value !== 'object' || value === null) {
        return false;
    }
    const obj = value;
    for (const [key, condition] of Object.entries(filter)) {
        // Skip only known system fields - they're handled by predicate pushdown, not value matching
        // CDC fields like _op and _seq are value fields and should be matched here
        if (SYSTEM_FIELDS.has(key)) {
            continue;
        }
        // Get field value, supporting dot notation for nested access
        const fieldValue = getNestedValue(obj, key);
        if (!matchesCondition(fieldValue, condition)) {
            return false;
        }
    }
    return true;
}
/**
 * Get a nested value from an object using dot notation
 * Supports array index access like "arr.0.field"
 */
function getNestedValue(obj, path) {
    const parts = path.split('.');
    let current = obj;
    for (const part of parts) {
        if (current === null || current === undefined) {
            return undefined;
        }
        if (typeof current === 'object') {
            // Check for array index access
            const index = parseInt(part, 10);
            if (Array.isArray(current) && !isNaN(index)) {
                current = current[index];
            }
            else {
                current = current[part];
            }
        }
        else {
            return undefined;
        }
    }
    return current;
}
/**
 * Check if a message matches a MongoDB-style filter
 *
 * Supports filtering on both:
 * - System fields: _offset, _ts, _partition, _key
 * - Value fields: any field in message._value
 *
 * @param message - KafkaLake message to check
 * @param filter - Optional MongoDB-style filter (returns true if undefined)
 * @returns True if the message matches all filter conditions
 *
 * @example
 * ```typescript
 * matchesMessageFilter(message, { _offset: { $gte: 100n } }) // true if offset >= 100
 * matchesMessageFilter(message, { _partition: 0, action: 'click' }) // filter on both
 * matchesMessageFilter(message, undefined) // always true
 * ```
 */
export function matchesMessageFilter(message, filter) {
    // No filter means match all
    if (!filter)
        return true;
    // Handle empty filter
    if (Object.keys(filter).length === 0) {
        return true;
    }
    const value = message._value;
    for (const [key, condition] of Object.entries(filter)) {
        // Handle system fields
        let fieldValue;
        if (key === '_offset') {
            fieldValue = message._offset;
        }
        else if (key === '_ts') {
            fieldValue = message._ts;
        }
        else if (key === '_partition') {
            fieldValue = message._partition;
        }
        else if (key === '_key') {
            fieldValue = message._key;
        }
        else {
            // For non-system fields, check the _value object
            if (typeof value !== 'object' || value === null) {
                // Can't access field on non-object value
                return false;
            }
            fieldValue = value[key];
        }
        if (!matchesCondition(fieldValue, condition)) {
            return false;
        }
    }
    return true;
}
/**
 * Check if a field value matches a condition
 *
 * The condition can be:
 * - A direct value (equality check)
 * - An operator object with $eq, $ne, $gt, $gte, $lt, $lte, $in, $nin, $exists, $regex,
 *   $not, $elemMatch, $all, $size, $type
 *
 * @param fieldValue - The actual field value from the object
 * @param condition - Direct value or operator object
 * @returns True if the field value matches the condition
 */
function matchesCondition(fieldValue, condition) {
    // Check if condition is an operator object (not array, not null, is object)
    if (typeof condition === 'object' && condition !== null && !Array.isArray(condition)) {
        const ops = condition;
        // Check if this looks like an operator object (has at least one $ key)
        const hasOperator = Object.keys(ops).some(k => k.startsWith('$'));
        if (hasOperator) {
            // Handle $not operator (field-level negation)
            if ('$not' in ops) {
                const negatedCondition = ops.$not;
                return !matchesCondition(fieldValue, negatedCondition);
            }
            // Process each operator
            if ('$eq' in ops && fieldValue !== ops.$eq)
                return false;
            if ('$ne' in ops && fieldValue === ops.$ne)
                return false;
            if ('$gt' in ops) {
                if (!isComparable(fieldValue) || !isComparable(ops.$gt))
                    return false;
                if (!safeGreaterThan(fieldValue, ops.$gt))
                    return false;
            }
            if ('$gte' in ops) {
                if (!isComparable(fieldValue) || !isComparable(ops.$gte))
                    return false;
                if (!safeGreaterThanOrEqual(fieldValue, ops.$gte))
                    return false;
            }
            if ('$lt' in ops) {
                if (!isComparable(fieldValue) || !isComparable(ops.$lt))
                    return false;
                if (!safeLessThan(fieldValue, ops.$lt))
                    return false;
            }
            if ('$lte' in ops) {
                if (!isComparable(fieldValue) || !isComparable(ops.$lte))
                    return false;
                if (!safeLessThanOrEqual(fieldValue, ops.$lte))
                    return false;
            }
            if ('$in' in ops) {
                const arr = ops.$in;
                if (!arr.includes(fieldValue))
                    return false;
            }
            if ('$nin' in ops) {
                const arr = ops.$nin;
                if (arr.includes(fieldValue))
                    return false;
            }
            if ('$exists' in ops) {
                const exists = fieldValue !== undefined;
                if (ops.$exists !== exists)
                    return false;
            }
            if ('$regex' in ops) {
                const regex = new RegExp(ops.$regex);
                if (!regex.test(String(fieldValue)))
                    return false;
            }
            // Array operators
            if ('$elemMatch' in ops) {
                if (!Array.isArray(fieldValue))
                    return false;
                const elemCondition = ops.$elemMatch;
                const matches = fieldValue.some((elem) => {
                    // elemMatch can match primitive values or objects
                    if (typeof elem === 'object' && elem !== null) {
                        return matchesValueFilter(elem, elemCondition);
                    }
                    // For primitive arrays, check each operator in elemCondition against the element
                    return Object.entries(elemCondition).every(([opKey, opVal]) => {
                        if (opKey.startsWith('$')) {
                            return matchesCondition(elem, { [opKey]: opVal });
                        }
                        return elem === opVal;
                    });
                });
                if (!matches)
                    return false;
            }
            if ('$all' in ops) {
                if (!Array.isArray(fieldValue))
                    return false;
                const requiredValues = ops.$all;
                const allPresent = requiredValues.every((required) => fieldValue.includes(required));
                if (!allPresent)
                    return false;
            }
            if ('$size' in ops) {
                if (!Array.isArray(fieldValue))
                    return false;
                if (fieldValue.length !== ops.$size)
                    return false;
            }
            // Type checking
            if ('$type' in ops) {
                const expectedType = ops.$type;
                const actualType = getValueType(fieldValue);
                if (!matchesType(actualType, expectedType))
                    return false;
            }
            return true;
        }
    }
    // Direct equality check (non-operator condition)
    return fieldValue === condition;
}
/**
 * Get the type name for a value (MongoDB-style type names)
 */
function getValueType(value) {
    if (value === null)
        return 'null';
    if (value === undefined)
        return 'undefined';
    if (typeof value === 'string')
        return 'string';
    if (typeof value === 'number')
        return 'number';
    if (typeof value === 'boolean')
        return 'bool';
    if (typeof value === 'bigint')
        return 'bigint';
    if (Array.isArray(value))
        return 'array';
    if (value instanceof Date)
        return 'date';
    if (typeof value === 'object')
        return 'object';
    return typeof value;
}
/**
 * BSON type numbers to type names mapping
 * See: https://www.mongodb.com/docs/manual/reference/bson-types/
 */
const BSON_TYPE_MAP = {
    1: 'number', // double
    2: 'string',
    3: 'object',
    4: 'array',
    8: 'bool',
    10: 'null',
    16: 'number', // int32
    18: 'bigint', // int64/long
};
/**
 * Type aliases for compatibility
 */
const TYPE_ALIASES = {
    long: 'bigint',
    int: 'number',
    double: 'number',
    boolean: 'bool',
};
/**
 * Check if actual type matches expected type (string name or BSON number)
 */
function matchesType(actualType, expectedType) {
    // Handle BSON type numbers
    if (typeof expectedType === 'number') {
        const mappedType = BSON_TYPE_MAP[expectedType];
        return mappedType === actualType;
    }
    // Handle string type names
    if (typeof expectedType === 'string') {
        // Check aliases first
        const resolvedExpected = TYPE_ALIASES[expectedType] ?? expectedType;
        return actualType === resolvedExpected;
    }
    return false;
}
//# sourceMappingURL=filter-utils.js.map