/**
 * Aggregation Accumulators
 *
 * Implements MongoDB-style group accumulators for the aggregation pipeline.
 * These are used by $group stage to compute aggregated values.
 */
/**
 * $sum accumulator - adds up numeric values
 */
export const sumAccumulator = {
    init() {
        return { value: 0 };
    },
    accumulate(state, value) {
        const numValue = typeof value === 'number' ? value : 0;
        return { value: state.value + numValue };
    },
    finalize(state) {
        return state.value;
    },
};
/**
 * $avg accumulator - computes average of numeric values
 */
export const avgAccumulator = {
    init() {
        return { value: 0, count: 0, sum: 0 };
    },
    accumulate(state, value) {
        if (typeof value === 'number') {
            return {
                value: 0,
                count: (state.count ?? 0) + 1,
                sum: (state.sum ?? 0) + value,
            };
        }
        return state;
    },
    finalize(state) {
        const count = state.count ?? 0;
        if (count === 0)
            return null;
        return (state.sum ?? 0) / count;
    },
};
/**
 * $min accumulator - finds minimum value
 */
export const minAccumulator = {
    init() {
        return { value: undefined };
    },
    accumulate(state, value) {
        if (value === undefined || value === null)
            return state;
        if (state.value === undefined)
            return { value };
        if (typeof value === 'number' && typeof state.value === 'number') {
            return { value: Math.min(state.value, value) };
        }
        if (typeof value === 'string' && typeof state.value === 'string') {
            return { value: value < state.value ? value : state.value };
        }
        return state;
    },
    finalize(state) {
        return state.value ?? null;
    },
};
/**
 * $max accumulator - finds maximum value
 */
export const maxAccumulator = {
    init() {
        return { value: undefined };
    },
    accumulate(state, value) {
        if (value === undefined || value === null)
            return state;
        if (state.value === undefined)
            return { value };
        if (typeof value === 'number' && typeof state.value === 'number') {
            return { value: Math.max(state.value, value) };
        }
        if (typeof value === 'string' && typeof state.value === 'string') {
            return { value: value > state.value ? value : state.value };
        }
        return state;
    },
    finalize(state) {
        return state.value ?? null;
    },
};
/**
 * $count accumulator - counts documents
 */
export const countAccumulator = {
    init() {
        return { value: 0 };
    },
    accumulate(state) {
        return { value: state.value + 1 };
    },
    finalize(state) {
        return state.value;
    },
};
/**
 * $first accumulator - keeps first value
 */
export const firstAccumulator = {
    init() {
        return { value: undefined };
    },
    accumulate(state, value) {
        if (state.value === undefined) {
            return { value };
        }
        return state;
    },
    finalize(state) {
        return state.value ?? null;
    },
};
/**
 * $last accumulator - keeps last value
 */
export const lastAccumulator = {
    init() {
        return { value: undefined };
    },
    accumulate(state, value) {
        return { value };
    },
    finalize(state) {
        return state.value ?? null;
    },
};
/**
 * $push accumulator - collects values into an array
 */
export const pushAccumulator = {
    init() {
        return { value: [], values: [] };
    },
    accumulate(state, value) {
        const values = [...(state.values ?? []), value];
        return { value: values, values };
    },
    finalize(state) {
        return state.values ?? [];
    },
};
/**
 * $addToSet accumulator - collects unique values into an array
 */
export const addToSetAccumulator = {
    init() {
        return { value: new Set(), values: [] };
    },
    accumulate(state, value) {
        const set = state.value;
        const key = JSON.stringify(value);
        if (!set.has(key)) {
            const newSet = new Set(set);
            newSet.add(key);
            const values = [...(state.values ?? []), value];
            return { value: newSet, values };
        }
        return state;
    },
    finalize(state) {
        return state.values ?? [];
    },
};
/**
 * Get accumulator factory by operator name
 */
export function getAccumulator(operator) {
    switch (operator) {
        case '$sum':
            return sumAccumulator;
        case '$avg':
            return avgAccumulator;
        case '$min':
            return minAccumulator;
        case '$max':
            return maxAccumulator;
        case '$count':
            return countAccumulator;
        case '$first':
            return firstAccumulator;
        case '$last':
            return lastAccumulator;
        case '$push':
            return pushAccumulator;
        case '$addToSet':
            return addToSetAccumulator;
        default:
            throw new Error(`Unknown accumulator operator: ${operator}`);
    }
}
/**
 * Extract field path from expression
 * Handles "$fieldName" syntax
 */
export function extractFieldPath(expr) {
    if (typeof expr === 'string' && expr.startsWith('$')) {
        return expr.slice(1);
    }
    return null;
}
/**
 * Get nested field value from document
 */
export function getFieldValue(doc, path) {
    const parts = path.split('.');
    let value = doc;
    for (const part of parts) {
        if (value === null || value === undefined)
            return undefined;
        if (typeof value !== 'object')
            return undefined;
        value = value[part];
    }
    return value;
}
/**
 * Evaluate an expression against a document
 * Supports field references ($field) and literal values
 */
export function evaluateExpression(expr, doc) {
    const fieldPath = extractFieldPath(expr);
    if (fieldPath !== null) {
        return getFieldValue(doc, fieldPath);
    }
    return expr;
}
//# sourceMappingURL=accumulators.js.map