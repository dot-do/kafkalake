/**
 * Schema Registry for KafkaLake
 *
 * Provides optional schema validation for message payloads.
 * Includes an InMemorySchemaRegistry for local development and testing,
 * and utilities for deriving subject names from topics.
 *
 * @module schema-registry
 */
// =============================================================================
// ERRORS
// =============================================================================
/**
 * Error thrown when a schema registry operation fails.
 */
export class SchemaRegistryError extends Error {
    constructor(message, options) {
        super(message, options);
        this.name = 'SchemaRegistryError';
    }
}
/**
 * Error thrown when a message fails schema validation.
 */
export class SchemaValidationError extends SchemaRegistryError {
    /** The subject that the value was validated against */
    subject;
    /** The schema version used for validation */
    schemaVersion;
    constructor(subject, schemaVersion, message, options) {
        super(message, options);
        this.name = 'SchemaValidationError';
        this.subject = subject;
        this.schemaVersion = schemaVersion;
    }
}
// =============================================================================
// JSON SCHEMA VALIDATION
// =============================================================================
/**
 * Validate a value against a JSON Schema definition.
 *
 * This is a lightweight validation implementation that covers the most common
 * JSON Schema keywords: type, required, properties, items, enum, const,
 * minimum, maximum, minLength, maxLength, pattern, and additionalProperties.
 *
 * For production use with complex schemas, consider using a full JSON Schema
 * validator library (e.g., ajv) wrapped in a custom SchemaRegistry implementation.
 *
 * @param value - The value to validate
 * @param schema - JSON Schema object
 * @returns True if the value matches the schema
 */
export function validateJsonSchema(value, schema) {
    // Handle boolean schemas
    if (typeof schema !== 'object' || schema === null) {
        return schema === true;
    }
    // Type check
    if ('type' in schema) {
        const expectedType = schema['type'];
        if (!matchesJsonType(value, expectedType)) {
            return false;
        }
    }
    // Enum check
    if ('enum' in schema) {
        const enumValues = schema['enum'];
        if (!enumValues.some(e => JSON.stringify(e) === JSON.stringify(value))) {
            return false;
        }
    }
    // Const check
    if ('const' in schema) {
        if (JSON.stringify(value) !== JSON.stringify(schema['const'])) {
            return false;
        }
    }
    // Numeric constraints
    if (typeof value === 'number') {
        if ('minimum' in schema && value < schema['minimum'])
            return false;
        if ('maximum' in schema && value > schema['maximum'])
            return false;
        if ('exclusiveMinimum' in schema && value <= schema['exclusiveMinimum'])
            return false;
        if ('exclusiveMaximum' in schema && value >= schema['exclusiveMaximum'])
            return false;
    }
    // String constraints
    if (typeof value === 'string') {
        if ('minLength' in schema && value.length < schema['minLength'])
            return false;
        if ('maxLength' in schema && value.length > schema['maxLength'])
            return false;
        if ('pattern' in schema) {
            const regex = new RegExp(schema['pattern']);
            if (!regex.test(value))
                return false;
        }
    }
    // Object validation
    if (typeof value === 'object' && value !== null && !Array.isArray(value)) {
        const obj = value;
        // Required fields
        if ('required' in schema) {
            const required = schema['required'];
            for (const field of required) {
                if (!(field in obj))
                    return false;
            }
        }
        // Property validation
        if ('properties' in schema) {
            const properties = schema['properties'];
            for (const [key, propSchema] of Object.entries(properties)) {
                if (key in obj) {
                    if (!validateJsonSchema(obj[key], propSchema))
                        return false;
                }
            }
        }
        // Additional properties check
        if ('additionalProperties' in schema && schema['additionalProperties'] === false) {
            const properties = schema['properties'];
            const allowedKeys = properties ? new Set(Object.keys(properties)) : new Set();
            for (const key of Object.keys(obj)) {
                if (!allowedKeys.has(key))
                    return false;
            }
        }
    }
    // Array validation
    if (Array.isArray(value)) {
        if ('items' in schema) {
            const itemSchema = schema['items'];
            for (const item of value) {
                if (!validateJsonSchema(item, itemSchema))
                    return false;
            }
        }
        if ('minItems' in schema && value.length < schema['minItems'])
            return false;
        if ('maxItems' in schema && value.length > schema['maxItems'])
            return false;
    }
    return true;
}
/**
 * Check if a value matches a JSON Schema type keyword.
 */
function matchesJsonType(value, expectedType) {
    switch (expectedType) {
        case 'string': return typeof value === 'string';
        case 'number': return typeof value === 'number' && isFinite(value);
        case 'integer': return typeof value === 'number' && Number.isInteger(value);
        case 'boolean': return typeof value === 'boolean';
        case 'null': return value === null;
        case 'array': return Array.isArray(value);
        case 'object': return typeof value === 'object' && value !== null && !Array.isArray(value);
        default: return true;
    }
}
// =============================================================================
// IN-MEMORY SCHEMA REGISTRY
// =============================================================================
/**
 * In-memory schema registry for local development and testing.
 *
 * Stores schemas in memory with full versioning and JSON Schema validation.
 * Schemas are lost when the process exits - use this for development only.
 *
 * @example Basic usage
 * ```typescript
 * const registry = new InMemorySchemaRegistry()
 *
 * // Register a schema
 * const registered = await registry.register('orders-value', {
 *   type: 'object',
 *   properties: {
 *     orderId: { type: 'string' },
 *     amount: { type: 'number' },
 *   },
 *   required: ['orderId', 'amount'],
 * })
 *
 * // Validate a message
 * const isValid = await registry.validate('orders-value', {
 *   orderId: 'ord-123',
 *   amount: 99.99,
 * })
 * // isValid === true
 * ```
 *
 * @example With compatibility mode
 * ```typescript
 * const registry = new InMemorySchemaRegistry({ compatibility: 'backward' })
 * ```
 */
export class InMemorySchemaRegistry {
    /** Map of subject -> array of registered schemas (ordered by version) */
    schemas = new Map();
    /** Global auto-incrementing schema ID counter */
    nextId = 1;
    /** Default compatibility mode for all subjects */
    compatibility;
    constructor(options) {
        this.compatibility = options?.compatibility ?? 'none';
    }
    async register(subject, schema, schemaType = 'json') {
        const existing = this.schemas.get(subject) ?? [];
        // Check if the schema is identical to the latest version
        if (existing.length > 0) {
            const latest = existing[existing.length - 1];
            if (JSON.stringify(latest.schema) === JSON.stringify(schema)) {
                return latest;
            }
        }
        // Check compatibility if there are existing schemas
        if (existing.length > 0 && this.compatibility !== 'none') {
            const latest = existing[existing.length - 1];
            this.checkCompatibility(latest.schema, schema);
        }
        const version = existing.length + 1;
        const registered = {
            id: this.nextId++,
            subject,
            version,
            schemaType,
            schema,
        };
        if (!this.schemas.has(subject)) {
            this.schemas.set(subject, []);
        }
        this.schemas.get(subject).push(registered);
        return registered;
    }
    async validate(subject, value) {
        const latest = await this.getLatestSchema(subject);
        if (!latest) {
            throw new SchemaRegistryError(`No schema registered for subject "${subject}"`);
        }
        if (latest.schemaType !== 'json') {
            throw new SchemaRegistryError(`InMemorySchemaRegistry only supports JSON Schema validation, got "${latest.schemaType}"`);
        }
        return validateJsonSchema(value, latest.schema);
    }
    async getSchema(subject, version) {
        const versions = this.schemas.get(subject);
        if (!versions || version < 1 || version > versions.length) {
            return null;
        }
        return versions[version - 1] ?? null;
    }
    async getLatestSchema(subject) {
        const versions = this.schemas.get(subject);
        if (!versions || versions.length === 0) {
            return null;
        }
        return versions[versions.length - 1] ?? null;
    }
    /**
     * Check compatibility between old and new schemas.
     *
     * This is a simplified compatibility check for JSON Schema:
     * - backward: new schema must accept everything old schema accepted
     *   (approximated by checking that new schema doesn't add required fields)
     * - forward: old schema must accept everything new schema accepts
     *   (approximated by checking that new schema doesn't remove required fields)
     * - full: both backward and forward compatible
     */
    checkCompatibility(oldSchema, newSchema) {
        if (typeof oldSchema !== 'object' || oldSchema === null)
            return;
        if (typeof newSchema !== 'object' || newSchema === null)
            return;
        const oldObj = oldSchema;
        const newObj = newSchema;
        const oldRequired = new Set(oldObj['required'] ?? []);
        const newRequired = new Set(newObj['required'] ?? []);
        if (this.compatibility === 'backward' || this.compatibility === 'full') {
            // New schema should not add new required fields (would break old data)
            for (const field of newRequired) {
                if (!oldRequired.has(field)) {
                    throw new SchemaRegistryError(`Backward compatibility violation: new schema adds required field "${field}"`);
                }
            }
        }
        if (this.compatibility === 'forward' || this.compatibility === 'full') {
            // New schema should not remove required fields (old producers still send them)
            for (const field of oldRequired) {
                if (!newRequired.has(field)) {
                    throw new SchemaRegistryError(`Forward compatibility violation: new schema removes required field "${field}"`);
                }
            }
        }
    }
}
// =============================================================================
// SUBJECT NAME STRATEGIES
// =============================================================================
/**
 * Derive the schema subject name from a topic name using the configured strategy.
 *
 * @param topic - Topic name
 * @param strategy - Subject name strategy from SchemaRegistryConfig
 * @returns The derived subject name
 */
export function deriveSubject(topic, strategy) {
    if (typeof strategy === 'function') {
        return strategy(topic);
    }
    switch (strategy) {
        case 'topic-key':
            return `${topic}-key`;
        case 'topic':
            return topic;
        case 'topic-value':
        default:
            return `${topic}-value`;
    }
}
/**
 * Validate a message value against the schema registry.
 *
 * This is the main entry point used by the produce path to validate
 * messages when schema registry is configured.
 *
 * @param config - Schema registry configuration
 * @param topic - Topic being produced to
 * @param value - Message value to validate
 * @throws SchemaValidationError if validation fails
 * @throws SchemaRegistryError if no schema is registered
 */
export async function validateWithRegistry(config, topic, value) {
    // Skip validation if disabled
    if (config.validateOnProduce === false) {
        return;
    }
    const subject = deriveSubject(topic, config.subjectNameStrategy);
    const latest = await config.registry.getLatestSchema(subject);
    if (!latest) {
        // No schema registered - skip validation silently
        return;
    }
    const isValid = await config.registry.validate(subject, value);
    if (!isValid) {
        throw new SchemaValidationError(subject, latest.version, `Message validation failed for subject "${subject}" (schema version ${latest.version})`);
    }
}
//# sourceMappingURL=index.js.map