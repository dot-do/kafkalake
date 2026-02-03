/**
 * Schema Registry for KafkaLake
 *
 * Provides optional schema validation for message payloads.
 * Includes an InMemorySchemaRegistry for local development and testing,
 * and utilities for deriving subject names from topics.
 *
 * @module schema-registry
 */
import type { SchemaRegistry, SchemaType, RegisteredSchema, CompatibilityMode, SchemaRegistryConfig } from '../types.js';
/**
 * Error thrown when a schema registry operation fails.
 */
export declare class SchemaRegistryError extends Error {
    constructor(message: string, options?: ErrorOptions);
}
/**
 * Error thrown when a message fails schema validation.
 */
export declare class SchemaValidationError extends SchemaRegistryError {
    /** The subject that the value was validated against */
    readonly subject: string;
    /** The schema version used for validation */
    readonly schemaVersion: number;
    constructor(subject: string, schemaVersion: number, message: string, options?: ErrorOptions);
}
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
export declare function validateJsonSchema(value: unknown, schema: Record<string, unknown>): boolean;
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
export declare class InMemorySchemaRegistry implements SchemaRegistry {
    /** Map of subject -> array of registered schemas (ordered by version) */
    private readonly schemas;
    /** Global auto-incrementing schema ID counter */
    private nextId;
    /** Default compatibility mode for all subjects */
    private readonly compatibility;
    constructor(options?: {
        compatibility?: CompatibilityMode;
    });
    register(subject: string, schema: unknown, schemaType?: SchemaType): Promise<RegisteredSchema>;
    validate(subject: string, value: unknown): Promise<boolean>;
    getSchema(subject: string, version: number): Promise<RegisteredSchema | null>;
    getLatestSchema(subject: string): Promise<RegisteredSchema | null>;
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
    private checkCompatibility;
}
/**
 * Derive the schema subject name from a topic name using the configured strategy.
 *
 * @param topic - Topic name
 * @param strategy - Subject name strategy from SchemaRegistryConfig
 * @returns The derived subject name
 */
export declare function deriveSubject(topic: string, strategy: SchemaRegistryConfig['subjectNameStrategy']): string;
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
export declare function validateWithRegistry(config: SchemaRegistryConfig, topic: string, value: unknown): Promise<void>;
//# sourceMappingURL=index.d.ts.map