/**
 * Schema Registry types for KafkaLake
 *
 * Provides optional schema validation for message payloads on produce.
 * Supports schema versioning, compatibility checking, and pluggable
 * registry backends (in-memory for local dev, remote for production).
 */
/**
 * Supported schema types for message validation.
 */
export type SchemaType = 'json' | 'avro' | 'protobuf';
/**
 * Compatibility modes for schema evolution.
 *
 * Controls which schema changes are allowed when registering a new version:
 * - `none`: No compatibility checking (any change allowed)
 * - `backward`: New schema can read data written by the last schema
 * - `forward`: Last schema can read data written by the new schema
 * - `full`: Both backward and forward compatible
 */
export type CompatibilityMode = 'none' | 'backward' | 'forward' | 'full';
/**
 * A registered schema with metadata.
 *
 * Represents a specific version of a schema registered for a subject.
 * Subjects typically map to topic names (e.g., "orders-value").
 *
 * @example
 * ```typescript
 * const schema: RegisteredSchema = {
 *   id: 1,
 *   subject: 'orders-value',
 *   version: 1,
 *   schemaType: 'json',
 *   schema: {
 *     type: 'object',
 *     properties: {
 *       orderId: { type: 'string' },
 *       amount: { type: 'number' },
 *     },
 *     required: ['orderId', 'amount'],
 *   },
 * }
 * ```
 */
export interface RegisteredSchema {
    /** Unique schema ID (auto-assigned by registry) */
    id: number;
    /** Subject name (typically "{topic}-value" or "{topic}-key") */
    subject: string;
    /** Schema version within the subject (1-indexed) */
    version: number;
    /** Type of schema */
    schemaType: SchemaType;
    /** The schema definition (JSON Schema object, Avro schema, or Protobuf descriptor) */
    schema: unknown;
}
/**
 * Schema Registry interface for validating message schemas.
 *
 * Implementations manage schema registration, versioning, and validation.
 * The registry uses a subject-based naming convention where subjects typically
 * map to topic names with a suffix (e.g., "orders-value", "orders-key").
 *
 * @example Using with KafkaLake
 * ```typescript
 * import { createClient, InMemorySchemaRegistry } from '@dotdo/kafkalake'
 *
 * const registry = new InMemorySchemaRegistry()
 * await registry.register('orders-value', {
 *   type: 'object',
 *   properties: {
 *     orderId: { type: 'string' },
 *     amount: { type: 'number' },
 *   },
 *   required: ['orderId', 'amount'],
 * }, 'json')
 *
 * const client = createClient({
 *   schemaRegistry: { registry },
 * })
 * ```
 */
export interface SchemaRegistry {
    /**
     * Register a new schema version for a subject.
     *
     * If the schema is identical to the latest version, returns the existing
     * registration without creating a new version.
     *
     * @param subject - Subject name (e.g., "orders-value")
     * @param schema - Schema definition
     * @param schemaType - Type of schema (default: 'json')
     * @returns The registered schema with assigned ID and version
     * @throws SchemaRegistryError if compatibility check fails
     */
    register(subject: string, schema: unknown, schemaType?: SchemaType): Promise<RegisteredSchema>;
    /**
     * Validate a value against the latest schema for a subject.
     *
     * @param subject - Subject name to validate against
     * @param value - The value to validate
     * @returns True if valid, false if invalid
     * @throws SchemaRegistryError if no schema is registered for the subject
     */
    validate(subject: string, value: unknown): Promise<boolean>;
    /**
     * Get a specific schema by subject and version.
     *
     * @param subject - Subject name
     * @param version - Schema version (1-indexed)
     * @returns The registered schema, or null if not found
     */
    getSchema(subject: string, version: number): Promise<RegisteredSchema | null>;
    /**
     * Get the latest schema for a subject.
     *
     * @param subject - Subject name
     * @returns The latest registered schema, or null if no schemas registered
     */
    getLatestSchema(subject: string): Promise<RegisteredSchema | null>;
}
/**
 * Configuration for schema registry integration.
 *
 * Controls how the schema registry is used during produce operations.
 *
 * @example Validate on produce
 * ```typescript
 * const client = createClient({
 *   schemaRegistry: {
 *     registry: new InMemorySchemaRegistry(),
 *     subjectNameStrategy: 'topic-value',
 *   }
 * })
 * ```
 *
 * @example Custom subject naming
 * ```typescript
 * const client = createClient({
 *   schemaRegistry: {
 *     registry: myRegistry,
 *     subjectNameStrategy: (topic) => `${topic}-events`,
 *   }
 * })
 * ```
 */
export interface SchemaRegistryConfig {
    /** Schema registry implementation */
    registry: SchemaRegistry;
    /**
     * Strategy for deriving the subject name from a topic name.
     *
     * - `'topic-value'`: Uses `{topic}-value` as the subject (default)
     * - `'topic-key'`: Uses `{topic}-key` as the subject
     * - `'topic'`: Uses the topic name directly as the subject
     * - A custom function: receives topic name, returns subject name
     *
     * @default 'topic-value'
     */
    subjectNameStrategy?: 'topic-value' | 'topic-key' | 'topic' | ((topic: string) => string);
    /**
     * Whether to validate messages on produce.
     *
     * When true, every produce call validates the message value against
     * the latest schema registered for the derived subject. If validation
     * fails, the produce call throws a SchemaValidationError.
     *
     * @default true
     */
    validateOnProduce?: boolean;
}
//# sourceMappingURL=schema-registry-types.d.ts.map