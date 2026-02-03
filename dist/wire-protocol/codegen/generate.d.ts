/**
 * Kafka Protocol Code Generator
 *
 * Reads Apache Kafka's official protocol message JSON definitions and generates
 * TypeScript code for parsing/serializing Kafka wire protocol messages.
 *
 * Usage:
 *   npx tsx src/wire-protocol/codegen/generate.ts
 *
 * The generator:
 * 1. Parses Kafka message JSON schema format
 * 2. Generates TypeScript interfaces for each message type
 * 3. Generates serialize/deserialize functions
 * 4. Handles versioning (different field sets per API version)
 */
/**
 * Represents a field in a Kafka message schema
 */
export interface KafkaField {
    name: string;
    type: string;
    versions: string;
    nullableVersions?: string;
    default?: string;
    about?: string;
    ignorable?: boolean;
    mapKey?: boolean;
    entityType?: string;
    tag?: number;
    taggedVersions?: string;
    fields?: KafkaField[];
    flexibleVersions?: string;
}
/**
 * Represents a complete Kafka message schema
 */
export interface KafkaMessageSchema {
    apiKey: number;
    type: 'request' | 'response';
    name: string;
    validVersions: string;
    flexibleVersions?: string;
    listeners?: string[];
    fields: KafkaField[];
    commonStructs?: KafkaStruct[];
    latestVersionUnstable?: boolean;
}
/**
 * Common struct definition
 */
export interface KafkaStruct {
    name: string;
    versions: string;
    fields: KafkaField[];
}
/**
 * Parse a version string like "0+", "3-5", "0-2", etc.
 */
export declare function parseVersionRange(versionStr: string): {
    min: number;
    max: number | null;
};
/**
 * Check if a version is within a version range
 */
export declare function isVersionInRange(version: number, range: {
    min: number;
    max: number | null;
}): boolean;
/**
 * Get all valid versions from a version string
 */
export declare function getValidVersions(validVersions: string, limit?: number): number[];
/**
 * Map Kafka primitive types to TypeScript types
 */
export declare function kafkaTypeToTs(kafkaType: string): string;
/**
 * Get the default value for a Kafka type
 */
export declare function getDefaultValue(field: KafkaField): string;
/**
 * Generate the complete TypeScript file for a message schema
 */
export declare function generateMessageFile(schema: KafkaMessageSchema): string;
/**
 * Generate the buffer utilities file
 */
export declare function generateBufferFile(): string;
/**
 * Generate request/response header types
 */
export declare function generateHeaderFile(): string;
/**
 * Generate the index file that exports all generated types
 */
export declare function generateIndexFile(messageNames: string[]): string;
/**
 * Main entry point for the generator
 */
export declare function generate(outputDir: string): Promise<void>;
//# sourceMappingURL=generate.d.ts.map