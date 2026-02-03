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
import * as fs from 'fs';
import * as path from 'path';
import { fileURLToPath } from 'url';
const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
// ============================================================================
// Version Range Parsing
// ============================================================================
/**
 * Parse a version string like "0+", "3-5", "0-2", etc.
 */
export function parseVersionRange(versionStr) {
    if (!versionStr || versionStr === 'none') {
        return { min: -1, max: -1 };
    }
    const trimmed = versionStr.trim();
    // Handle "X+" format (X and later)
    if (trimmed.endsWith('+')) {
        const min = parseInt(trimmed.slice(0, -1), 10);
        return { min, max: null }; // null means "no upper limit"
    }
    // Handle "X-Y" format (X through Y inclusive)
    if (trimmed.includes('-')) {
        const [minStr, maxStr] = trimmed.split('-');
        return { min: parseInt(minStr ?? '0', 10), max: parseInt(maxStr ?? '0', 10) };
    }
    // Single version number
    const version = parseInt(trimmed, 10);
    return { min: version, max: version };
}
/**
 * Check if a version is within a version range
 */
export function isVersionInRange(version, range) {
    if (range.min < 0)
        return false;
    if (version < range.min)
        return false;
    if (range.max !== null && version > range.max)
        return false;
    return true;
}
/**
 * Get all valid versions from a version string
 */
export function getValidVersions(validVersions, limit = 100) {
    const range = parseVersionRange(validVersions);
    const versions = [];
    const max = range.max ?? Math.min(range.min + 20, limit); // Reasonable upper bound
    for (let v = range.min; v <= max && v < limit; v++) {
        versions.push(v);
    }
    return versions;
}
// ============================================================================
// Type Mapping
// ============================================================================
/**
 * Check if a type is a primitive Kafka type
 */
function isPrimitiveType(type) {
    const primitives = ['bool', 'int8', 'int16', 'uint16', 'int32', 'uint32', 'int64', 'uint64', 'float64', 'string', 'bytes', 'uuid', 'records'];
    return primitives.includes(type);
}
/**
 * Map Kafka primitive types to TypeScript types
 */
export function kafkaTypeToTs(kafkaType) {
    // Handle array types
    if (kafkaType.startsWith('[]')) {
        const innerType = kafkaType.slice(2);
        // Check if it's a primitive or a struct
        const mappedInner = kafkaTypeToTs(innerType);
        return `${mappedInner}[]`;
    }
    switch (kafkaType) {
        case 'bool':
            return 'boolean';
        case 'int8':
        case 'int16':
        case 'uint16':
        case 'int32':
        case 'uint32':
            return 'number';
        case 'int64':
        case 'uint64':
            return 'bigint';
        case 'float64':
            return 'number';
        case 'string':
            return 'string';
        case 'bytes':
            return 'Uint8Array';
        case 'uuid':
            return 'string'; // UUID as string
        case 'records':
            return 'Uint8Array'; // Raw record batches
        default:
            // Assume it's a struct type
            return kafkaType;
    }
}
/**
 * Get the default value for a Kafka type
 */
export function getDefaultValue(field) {
    if (field.default !== undefined) {
        const def = field.default;
        if (def === 'null')
            return 'null';
        if (def === 'true')
            return 'true';
        if (def === 'false')
            return 'false';
        if (def === '')
            return "''";
        if (def === "''")
            return "''";
        // Numeric defaults
        const num = parseInt(def, 10);
        if (!isNaN(num)) {
            if (field.type === 'int64' || field.type === 'uint64') {
                return `BigInt(${num})`;
            }
            return def;
        }
        return `'${def}'`;
    }
    // Default defaults based on type
    switch (field.type) {
        case 'bool':
            return 'false';
        case 'int8':
        case 'int16':
        case 'uint16':
        case 'int32':
        case 'uint32':
        case 'float64':
            return '0';
        case 'int64':
        case 'uint64':
            return 'BigInt(0)';
        case 'string':
            return "''";
        case 'bytes':
        case 'records':
            return 'new Uint8Array(0)';
        case 'uuid':
            return "'00000000-0000-0000-0000-000000000000'";
        default:
            if (field.type.startsWith('[]')) {
                return '[]';
            }
            // Struct types - return empty object placeholder
            return `{} as ${field.type}`;
    }
}
/**
 * Get the default value for serialization (inline, for undefined checks)
 */
function getDefaultValueForSerializer(field) {
    const baseType = field.type.startsWith('[]') ? field.type.slice(2) : field.type;
    if (field.default !== undefined) {
        const def = field.default;
        if (def === 'null')
            return "''"; // For strings, use empty string as fallback
        if (def === 'true')
            return 'true';
        if (def === 'false')
            return 'false';
        if (def === '')
            return "''";
        if (def === "''")
            return "''";
        const num = parseInt(def, 10);
        if (!isNaN(num)) {
            if (baseType === 'int64' || baseType === 'uint64') {
                return `BigInt(${num})`;
            }
            return def;
        }
        return `'${def}'`;
    }
    // Default defaults based on type
    switch (baseType) {
        case 'bool':
            return 'false';
        case 'int8':
        case 'int16':
        case 'uint16':
        case 'int32':
        case 'uint32':
        case 'float64':
            return '0';
        case 'int64':
        case 'uint64':
            return 'BigInt(0)';
        case 'string':
            return "''";
        case 'bytes':
        case 'records':
            return 'new Uint8Array(0)';
        case 'uuid':
            return "'00000000-0000-0000-0000-000000000000'";
        default:
            if (field.type.startsWith('[]')) {
                return '[]';
            }
            return `{} as ${baseType}`;
    }
}
// ============================================================================
// Code Generation Helpers
// ============================================================================
/**
 * Convert PascalCase to camelCase
 */
function toCamelCase(str) {
    return str.charAt(0).toLowerCase() + str.slice(1);
}
/**
 * Get fields available at a specific version
 */
function getFieldsForVersion(fields, version) {
    return fields.filter(field => {
        const range = parseVersionRange(field.versions);
        return isVersionInRange(version, range);
    });
}
/**
 * Check if a field is nullable at a specific version
 */
function isNullableAtVersion(field, version) {
    if (!field.nullableVersions)
        return false;
    const range = parseVersionRange(field.nullableVersions);
    return isVersionInRange(version, range);
}
/**
 * Check if a field is a tagged field at a specific version
 */
function isTaggedAtVersion(field, version) {
    if (field.tag === undefined || !field.taggedVersions)
        return false;
    const range = parseVersionRange(field.taggedVersions);
    return isVersionInRange(version, range);
}
/**
 * Check if a version uses flexible encoding
 */
function isFlexibleVersion(schema, version) {
    if (!schema.flexibleVersions)
        return false;
    const range = parseVersionRange(schema.flexibleVersions);
    return isVersionInRange(version, range);
}
// ============================================================================
// Interface Generation
// ============================================================================
/**
 * Check if a field is available from version 0
 */
function isFieldAvailableFromVersionZero(field) {
    const range = parseVersionRange(field.versions);
    return range.min === 0;
}
/**
 * Generate TypeScript interface for a struct
 */
function generateStructInterface(structName, fields, indent = '') {
    const lines = [];
    lines.push(`${indent}export interface ${structName} {`);
    for (const field of fields) {
        const tsType = kafkaTypeToTs(field.type);
        // Field is optional if: ignorable, tagged, or not available from version 0
        const optional = field.ignorable || field.tag !== undefined || !isFieldAvailableFromVersionZero(field) ? '?' : '';
        const comment = field.about ? ` /** ${field.about} */` : '';
        lines.push(`${indent}  ${toCamelCase(field.name)}${optional}: ${tsType}${comment}`);
    }
    lines.push(`${indent}}`);
    return lines.join('\n');
}
/**
 * Collect all nested struct types from fields
 */
function collectNestedStructs(fields, collected = new Map()) {
    for (const field of fields) {
        // Check if it's an array of structs
        if (field.type.startsWith('[]') && field.fields) {
            const structName = field.type.slice(2);
            if (!collected.has(structName)) {
                collected.set(structName, field.fields);
                collectNestedStructs(field.fields, collected);
            }
        }
        // Check if it's a direct struct reference with nested fields
        else if (field.fields && !isPrimitiveType(field.type)) {
            if (!collected.has(field.type)) {
                collected.set(field.type, field.fields);
                collectNestedStructs(field.fields, collected);
            }
        }
    }
    return collected;
}
/**
 * Generate all interfaces for a message schema
 */
function generateInterfaces(schema) {
    const lines = [];
    // Add header comment
    lines.push(`/**`);
    lines.push(` * ${schema.name}`);
    lines.push(` * API Key: ${schema.apiKey}`);
    lines.push(` * Valid Versions: ${schema.validVersions}`);
    if (schema.flexibleVersions) {
        lines.push(` * Flexible Versions: ${schema.flexibleVersions}`);
    }
    lines.push(` */`);
    lines.push('');
    // Collect all nested structs
    const nestedStructs = collectNestedStructs(schema.fields);
    // Add common structs if present
    if (schema.commonStructs) {
        for (const struct of schema.commonStructs) {
            collectNestedStructs(struct.fields, nestedStructs);
        }
    }
    // Generate nested struct interfaces first
    for (const [structName, structFields] of nestedStructs) {
        lines.push(generateStructInterface(structName, structFields));
        lines.push('');
    }
    // Generate common struct interfaces
    if (schema.commonStructs) {
        for (const struct of schema.commonStructs) {
            lines.push(generateStructInterface(struct.name, struct.fields));
            lines.push('');
        }
    }
    // Generate main message interface
    lines.push(generateStructInterface(schema.name, schema.fields));
    return lines.join('\n');
}
// ============================================================================
// Serialization Code Generation
// ============================================================================
/**
 * Generate primitive serializer call
 */
function generatePrimitiveSerializer(type, accessor, flexible) {
    switch (type) {
        case 'bool':
            return `buffer.writeInt8(${accessor} ? 1 : 0)`;
        case 'int8':
            return `buffer.writeInt8(${accessor})`;
        case 'int16':
            return `buffer.writeInt16(${accessor})`;
        case 'uint16':
            return `buffer.writeUInt16(${accessor})`;
        case 'int32':
            return `buffer.writeInt32(${accessor})`;
        case 'uint32':
            return `buffer.writeUInt32(${accessor})`;
        case 'int64':
            return `buffer.writeInt64(${accessor})`;
        case 'uint64':
            return `buffer.writeUInt64(${accessor})`;
        case 'float64':
            return `buffer.writeFloat64(${accessor})`;
        case 'string':
            return flexible
                ? `writeCompactString(buffer, ${accessor})`
                : `writeString(buffer, ${accessor})`;
        case 'bytes':
        case 'records':
            return flexible
                ? `writeCompactBytes(buffer, ${accessor})`
                : `writeBytes(buffer, ${accessor})`;
        case 'uuid':
            return `writeUuid(buffer, ${accessor})`;
        default:
            // Struct type
            return `serialize${type}(buffer, ${accessor}, version)`;
    }
}
/**
 * Generate nullable primitive serializer call
 */
function generateNullablePrimitiveSerializer(type, accessor, flexible) {
    switch (type) {
        case 'string':
            return flexible
                ? `writeCompactNullableString(buffer, ${accessor})`
                : `writeNullableString(buffer, ${accessor})`;
        case 'bytes':
        case 'records':
            return flexible
                ? `writeCompactNullableBytes(buffer, ${accessor})`
                : `writeNullableBytes(buffer, ${accessor})`;
        default:
            return generatePrimitiveSerializer(type, accessor, flexible);
    }
}
/**
 * Generate serialization code for a field
 */
function generateFieldSerializer(field, version, flexible, varName) {
    const lines = [];
    const accessor = `${varName}.${toCamelCase(field.name)}`;
    const isNullable = isNullableAtVersion(field, version);
    // Field is optional if not available from version 0
    const isOptional = !isFieldAvailableFromVersionZero(field);
    const baseType = field.type.startsWith('[]') ? field.type.slice(2) : field.type;
    const isArray = field.type.startsWith('[]');
    // For optional fields that might be undefined, provide a default value
    const safeAccessor = isOptional ? `(${accessor} ?? ${getDefaultValueForSerializer(field)})` : accessor;
    if (isArray) {
        const useCompact = flexible;
        if (isNullable) {
            lines.push(`    if (${accessor} === null || ${accessor} === undefined) {`);
            lines.push(`      ${useCompact ? 'writeCompactNullableArrayLength(buffer, null)' : 'buffer.writeInt32(-1)'}`);
            lines.push(`    } else {`);
            lines.push(`      ${useCompact ? `writeCompactArrayLength(buffer, ${accessor}.length)` : `buffer.writeInt32(${accessor}.length)`}`);
            lines.push(`      for (const item of ${accessor}) {`);
            if (isPrimitiveType(baseType)) {
                lines.push(`        ${generatePrimitiveSerializer(baseType, 'item', flexible)}`);
            }
            else {
                lines.push(`        serialize${baseType}(buffer, item, version)`);
            }
            lines.push(`      }`);
            lines.push(`    }`);
        }
        else {
            lines.push(`    ${useCompact ? `writeCompactArrayLength(buffer, ${safeAccessor}.length)` : `buffer.writeInt32(${safeAccessor}.length)`}`);
            lines.push(`    for (const item of ${safeAccessor}) {`);
            if (isPrimitiveType(baseType)) {
                lines.push(`      ${generatePrimitiveSerializer(baseType, 'item', flexible)}`);
            }
            else {
                lines.push(`      serialize${baseType}(buffer, item, version)`);
            }
            lines.push(`    }`);
        }
    }
    else {
        if (isNullable && (baseType === 'string' || baseType === 'bytes' || baseType === 'records')) {
            lines.push(`    ${generateNullablePrimitiveSerializer(baseType, accessor, flexible)}`);
        }
        else {
            lines.push(`    ${generatePrimitiveSerializer(baseType, safeAccessor, flexible)}`);
        }
    }
    return lines.join('\n');
}
// ============================================================================
// Deserialization Code Generation
// ============================================================================
/**
 * Generate primitive deserializer call
 */
function generatePrimitiveDeserializer(type, flexible) {
    switch (type) {
        case 'bool':
            return `buffer.readInt8() !== 0`;
        case 'int8':
            return `buffer.readInt8()`;
        case 'int16':
            return `buffer.readInt16()`;
        case 'uint16':
            return `buffer.readUInt16()`;
        case 'int32':
            return `buffer.readInt32()`;
        case 'uint32':
            return `buffer.readUInt32()`;
        case 'int64':
            return `buffer.readInt64()`;
        case 'uint64':
            return `buffer.readUInt64()`;
        case 'float64':
            return `buffer.readFloat64()`;
        case 'string':
            return flexible ? `readCompactString(buffer)` : `readString(buffer)`;
        case 'bytes':
        case 'records':
            return flexible ? `readCompactBytes(buffer)` : `readBytes(buffer)`;
        case 'uuid':
            return `readUuid(buffer)`;
        default:
            // Struct type
            return `deserialize${type}(buffer, version)`;
    }
}
/**
 * Generate nullable primitive deserializer call
 */
function generateNullablePrimitiveDeserializer(type, flexible) {
    switch (type) {
        case 'string':
            return flexible ? `readCompactNullableString(buffer)` : `readNullableString(buffer)`;
        case 'bytes':
        case 'records':
            return flexible ? `readCompactNullableBytes(buffer)` : `readNullableBytes(buffer)`;
        default:
            return generatePrimitiveDeserializer(type, flexible);
    }
}
/**
 * Generate deserialization code for a field
 */
function generateFieldDeserializer(field, version, flexible) {
    const lines = [];
    const fieldName = toCamelCase(field.name);
    const isNullable = isNullableAtVersion(field, version);
    const baseType = field.type.startsWith('[]') ? field.type.slice(2) : field.type;
    const isArray = field.type.startsWith('[]');
    if (isArray) {
        const useCompact = flexible;
        if (isNullable) {
            lines.push(`    const ${fieldName}Length = ${useCompact ? 'readCompactNullableArrayLength(buffer)' : 'buffer.readInt32()'}`);
            lines.push(`    let ${fieldName}: ${kafkaTypeToTs(field.type)} | null = null`);
            lines.push(`    if (${fieldName}Length !== null && ${fieldName}Length >= 0) {`);
            lines.push(`      ${fieldName} = []`);
            lines.push(`      for (let i = 0; i < ${fieldName}Length; i++) {`);
            if (isPrimitiveType(baseType)) {
                lines.push(`        ${fieldName}.push(${generatePrimitiveDeserializer(baseType, flexible)})`);
            }
            else {
                lines.push(`        ${fieldName}.push(deserialize${baseType}(buffer, version))`);
            }
            lines.push(`      }`);
            lines.push(`    }`);
        }
        else {
            lines.push(`    const ${fieldName}Length = ${useCompact ? 'readCompactArrayLength(buffer)' : 'buffer.readInt32()'}`);
            lines.push(`    const ${fieldName}: ${kafkaTypeToTs(field.type)} = []`);
            lines.push(`    for (let i = 0; i < ${fieldName}Length; i++) {`);
            if (isPrimitiveType(baseType)) {
                lines.push(`      ${fieldName}.push(${generatePrimitiveDeserializer(baseType, flexible)})`);
            }
            else {
                lines.push(`      ${fieldName}.push(deserialize${baseType}(buffer, version))`);
            }
            lines.push(`    }`);
        }
    }
    else {
        if (isNullable && (baseType === 'string' || baseType === 'bytes' || baseType === 'records')) {
            lines.push(`    const ${fieldName} = ${generateNullablePrimitiveDeserializer(baseType, flexible)}`);
        }
        else {
            lines.push(`    const ${fieldName} = ${generatePrimitiveDeserializer(baseType, flexible)}`);
        }
    }
    return lines.join('\n');
}
// ============================================================================
// Full Message Serializer/Deserializer Generation
// ============================================================================
/**
 * Generate serializer function for a message
 */
function generateSerializer(schema) {
    const lines = [];
    const versions = getValidVersions(schema.validVersions);
    lines.push(`/**`);
    lines.push(` * Serialize ${schema.name} to binary format`);
    lines.push(` */`);
    lines.push(`export function serialize${schema.name}(buffer: KafkaBuffer, message: ${schema.name}, version: number): void {`);
    // Version switch
    lines.push(`  switch (version) {`);
    for (const version of versions) {
        const flexible = isFlexibleVersion(schema, version);
        const fieldsForVersion = getFieldsForVersion(schema.fields, version);
        const regularFields = fieldsForVersion.filter(f => !isTaggedAtVersion(f, version));
        lines.push(`    case ${version}: {`);
        // Serialize regular fields
        for (const field of regularFields) {
            lines.push(generateFieldSerializer(field, version, flexible, 'message'));
        }
        // Handle tagged fields in flexible versions
        if (flexible) {
            lines.push(`      // Write tagged fields (empty for now - tagged fields not yet serialized)`);
            lines.push(`      writeTaggedFields(buffer, [])`);
        }
        lines.push(`      break`);
        lines.push(`    }`);
    }
    lines.push(`    default:`);
    lines.push(`      throw new Error(\`Unsupported ${schema.name} version: \${version}\`)`);
    lines.push(`  }`);
    lines.push(`}`);
    return lines.join('\n');
}
/**
 * Generate deserializer function for a message
 */
function generateDeserializer(schema) {
    const lines = [];
    const versions = getValidVersions(schema.validVersions);
    lines.push(`/**`);
    lines.push(` * Deserialize ${schema.name} from binary format`);
    lines.push(` */`);
    lines.push(`export function deserialize${schema.name}(buffer: KafkaBuffer, version: number): ${schema.name} {`);
    // Version switch
    lines.push(`  switch (version) {`);
    for (const version of versions) {
        const flexible = isFlexibleVersion(schema, version);
        const fieldsForVersion = getFieldsForVersion(schema.fields, version);
        const regularFields = fieldsForVersion.filter(f => !isTaggedAtVersion(f, version));
        lines.push(`    case ${version}: {`);
        // Deserialize regular fields
        for (const field of regularFields) {
            lines.push(generateFieldDeserializer(field, version, flexible));
        }
        // Handle tagged fields in flexible versions
        if (flexible) {
            lines.push(`      // Read tagged fields (ignored for now)`);
            lines.push(`      readTaggedFields(buffer)`);
        }
        // Construct return object
        const allFieldNames = regularFields.map(f => toCamelCase(f.name));
        lines.push(`      return {`);
        for (const name of allFieldNames) {
            lines.push(`        ${name},`);
        }
        lines.push(`      }`);
        lines.push(`    }`);
    }
    lines.push(`    default:`);
    lines.push(`      throw new Error(\`Unsupported ${schema.name} version: \${version}\`)`);
    lines.push(`  }`);
    lines.push(`}`);
    return lines.join('\n');
}
// ============================================================================
// Nested Struct Serializer/Deserializer Generation
// ============================================================================
/**
 * Generate serializer for a nested struct
 */
function generateStructSerializer(structName, fields, flexibleVersions) {
    const lines = [];
    lines.push(`/**`);
    lines.push(` * Serialize ${structName} to binary format`);
    lines.push(` */`);
    lines.push(`export function serialize${structName}(buffer: KafkaBuffer, struct: ${structName}, version: number): void {`);
    for (const field of fields) {
        const fieldRange = parseVersionRange(field.versions);
        const hasVersionCondition = fieldRange.min > 0 || fieldRange.max !== null;
        const flexible = flexibleVersions !== undefined;
        const fieldName = toCamelCase(field.name);
        const accessor = `struct.${fieldName}`;
        const baseType = field.type.startsWith('[]') ? field.type.slice(2) : field.type;
        const isArray = field.type.startsWith('[]');
        if (hasVersionCondition) {
            const conditions = [];
            if (fieldRange.min > 0)
                conditions.push(`version >= ${fieldRange.min}`);
            if (fieldRange.max !== null)
                conditions.push(`version <= ${fieldRange.max}`);
            lines.push(`  if (${conditions.join(' && ')}) {`);
            if (isArray) {
                lines.push(`    ${flexible ? `writeCompactArrayLength(buffer, ${accessor}.length)` : `buffer.writeInt32(${accessor}.length)`}`);
                lines.push(`    for (const item of ${accessor}) {`);
                if (isPrimitiveType(baseType)) {
                    lines.push(`      ${generatePrimitiveSerializer(baseType, 'item', flexible)}`);
                }
                else {
                    lines.push(`      serialize${baseType}(buffer, item, version)`);
                }
                lines.push(`    }`);
            }
            else {
                lines.push(`    ${generatePrimitiveSerializer(baseType, accessor, flexible)}`);
            }
            lines.push(`  }`);
        }
        else {
            if (isArray) {
                lines.push(`  ${flexible ? `writeCompactArrayLength(buffer, ${accessor}.length)` : `buffer.writeInt32(${accessor}.length)`}`);
                lines.push(`  for (const item of ${accessor}) {`);
                if (isPrimitiveType(baseType)) {
                    lines.push(`    ${generatePrimitiveSerializer(baseType, 'item', flexible)}`);
                }
                else {
                    lines.push(`    serialize${baseType}(buffer, item, version)`);
                }
                lines.push(`  }`);
            }
            else {
                lines.push(`  ${generatePrimitiveSerializer(baseType, accessor, flexible)}`);
            }
        }
    }
    lines.push(`}`);
    return lines.join('\n');
}
/**
 * Generate deserializer for a nested struct
 */
function generateStructDeserializer(structName, fields, flexibleVersions) {
    const lines = [];
    lines.push(`/**`);
    lines.push(` * Deserialize ${structName} from binary format`);
    lines.push(` */`);
    lines.push(`export function deserialize${structName}(buffer: KafkaBuffer, version: number): ${structName} {`);
    // Declare all fields with defaults
    for (const field of fields) {
        const fieldName = toCamelCase(field.name);
        const tsType = kafkaTypeToTs(field.type);
        const defaultVal = getDefaultValue(field);
        lines.push(`  let ${fieldName}: ${tsType} = ${defaultVal}`);
    }
    lines.push('');
    for (const field of fields) {
        const fieldRange = parseVersionRange(field.versions);
        const hasVersionCondition = fieldRange.min > 0 || fieldRange.max !== null;
        const flexible = flexibleVersions !== undefined;
        const fieldName = toCamelCase(field.name);
        const baseType = field.type.startsWith('[]') ? field.type.slice(2) : field.type;
        const isArray = field.type.startsWith('[]');
        if (hasVersionCondition) {
            const conditions = [];
            if (fieldRange.min > 0)
                conditions.push(`version >= ${fieldRange.min}`);
            if (fieldRange.max !== null)
                conditions.push(`version <= ${fieldRange.max}`);
            lines.push(`  if (${conditions.join(' && ')}) {`);
            if (isArray) {
                lines.push(`    const ${fieldName}Length = ${flexible ? 'readCompactArrayLength(buffer)' : 'buffer.readInt32()'}`);
                lines.push(`    ${fieldName} = []`);
                lines.push(`    for (let i = 0; i < ${fieldName}Length; i++) {`);
                if (isPrimitiveType(baseType)) {
                    lines.push(`      ${fieldName}.push(${generatePrimitiveDeserializer(baseType, flexible)})`);
                }
                else {
                    lines.push(`      ${fieldName}.push(deserialize${baseType}(buffer, version))`);
                }
                lines.push(`    }`);
            }
            else {
                lines.push(`    ${fieldName} = ${generatePrimitiveDeserializer(baseType, flexible)}`);
            }
            lines.push(`  }`);
        }
        else {
            if (isArray) {
                lines.push(`  const ${fieldName}Length = ${flexible ? 'readCompactArrayLength(buffer)' : 'buffer.readInt32()'}`);
                lines.push(`  ${fieldName} = []`);
                lines.push(`  for (let i = 0; i < ${fieldName}Length; i++) {`);
                if (isPrimitiveType(baseType)) {
                    lines.push(`    ${fieldName}.push(${generatePrimitiveDeserializer(baseType, flexible)})`);
                }
                else {
                    lines.push(`    ${fieldName}.push(deserialize${baseType}(buffer, version))`);
                }
                lines.push(`  }`);
            }
            else {
                lines.push(`  ${fieldName} = ${generatePrimitiveDeserializer(baseType, flexible)}`);
            }
        }
    }
    const allFieldNames = fields.map(f => toCamelCase(f.name));
    lines.push('');
    lines.push(`  return {`);
    for (const name of allFieldNames) {
        lines.push(`    ${name},`);
    }
    lines.push(`  }`);
    lines.push(`}`);
    return lines.join('\n');
}
// ============================================================================
// Full File Generation
// ============================================================================
/**
 * Generate the complete TypeScript file for a message schema
 */
export function generateMessageFile(schema) {
    const lines = [];
    // File header
    lines.push(`/**`);
    lines.push(` * Generated Kafka Protocol Types: ${schema.name}`);
    lines.push(` * `);
    lines.push(` * DO NOT EDIT - This file is generated by src/wire-protocol/codegen/generate.ts`);
    lines.push(` * `);
    lines.push(` * API Key: ${schema.apiKey}`);
    lines.push(` * Type: ${schema.type}`);
    lines.push(` * Valid Versions: ${schema.validVersions}`);
    if (schema.flexibleVersions) {
        lines.push(` * Flexible Versions: ${schema.flexibleVersions}`);
    }
    lines.push(` */`);
    lines.push('');
    // Import buffer utilities
    lines.push(`import {`);
    lines.push(`  KafkaBuffer,`);
    lines.push(`  writeString,`);
    lines.push(`  readString,`);
    lines.push(`  writeNullableString,`);
    lines.push(`  readNullableString,`);
    lines.push(`  writeCompactString,`);
    lines.push(`  readCompactString,`);
    lines.push(`  writeCompactNullableString,`);
    lines.push(`  readCompactNullableString,`);
    lines.push(`  writeBytes,`);
    lines.push(`  readBytes,`);
    lines.push(`  writeNullableBytes,`);
    lines.push(`  readNullableBytes,`);
    lines.push(`  writeCompactBytes,`);
    lines.push(`  readCompactBytes,`);
    lines.push(`  writeCompactNullableBytes,`);
    lines.push(`  readCompactNullableBytes,`);
    lines.push(`  writeCompactArrayLength,`);
    lines.push(`  readCompactArrayLength,`);
    lines.push(`  writeCompactNullableArrayLength,`);
    lines.push(`  readCompactNullableArrayLength,`);
    lines.push(`  writeTaggedFields,`);
    lines.push(`  readTaggedFields,`);
    lines.push(`  writeUuid,`);
    lines.push(`  readUuid,`);
    lines.push(`} from './buffer.js'`);
    lines.push('');
    // Export constants - use full name to avoid duplicates between Request/Response
    lines.push(`/** API Key for ${schema.name} */`);
    lines.push(`export const ${schema.name.replace(/([a-z])([A-Z])/g, '$1_$2').toUpperCase()}_API_KEY = ${schema.apiKey}`);
    lines.push('');
    // Generate interfaces
    lines.push(generateInterfaces(schema));
    lines.push('');
    // Collect and generate nested struct serializers/deserializers
    const nestedStructs = collectNestedStructs(schema.fields);
    for (const [structName, structFields] of nestedStructs) {
        lines.push(generateStructSerializer(structName, structFields, schema.flexibleVersions));
        lines.push('');
        lines.push(generateStructDeserializer(structName, structFields, schema.flexibleVersions));
        lines.push('');
    }
    // Generate main message serializer/deserializer
    lines.push(generateSerializer(schema));
    lines.push('');
    lines.push(generateDeserializer(schema));
    return lines.join('\n');
}
// ============================================================================
// Buffer Utilities File Generation
// ============================================================================
/**
 * Generate the buffer utilities file
 */
export function generateBufferFile() {
    return `/**
 * Kafka Wire Protocol Buffer Utilities
 *
 * DO NOT EDIT - This file is generated by src/wire-protocol/codegen/generate.ts
 *
 * Provides low-level binary serialization/deserialization for Kafka protocol.
 * Supports both legacy and flexible (compact) encoding formats.
 */

/**
 * Tagged field for flexible protocol versions
 */
export interface TaggedField {
  tag: number
  data: Uint8Array
}

/**
 * Buffer class for reading/writing Kafka wire protocol messages
 */
export class KafkaBuffer {
  private view: DataView
  private buffer: ArrayBuffer
  private offset: number = 0

  constructor(data?: Uint8Array | ArrayBuffer | number) {
    if (data instanceof Uint8Array) {
      // Create a copy of the data to avoid issues with SharedArrayBuffer
      this.buffer = new ArrayBuffer(data.byteLength)
      new Uint8Array(this.buffer).set(data)
      this.view = new DataView(this.buffer)
    } else if (data instanceof ArrayBuffer) {
      this.buffer = data
      this.view = new DataView(this.buffer)
    } else {
      // Allocate new buffer with specified size or default
      const size = typeof data === 'number' ? data : 4096
      this.buffer = new ArrayBuffer(size)
      this.view = new DataView(this.buffer)
    }
  }

  /** Get current read/write position */
  get position(): number {
    return this.offset
  }

  /** Set read/write position */
  set position(value: number) {
    this.offset = value
  }

  /** Get remaining bytes to read */
  get remaining(): number {
    return this.buffer.byteLength - this.offset
  }

  /** Get buffer as Uint8Array */
  toBytes(): Uint8Array {
    return new Uint8Array(this.buffer, 0, this.offset)
  }

  /** Ensure buffer has enough capacity, growing if needed */
  private ensureCapacity(bytes: number): void {
    const needed = this.offset + bytes
    if (needed <= this.buffer.byteLength) return

    // Grow by at least 2x or to needed size
    const newSize = Math.max(this.buffer.byteLength * 2, needed)
    const newBuffer = new ArrayBuffer(newSize)
    new Uint8Array(newBuffer).set(new Uint8Array(this.buffer))
    this.buffer = newBuffer
    this.view = new DataView(this.buffer)
  }

  // ========== Primitive Writers ==========

  writeInt8(value: number): void {
    this.ensureCapacity(1)
    this.view.setInt8(this.offset, value)
    this.offset += 1
  }

  writeInt16(value: number): void {
    this.ensureCapacity(2)
    this.view.setInt16(this.offset, value, false) // Big-endian
    this.offset += 2
  }

  writeUInt16(value: number): void {
    this.ensureCapacity(2)
    this.view.setUint16(this.offset, value, false)
    this.offset += 2
  }

  writeInt32(value: number): void {
    this.ensureCapacity(4)
    this.view.setInt32(this.offset, value, false)
    this.offset += 4
  }

  writeUInt32(value: number): void {
    this.ensureCapacity(4)
    this.view.setUint32(this.offset, value, false)
    this.offset += 4
  }

  writeInt64(value: bigint): void {
    this.ensureCapacity(8)
    this.view.setBigInt64(this.offset, value, false)
    this.offset += 8
  }

  writeUInt64(value: bigint): void {
    this.ensureCapacity(8)
    this.view.setBigUint64(this.offset, value, false)
    this.offset += 8
  }

  writeFloat64(value: number): void {
    this.ensureCapacity(8)
    this.view.setFloat64(this.offset, value, false)
    this.offset += 8
  }

  writeBytes(data: Uint8Array): void {
    this.ensureCapacity(data.length)
    new Uint8Array(this.buffer, this.offset).set(data)
    this.offset += data.length
  }

  // ========== Primitive Readers ==========

  readInt8(): number {
    const value = this.view.getInt8(this.offset)
    this.offset += 1
    return value
  }

  readInt16(): number {
    const value = this.view.getInt16(this.offset, false)
    this.offset += 2
    return value
  }

  readUInt16(): number {
    const value = this.view.getUint16(this.offset, false)
    this.offset += 2
    return value
  }

  readInt32(): number {
    const value = this.view.getInt32(this.offset, false)
    this.offset += 4
    return value
  }

  readUInt32(): number {
    const value = this.view.getUint32(this.offset, false)
    this.offset += 4
    return value
  }

  readInt64(): bigint {
    const value = this.view.getBigInt64(this.offset, false)
    this.offset += 8
    return value
  }

  readUInt64(): bigint {
    const value = this.view.getBigUint64(this.offset, false)
    this.offset += 8
    return value
  }

  readFloat64(): number {
    const value = this.view.getFloat64(this.offset, false)
    this.offset += 8
    return value
  }

  readBytes(length: number): Uint8Array {
    const data = new Uint8Array(this.buffer, this.offset, length)
    this.offset += length
    return data.slice() // Return a copy
  }

  // ========== Varint Support (for compact/flexible encoding) ==========

  writeUnsignedVarint(value: number): void {
    while ((value & ~0x7f) !== 0) {
      this.writeInt8((value & 0x7f) | 0x80)
      value >>>= 7
    }
    this.writeInt8(value)
  }

  readUnsignedVarint(): number {
    let value = 0
    let shift = 0
    let byte: number
    do {
      byte = this.readInt8()
      value |= (byte & 0x7f) << shift
      shift += 7
    } while ((byte & 0x80) !== 0)
    return value >>> 0 // Ensure unsigned
  }

  writeSignedVarint(value: number): void {
    // ZigZag encode
    this.writeUnsignedVarint((value << 1) ^ (value >> 31))
  }

  readSignedVarint(): number {
    const unsigned = this.readUnsignedVarint()
    // ZigZag decode
    return (unsigned >>> 1) ^ -(unsigned & 1)
  }
}

// ========== String Encoding/Decoding ==========

const textEncoder = new TextEncoder()
const textDecoder = new TextDecoder('utf-8')

/** Write a non-nullable string (legacy format: INT16 length + UTF8 bytes) */
export function writeString(buffer: KafkaBuffer, value: string): void {
  const bytes = textEncoder.encode(value)
  buffer.writeInt16(bytes.length)
  buffer.writeBytes(bytes)
}

/** Read a non-nullable string (legacy format) */
export function readString(buffer: KafkaBuffer): string {
  const length = buffer.readInt16()
  if (length < 0) {
    throw new Error('Unexpected null string in non-nullable field')
  }
  const bytes = buffer.readBytes(length)
  return textDecoder.decode(bytes)
}

/** Write a nullable string (legacy format) */
export function writeNullableString(buffer: KafkaBuffer, value: string | null): void {
  if (value === null) {
    buffer.writeInt16(-1)
  } else {
    writeString(buffer, value)
  }
}

/** Read a nullable string (legacy format) */
export function readNullableString(buffer: KafkaBuffer): string | null {
  const length = buffer.readInt16()
  if (length < 0) {
    return null
  }
  const bytes = buffer.readBytes(length)
  return textDecoder.decode(bytes)
}

/** Write a non-nullable string (compact format: UNSIGNED_VARINT length+1 + UTF8 bytes) */
export function writeCompactString(buffer: KafkaBuffer, value: string): void {
  const bytes = textEncoder.encode(value)
  buffer.writeUnsignedVarint(bytes.length + 1)
  buffer.writeBytes(bytes)
}

/** Read a non-nullable string (compact format) */
export function readCompactString(buffer: KafkaBuffer): string {
  const length = buffer.readUnsignedVarint() - 1
  if (length < 0) {
    throw new Error('Unexpected null string in non-nullable field')
  }
  const bytes = buffer.readBytes(length)
  return textDecoder.decode(bytes)
}

/** Write a nullable string (compact format) */
export function writeCompactNullableString(buffer: KafkaBuffer, value: string | null | undefined): void {
  if (value === null || value === undefined) {
    buffer.writeUnsignedVarint(0)
  } else {
    writeCompactString(buffer, value)
  }
}

/** Read a nullable string (compact format) */
export function readCompactNullableString(buffer: KafkaBuffer): string | null {
  const length = buffer.readUnsignedVarint() - 1
  if (length < 0) {
    return null
  }
  const bytes = buffer.readBytes(length)
  return textDecoder.decode(bytes)
}

// ========== Bytes Encoding/Decoding ==========

/** Write non-nullable bytes (legacy format: INT32 length + bytes) */
export function writeBytes(buffer: KafkaBuffer, value: Uint8Array): void {
  buffer.writeInt32(value.length)
  buffer.writeBytes(value)
}

/** Read non-nullable bytes (legacy format) */
export function readBytes(buffer: KafkaBuffer): Uint8Array {
  const length = buffer.readInt32()
  if (length < 0) {
    throw new Error('Unexpected null bytes in non-nullable field')
  }
  return buffer.readBytes(length)
}

/** Write nullable bytes (legacy format) */
export function writeNullableBytes(buffer: KafkaBuffer, value: Uint8Array | null): void {
  if (value === null) {
    buffer.writeInt32(-1)
  } else {
    writeBytes(buffer, value)
  }
}

/** Read nullable bytes (legacy format) */
export function readNullableBytes(buffer: KafkaBuffer): Uint8Array | null {
  const length = buffer.readInt32()
  if (length < 0) {
    return null
  }
  return buffer.readBytes(length)
}

/** Write non-nullable bytes (compact format) */
export function writeCompactBytes(buffer: KafkaBuffer, value: Uint8Array): void {
  buffer.writeUnsignedVarint(value.length + 1)
  buffer.writeBytes(value)
}

/** Read non-nullable bytes (compact format) */
export function readCompactBytes(buffer: KafkaBuffer): Uint8Array {
  const length = buffer.readUnsignedVarint() - 1
  if (length < 0) {
    throw new Error('Unexpected null bytes in non-nullable field')
  }
  return buffer.readBytes(length)
}

/** Write nullable bytes (compact format) */
export function writeCompactNullableBytes(buffer: KafkaBuffer, value: Uint8Array | null | undefined): void {
  if (value === null || value === undefined) {
    buffer.writeUnsignedVarint(0)
  } else {
    writeCompactBytes(buffer, value)
  }
}

/** Read nullable bytes (compact format) */
export function readCompactNullableBytes(buffer: KafkaBuffer): Uint8Array | null {
  const length = buffer.readUnsignedVarint() - 1
  if (length < 0) {
    return null
  }
  return buffer.readBytes(length)
}

// ========== Array Length Encoding/Decoding ==========

/** Write compact array length */
export function writeCompactArrayLength(buffer: KafkaBuffer, length: number): void {
  buffer.writeUnsignedVarint(length + 1)
}

/** Read compact array length */
export function readCompactArrayLength(buffer: KafkaBuffer): number {
  return buffer.readUnsignedVarint() - 1
}

/** Write compact nullable array length */
export function writeCompactNullableArrayLength(buffer: KafkaBuffer, length: number | null): void {
  if (length === null) {
    buffer.writeUnsignedVarint(0)
  } else {
    buffer.writeUnsignedVarint(length + 1)
  }
}

/** Read compact nullable array length */
export function readCompactNullableArrayLength(buffer: KafkaBuffer): number | null {
  const length = buffer.readUnsignedVarint() - 1
  return length < 0 ? null : length
}

// ========== UUID Encoding/Decoding ==========

/** Write UUID (128-bit value as two 64-bit integers) */
export function writeUuid(buffer: KafkaBuffer, uuid: string): void {
  // Parse UUID string (xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx)
  const hex = uuid.replace(/-/g, '')
  const high = BigInt('0x' + hex.slice(0, 16))
  const low = BigInt('0x' + hex.slice(16, 32))
  buffer.writeInt64(high)
  buffer.writeInt64(low)
}

/** Read UUID (128-bit value as two 64-bit integers) */
export function readUuid(buffer: KafkaBuffer): string {
  const high = buffer.readInt64()
  const low = buffer.readInt64()

  // Handle negative bigints by converting to unsigned hex
  const toHex = (n: bigint): string => {
    if (n < BigInt(0)) {
      // Convert to unsigned 64-bit
      return (n + BigInt('0x10000000000000000')).toString(16).padStart(16, '0')
    }
    return n.toString(16).padStart(16, '0')
  }

  const highHex = toHex(high)
  const lowHex = toHex(low)

  return [
    highHex.slice(0, 8),
    highHex.slice(8, 12),
    highHex.slice(12, 16),
    lowHex.slice(0, 4),
    lowHex.slice(4, 16),
  ].join('-')
}

// ========== Tagged Fields (Flexible Versions) ==========

/** Write tagged fields */
export function writeTaggedFields(buffer: KafkaBuffer, fields: TaggedField[]): void {
  // Sort by tag
  const sorted = [...fields].sort((a, b) => a.tag - b.tag)

  // Write number of tagged fields
  buffer.writeUnsignedVarint(sorted.length)

  // Write each tagged field
  for (const field of sorted) {
    buffer.writeUnsignedVarint(field.tag)
    buffer.writeUnsignedVarint(field.data.length)
    buffer.writeBytes(field.data)
  }
}

/** Read tagged fields */
export function readTaggedFields(buffer: KafkaBuffer): TaggedField[] {
  const count = buffer.readUnsignedVarint()
  const fields: TaggedField[] = []

  for (let i = 0; i < count; i++) {
    const tag = buffer.readUnsignedVarint()
    const length = buffer.readUnsignedVarint()
    const data = buffer.readBytes(length)
    fields.push({ tag, data })
  }

  return fields
}
`;
}
// ============================================================================
// Request Header Generation
// ============================================================================
/**
 * Generate request/response header types
 */
export function generateHeaderFile() {
    return `/**
 * Kafka Protocol Request/Response Headers
 *
 * DO NOT EDIT - This file is generated by src/wire-protocol/codegen/generate.ts
 */

import {
  KafkaBuffer,
  writeString,
  readString,
  writeCompactString,
  readCompactString,
  writeNullableString,
  readNullableString,
  writeTaggedFields,
  readTaggedFields,
} from './buffer.js'

/**
 * Request Header v0-v1 (non-flexible)
 */
export interface RequestHeaderV0 {
  apiKey: number
  apiVersion: number
  correlationId: number
  clientId: string | null
}

/**
 * Request Header v2 (flexible)
 */
export interface RequestHeaderV2 {
  apiKey: number
  apiVersion: number
  correlationId: number
  clientId: string | null
}

/**
 * Response Header v0 (non-flexible)
 */
export interface ResponseHeaderV0 {
  correlationId: number
}

/**
 * Response Header v1 (flexible)
 */
export interface ResponseHeaderV1 {
  correlationId: number
}

/**
 * Serialize request header v0/v1
 */
export function serializeRequestHeaderV0(buffer: KafkaBuffer, header: RequestHeaderV0): void {
  buffer.writeInt16(header.apiKey)
  buffer.writeInt16(header.apiVersion)
  buffer.writeInt32(header.correlationId)
  writeNullableString(buffer, header.clientId)
}

/**
 * Deserialize request header v0/v1
 */
export function deserializeRequestHeaderV0(buffer: KafkaBuffer): RequestHeaderV0 {
  return {
    apiKey: buffer.readInt16(),
    apiVersion: buffer.readInt16(),
    correlationId: buffer.readInt32(),
    clientId: readNullableString(buffer),
  }
}

/**
 * Serialize request header v2 (flexible)
 */
export function serializeRequestHeaderV2(buffer: KafkaBuffer, header: RequestHeaderV2): void {
  buffer.writeInt16(header.apiKey)
  buffer.writeInt16(header.apiVersion)
  buffer.writeInt32(header.correlationId)
  writeNullableString(buffer, header.clientId)
  writeTaggedFields(buffer, [])
}

/**
 * Deserialize request header v2 (flexible)
 */
export function deserializeRequestHeaderV2(buffer: KafkaBuffer): RequestHeaderV2 {
  const header: RequestHeaderV2 = {
    apiKey: buffer.readInt16(),
    apiVersion: buffer.readInt16(),
    correlationId: buffer.readInt32(),
    clientId: readNullableString(buffer),
  }
  readTaggedFields(buffer) // Consume but ignore for now
  return header
}

/**
 * Serialize response header v0
 */
export function serializeResponseHeaderV0(buffer: KafkaBuffer, header: ResponseHeaderV0): void {
  buffer.writeInt32(header.correlationId)
}

/**
 * Deserialize response header v0
 */
export function deserializeResponseHeaderV0(buffer: KafkaBuffer): ResponseHeaderV0 {
  return {
    correlationId: buffer.readInt32(),
  }
}

/**
 * Serialize response header v1 (flexible)
 */
export function serializeResponseHeaderV1(buffer: KafkaBuffer, header: ResponseHeaderV1): void {
  buffer.writeInt32(header.correlationId)
  writeTaggedFields(buffer, [])
}

/**
 * Deserialize response header v1 (flexible)
 */
export function deserializeResponseHeaderV1(buffer: KafkaBuffer): ResponseHeaderV1 {
  const header: ResponseHeaderV1 = {
    correlationId: buffer.readInt32(),
  }
  readTaggedFields(buffer) // Consume but ignore for now
  return header
}

/**
 * API key to name mapping
 */
export const API_KEYS: Record<number, string> = {
  0: 'Produce',
  1: 'Fetch',
  2: 'ListOffsets',
  3: 'Metadata',
  4: 'LeaderAndIsr',
  5: 'StopReplica',
  6: 'UpdateMetadata',
  7: 'ControlledShutdown',
  8: 'OffsetCommit',
  9: 'OffsetFetch',
  10: 'FindCoordinator',
  11: 'JoinGroup',
  12: 'Heartbeat',
  13: 'LeaveGroup',
  14: 'SyncGroup',
  15: 'DescribeGroups',
  16: 'ListGroups',
  17: 'SaslHandshake',
  18: 'ApiVersions',
  19: 'CreateTopics',
  20: 'DeleteTopics',
  21: 'DeleteRecords',
  22: 'InitProducerId',
  23: 'OffsetForLeaderEpoch',
  24: 'AddPartitionsToTxn',
  25: 'AddOffsetsToTxn',
  26: 'EndTxn',
  27: 'WriteTxnMarkers',
  28: 'TxnOffsetCommit',
  29: 'DescribeAcls',
  30: 'CreateAcls',
  31: 'DeleteAcls',
  32: 'DescribeConfigs',
  33: 'AlterConfigs',
  34: 'AlterReplicaLogDirs',
  35: 'DescribeLogDirs',
  36: 'SaslAuthenticate',
  37: 'CreatePartitions',
  38: 'CreateDelegationToken',
  39: 'RenewDelegationToken',
  40: 'ExpireDelegationToken',
  41: 'DescribeDelegationToken',
  42: 'DeleteGroups',
  43: 'ElectLeaders',
  44: 'IncrementalAlterConfigs',
  45: 'AlterPartitionReassignments',
  46: 'ListPartitionReassignments',
  47: 'OffsetDelete',
  48: 'DescribeClientQuotas',
  49: 'AlterClientQuotas',
  50: 'DescribeUserScramCredentials',
  51: 'AlterUserScramCredentials',
  52: 'Vote',
  53: 'BeginQuorumEpoch',
  54: 'EndQuorumEpoch',
  55: 'DescribeQuorum',
  56: 'AlterPartition',
  57: 'UpdateFeatures',
  58: 'Envelope',
  59: 'FetchSnapshot',
  60: 'DescribeCluster',
  61: 'DescribeProducers',
  62: 'BrokerRegistration',
  63: 'BrokerHeartbeat',
  64: 'UnregisterBroker',
  65: 'DescribeTransactions',
  66: 'ListTransactions',
  67: 'AllocateProducerIds',
  68: 'ConsumerGroupHeartbeat',
  69: 'ConsumerGroupDescribe',
  70: 'ControllerRegistration',
  71: 'GetTelemetrySubscriptions',
  72: 'PushTelemetry',
  73: 'AssignReplicasToDirs',
  74: 'ListClientMetricsResources',
  75: 'DescribeTopicPartitions',
  76: 'ShareGroupHeartbeat',
  77: 'ShareGroupDescribe',
  78: 'ShareFetch',
  79: 'ShareAcknowledge',
  80: 'AddRaftVoter',
  81: 'RemoveRaftVoter',
  82: 'UpdateRaftVoter',
  83: 'InitializeShareGroupState',
  84: 'ReadShareGroupState',
  85: 'WriteShareGroupState',
  86: 'DeleteShareGroupState',
  87: 'ReadShareGroupStateSummary',
}
`;
}
// ============================================================================
// Index File Generation
// ============================================================================
/**
 * Generate the index file that exports all generated types
 */
export function generateIndexFile(messageNames) {
    const lines = [];
    lines.push(`/**`);
    lines.push(` * Generated Kafka Wire Protocol Types`);
    lines.push(` * `);
    lines.push(` * DO NOT EDIT - This file is generated by src/wire-protocol/codegen/generate.ts`);
    lines.push(` */`);
    lines.push('');
    // Export buffer utilities
    lines.push(`export * from './buffer.js'`);
    lines.push(`export * from './headers.js'`);
    lines.push('');
    // Export each message type
    for (const name of messageNames) {
        const fileName = name.replace(/([a-z])([A-Z])/g, '$1-$2').toLowerCase();
        lines.push(`export * from './${fileName}.js'`);
    }
    return lines.join('\n');
}
// ============================================================================
// Main Generator Entry Point
// ============================================================================
/**
 * Embedded Kafka message schemas
 * These are the critical APIs needed for basic Kafka protocol support
 */
const MESSAGE_SCHEMAS = [
    // ApiVersionsRequest
    {
        apiKey: 18,
        type: 'request',
        name: 'ApiVersionsRequest',
        validVersions: '0-4',
        flexibleVersions: '3+',
        fields: [
            {
                name: 'ClientSoftwareName',
                type: 'string',
                versions: '3+',
                ignorable: true,
                about: 'The name of the client.'
            },
            {
                name: 'ClientSoftwareVersion',
                type: 'string',
                versions: '3+',
                ignorable: true,
                about: 'The version of the client.'
            }
        ]
    },
    // ApiVersionsResponse
    {
        apiKey: 18,
        type: 'response',
        name: 'ApiVersionsResponse',
        validVersions: '0-4',
        flexibleVersions: '3+',
        fields: [
            { name: 'ErrorCode', type: 'int16', versions: '0+', about: 'The top-level error code.' },
            {
                name: 'ApiKeys',
                type: '[]ApiVersion',
                versions: '0+',
                about: 'The APIs supported by the broker.',
                fields: [
                    { name: 'ApiKey', type: 'int16', versions: '0+', mapKey: true, about: 'The API index.' },
                    { name: 'MinVersion', type: 'int16', versions: '0+', about: 'The minimum supported version, inclusive.' },
                    { name: 'MaxVersion', type: 'int16', versions: '0+', about: 'The maximum supported version, inclusive.' }
                ]
            },
            { name: 'ThrottleTimeMs', type: 'int32', versions: '1+', ignorable: true, about: 'The duration in milliseconds for which the request was throttled.' }
        ]
    },
    // MetadataRequest
    {
        apiKey: 3,
        type: 'request',
        name: 'MetadataRequest',
        validVersions: '0-12',
        flexibleVersions: '9+',
        fields: [
            {
                name: 'Topics',
                type: '[]MetadataRequestTopic',
                versions: '0+',
                nullableVersions: '1+',
                about: 'The topics to fetch metadata for.',
                fields: [
                    { name: 'TopicId', type: 'uuid', versions: '10+', ignorable: true, about: 'The topic id.' },
                    { name: 'Name', type: 'string', versions: '0+', nullableVersions: '10+', about: 'The topic name.' }
                ]
            },
            { name: 'AllowAutoTopicCreation', type: 'bool', versions: '4+', default: 'true', ignorable: false, about: 'If this is true, the broker may auto-create topics that we requested which do not already exist.' },
            { name: 'IncludeClusterAuthorizedOperations', type: 'bool', versions: '8-10', about: 'Whether to include cluster authorized operations.' },
            { name: 'IncludeTopicAuthorizedOperations', type: 'bool', versions: '8+', about: 'Whether to include topic authorized operations.' }
        ]
    },
    // MetadataResponse
    {
        apiKey: 3,
        type: 'response',
        name: 'MetadataResponse',
        validVersions: '0-12',
        flexibleVersions: '9+',
        fields: [
            { name: 'ThrottleTimeMs', type: 'int32', versions: '3+', ignorable: true, about: 'The duration in milliseconds for which the request was throttled.' },
            {
                name: 'Brokers',
                type: '[]MetadataResponseBroker',
                versions: '0+',
                about: 'A list of brokers present in the cluster.',
                fields: [
                    { name: 'NodeId', type: 'int32', versions: '0+', mapKey: true, about: 'The broker ID.' },
                    { name: 'Host', type: 'string', versions: '0+', about: 'The broker hostname.' },
                    { name: 'Port', type: 'int32', versions: '0+', about: 'The broker port.' },
                    { name: 'Rack', type: 'string', versions: '1+', nullableVersions: '1+', ignorable: true, default: 'null', about: 'The rack of the broker, or null if it has not been assigned to a rack.' }
                ]
            },
            { name: 'ClusterId', type: 'string', nullableVersions: '2+', versions: '2+', ignorable: true, default: 'null', about: 'The cluster ID that responding broker belongs to.' },
            { name: 'ControllerId', type: 'int32', versions: '1+', default: '-1', ignorable: true, about: 'The ID of the controller broker.' },
            {
                name: 'Topics',
                type: '[]MetadataResponseTopic',
                versions: '0+',
                about: 'Each topic in the response.',
                fields: [
                    { name: 'ErrorCode', type: 'int16', versions: '0+', about: 'The topic error, or 0 if there was no error.' },
                    { name: 'Name', type: 'string', versions: '0+', mapKey: true, nullableVersions: '12+', about: 'The topic name.' },
                    { name: 'TopicId', type: 'uuid', versions: '10+', ignorable: true, about: 'The topic id.' },
                    { name: 'IsInternal', type: 'bool', versions: '1+', default: 'false', ignorable: true, about: 'True if the topic is internal.' },
                    {
                        name: 'Partitions',
                        type: '[]MetadataResponsePartition',
                        versions: '0+',
                        about: 'Each partition in the topic.',
                        fields: [
                            { name: 'ErrorCode', type: 'int16', versions: '0+', about: 'The partition error, or 0 if there was no error.' },
                            { name: 'PartitionIndex', type: 'int32', versions: '0+', about: 'The partition index.' },
                            { name: 'LeaderId', type: 'int32', versions: '0+', about: 'The ID of the leader broker.' },
                            { name: 'LeaderEpoch', type: 'int32', versions: '7+', default: '-1', ignorable: true, about: 'The leader epoch of this partition.' },
                            { name: 'ReplicaNodes', type: '[]int32', versions: '0+', about: 'The set of all nodes that host this partition.' },
                            { name: 'IsrNodes', type: '[]int32', versions: '0+', about: 'The set of nodes that are in sync with the leader for this partition.' },
                            { name: 'OfflineReplicas', type: '[]int32', versions: '5+', ignorable: true, about: 'The set of offline replicas of this partition.' }
                        ]
                    },
                    { name: 'TopicAuthorizedOperations', type: 'int32', versions: '8+', default: '-2147483648', about: '32-bit bitfield to represent authorized operations for this topic.' }
                ]
            },
            { name: 'ClusterAuthorizedOperations', type: 'int32', versions: '8-10', default: '-2147483648', about: '32-bit bitfield to represent authorized operations for this cluster.' }
        ]
    },
    // ProduceRequest
    {
        apiKey: 0,
        type: 'request',
        name: 'ProduceRequest',
        validVersions: '0-11',
        flexibleVersions: '9+',
        fields: [
            { name: 'TransactionalId', type: 'string', versions: '3+', nullableVersions: '3+', ignorable: false, default: 'null', about: 'The transactional ID, or null if the producer is not transactional.' },
            { name: 'Acks', type: 'int16', versions: '0+', about: 'The number of acknowledgments the producer requires the leader to have received before considering a request complete.' },
            { name: 'TimeoutMs', type: 'int32', versions: '0+', about: 'The timeout to await a response in milliseconds.' },
            {
                name: 'TopicData',
                type: '[]TopicProduceData',
                versions: '0+',
                about: 'Each topic to produce to.',
                fields: [
                    { name: 'Name', type: 'string', versions: '0+', about: 'The topic name.' },
                    {
                        name: 'PartitionData',
                        type: '[]PartitionProduceData',
                        versions: '0+',
                        about: 'Each partition to produce to.',
                        fields: [
                            { name: 'Index', type: 'int32', versions: '0+', about: 'The partition index.' },
                            { name: 'Records', type: 'records', versions: '0+', nullableVersions: '0+', about: 'The record data to be produced.' }
                        ]
                    }
                ]
            }
        ]
    },
    // ProduceResponse
    {
        apiKey: 0,
        type: 'response',
        name: 'ProduceResponse',
        validVersions: '0-11',
        flexibleVersions: '9+',
        fields: [
            {
                name: 'Responses',
                type: '[]TopicProduceResponse',
                versions: '0+',
                about: 'Each produce response.',
                fields: [
                    { name: 'Name', type: 'string', versions: '0+', about: 'The topic name.' },
                    {
                        name: 'PartitionResponses',
                        type: '[]PartitionProduceResponse',
                        versions: '0+',
                        about: 'Each partition that we produced to within the topic.',
                        fields: [
                            { name: 'Index', type: 'int32', versions: '0+', about: 'The partition index.' },
                            { name: 'ErrorCode', type: 'int16', versions: '0+', about: 'The error code, or 0 if there was no error.' },
                            { name: 'BaseOffset', type: 'int64', versions: '0+', about: 'The base offset.' },
                            { name: 'LogAppendTimeMs', type: 'int64', versions: '2+', default: '-1', about: 'The timestamp returned by broker after appending the messages.' },
                            { name: 'LogStartOffset', type: 'int64', versions: '5+', default: '-1', about: 'The log start offset.' },
                            { name: 'ErrorMessage', type: 'string', versions: '8+', nullableVersions: '8+', ignorable: true, default: 'null', about: 'The global error message summarizing the common root cause of the records that caused the batch to be dropped.' }
                        ]
                    }
                ]
            },
            { name: 'ThrottleTimeMs', type: 'int32', versions: '1+', ignorable: true, default: '0', about: 'The duration in milliseconds for which the request was throttled.' }
        ]
    },
    // FetchRequest
    {
        apiKey: 1,
        type: 'request',
        name: 'FetchRequest',
        validVersions: '0-16',
        flexibleVersions: '12+',
        fields: [
            { name: 'ReplicaId', type: 'int32', versions: '0+', default: '-1', about: 'The broker ID of the follower, of -1 if this request is from a consumer.' },
            { name: 'MaxWaitMs', type: 'int32', versions: '0+', about: 'The maximum time in milliseconds to wait for the response.' },
            { name: 'MinBytes', type: 'int32', versions: '0+', about: 'The minimum bytes to accumulate in the response.' },
            { name: 'MaxBytes', type: 'int32', versions: '3+', default: '0x7fffffff', about: 'The maximum bytes to fetch.' },
            { name: 'IsolationLevel', type: 'int8', versions: '4+', default: '0', about: 'The isolation level of the request.' },
            { name: 'SessionId', type: 'int32', versions: '7+', default: '0', about: 'The fetch session ID.' },
            { name: 'SessionEpoch', type: 'int32', versions: '7+', default: '-1', about: 'The fetch session epoch.' },
            {
                name: 'Topics',
                type: '[]FetchTopic',
                versions: '0+',
                about: 'The topics to fetch.',
                fields: [
                    { name: 'Topic', type: 'string', versions: '0-12', about: 'The name of the topic to fetch.' },
                    { name: 'TopicId', type: 'uuid', versions: '13+', ignorable: true, about: 'The unique topic ID.' },
                    {
                        name: 'Partitions',
                        type: '[]FetchPartition',
                        versions: '0+',
                        about: 'The partitions to fetch.',
                        fields: [
                            { name: 'Partition', type: 'int32', versions: '0+', about: 'The partition index.' },
                            { name: 'CurrentLeaderEpoch', type: 'int32', versions: '9+', default: '-1', about: 'The current leader epoch of the partition.' },
                            { name: 'FetchOffset', type: 'int64', versions: '0+', about: 'The message offset.' },
                            { name: 'LastFetchedEpoch', type: 'int32', versions: '12+', default: '-1', about: 'The epoch of the last fetched record.' },
                            { name: 'LogStartOffset', type: 'int64', versions: '5+', default: '-1', about: 'The earliest available offset of the follower replica.' },
                            { name: 'PartitionMaxBytes', type: 'int32', versions: '0+', about: 'The maximum bytes to fetch from this partition.' }
                        ]
                    }
                ]
            },
            {
                name: 'ForgottenTopicsData',
                type: '[]ForgottenTopic',
                versions: '7+',
                ignorable: false,
                about: 'The topics to forget.',
                fields: [
                    { name: 'Topic', type: 'string', versions: '7-12', about: 'The topic name.' },
                    { name: 'TopicId', type: 'uuid', versions: '13+', about: 'The unique topic ID.' },
                    { name: 'Partitions', type: '[]int32', versions: '7+', about: 'The partitions indexes to forget.' }
                ]
            },
            { name: 'RackId', type: 'string', versions: '11+', default: "''", ignorable: true, about: 'Rack ID of the consumer making this request.' }
        ]
    },
    // FetchResponse
    {
        apiKey: 1,
        type: 'response',
        name: 'FetchResponse',
        validVersions: '0-16',
        flexibleVersions: '12+',
        fields: [
            { name: 'ThrottleTimeMs', type: 'int32', versions: '1+', ignorable: true, default: '0', about: 'The duration in milliseconds for which the request was throttled.' },
            { name: 'ErrorCode', type: 'int16', versions: '7+', ignorable: false, default: '0', about: 'The top level response error code.' },
            { name: 'SessionId', type: 'int32', versions: '7+', default: '0', about: 'The fetch session ID.' },
            {
                name: 'Responses',
                type: '[]FetchableTopicResponse',
                versions: '0+',
                about: 'The response topics.',
                fields: [
                    { name: 'Topic', type: 'string', versions: '0-12', about: 'The topic name.' },
                    { name: 'TopicId', type: 'uuid', versions: '13+', ignorable: true, about: 'The unique topic ID.' },
                    {
                        name: 'Partitions',
                        type: '[]PartitionData',
                        versions: '0+',
                        about: 'The topic partitions.',
                        fields: [
                            { name: 'PartitionIndex', type: 'int32', versions: '0+', about: 'The partition index.' },
                            { name: 'ErrorCode', type: 'int16', versions: '0+', about: 'The error code, or 0 if there was no fetch error.' },
                            { name: 'HighWatermark', type: 'int64', versions: '0+', about: 'The current high water mark.' },
                            { name: 'LastStableOffset', type: 'int64', versions: '4+', default: '-1', ignorable: true, about: 'The last stable offset (or LSO) of the partition.' },
                            { name: 'LogStartOffset', type: 'int64', versions: '5+', default: '-1', ignorable: true, about: 'The current log start offset.' },
                            {
                                name: 'AbortedTransactions',
                                type: '[]AbortedTransaction',
                                versions: '4+',
                                nullableVersions: '4+',
                                ignorable: true,
                                about: 'The aborted transactions.',
                                fields: [
                                    { name: 'ProducerId', type: 'int64', versions: '4+', about: 'The producer id associated with the aborted transaction.' },
                                    { name: 'FirstOffset', type: 'int64', versions: '4+', about: 'The first offset in the aborted transaction.' }
                                ]
                            },
                            { name: 'PreferredReadReplica', type: 'int32', versions: '11+', default: '-1', ignorable: false, about: 'The preferred read replica for the consumer to use on its next fetch request.' },
                            { name: 'Records', type: 'records', versions: '0+', nullableVersions: '0+', about: 'The record data.' }
                        ]
                    }
                ]
            }
        ]
    }
];
/**
 * Main entry point for the generator
 */
export async function generate(outputDir) {
    console.log('Kafka Protocol Code Generator');
    console.log('=============================');
    console.log('');
    console.log(`Output directory: ${outputDir}`);
    console.log('');
    // Ensure output directory exists
    if (!fs.existsSync(outputDir)) {
        fs.mkdirSync(outputDir, { recursive: true });
    }
    // Generate buffer utilities
    console.log('Generating buffer.ts...');
    const bufferCode = generateBufferFile();
    fs.writeFileSync(path.join(outputDir, 'buffer.ts'), bufferCode);
    // Generate headers
    console.log('Generating headers.ts...');
    const headersCode = generateHeaderFile();
    fs.writeFileSync(path.join(outputDir, 'headers.ts'), headersCode);
    // Generate message files
    const messageNames = [];
    for (const schema of MESSAGE_SCHEMAS) {
        const fileName = schema.name.replace(/([a-z])([A-Z])/g, '$1-$2').toLowerCase();
        console.log(`Generating ${fileName}.ts...`);
        const code = generateMessageFile(schema);
        fs.writeFileSync(path.join(outputDir, `${fileName}.ts`), code);
        messageNames.push(schema.name);
    }
    // Generate index file
    console.log('Generating index.ts...');
    const indexCode = generateIndexFile(messageNames);
    fs.writeFileSync(path.join(outputDir, 'index.ts'), indexCode);
    console.log('');
    console.log('Generation complete!');
    console.log(`Generated ${messageNames.length} message types`);
}
// Run if executed directly
const isMainModule = process.argv[1]?.endsWith('generate.ts') || process.argv[1]?.endsWith('generate.js');
if (isMainModule) {
    const outputDir = path.resolve(__dirname, '../generated');
    generate(outputDir).catch(console.error);
}
//# sourceMappingURL=generate.js.map