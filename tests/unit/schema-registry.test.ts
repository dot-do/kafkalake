/**
 * Unit tests for Schema Registry
 */

import { describe, it, expect } from 'vitest'
import {
  InMemorySchemaRegistry,
  SchemaRegistryError,
  SchemaValidationError,
  validateJsonSchema,
  deriveSubject,
  validateWithRegistry,
} from '../../src/schema-registry/index.js'
import type {
  SchemaRegistry,
  SchemaRegistryConfig,
  RegisteredSchema,
} from '../../src/types.js'

// =============================================================================
// InMemorySchemaRegistry Tests
// =============================================================================

describe('InMemorySchemaRegistry', () => {
  describe('register', () => {
    it('should register a new schema and return it with id and version', async () => {
      const registry = new InMemorySchemaRegistry()
      const schema = {
        type: 'object',
        properties: {
          name: { type: 'string' },
        },
        required: ['name'],
      }

      const result = await registry.register('test-value', schema)

      expect(result.id).toBe(1)
      expect(result.subject).toBe('test-value')
      expect(result.version).toBe(1)
      expect(result.schemaType).toBe('json')
      expect(result.schema).toEqual(schema)
    })

    it('should auto-increment schema IDs across subjects', async () => {
      const registry = new InMemorySchemaRegistry()
      const schema = { type: 'string' }

      const first = await registry.register('subject-a', schema)
      const second = await registry.register('subject-b', schema)

      expect(first.id).toBe(1)
      expect(second.id).toBe(2)
    })

    it('should increment version for the same subject', async () => {
      const registry = new InMemorySchemaRegistry()

      const v1 = await registry.register('orders-value', {
        type: 'object',
        properties: { orderId: { type: 'string' } },
      })
      const v2 = await registry.register('orders-value', {
        type: 'object',
        properties: { orderId: { type: 'string' }, amount: { type: 'number' } },
      })

      expect(v1.version).toBe(1)
      expect(v2.version).toBe(2)
      expect(v2.id).toBeGreaterThan(v1.id)
    })

    it('should return existing schema if identical to latest', async () => {
      const registry = new InMemorySchemaRegistry()
      const schema = { type: 'object', properties: { id: { type: 'string' } } }

      const first = await registry.register('test-value', schema)
      const second = await registry.register('test-value', schema)

      expect(second.id).toBe(first.id)
      expect(second.version).toBe(first.version)
    })

    it('should support specifying schema type', async () => {
      const registry = new InMemorySchemaRegistry()
      const avroSchema = { type: 'record', name: 'Test', fields: [] }

      const result = await registry.register('test-value', avroSchema, 'avro')

      expect(result.schemaType).toBe('avro')
    })
  })

  describe('validate', () => {
    it('should return true for a valid message', async () => {
      const registry = new InMemorySchemaRegistry()
      await registry.register('orders-value', {
        type: 'object',
        properties: {
          orderId: { type: 'string' },
          amount: { type: 'number' },
        },
        required: ['orderId', 'amount'],
      })

      const isValid = await registry.validate('orders-value', {
        orderId: 'ord-123',
        amount: 99.99,
      })

      expect(isValid).toBe(true)
    })

    it('should return false for an invalid message', async () => {
      const registry = new InMemorySchemaRegistry()
      await registry.register('orders-value', {
        type: 'object',
        properties: {
          orderId: { type: 'string' },
          amount: { type: 'number' },
        },
        required: ['orderId', 'amount'],
      })

      // Missing required field 'amount'
      const isValid = await registry.validate('orders-value', {
        orderId: 'ord-123',
      })

      expect(isValid).toBe(false)
    })

    it('should throw SchemaRegistryError for unregistered subject', async () => {
      const registry = new InMemorySchemaRegistry()

      await expect(registry.validate('nonexistent', { foo: 'bar' }))
        .rejects.toThrow(SchemaRegistryError)
      await expect(registry.validate('nonexistent', { foo: 'bar' }))
        .rejects.toThrow('No schema registered for subject "nonexistent"')
    })

    it('should throw for non-json schema types', async () => {
      const registry = new InMemorySchemaRegistry()
      await registry.register('test-value', { type: 'record', name: 'Test', fields: [] }, 'avro')

      await expect(registry.validate('test-value', {}))
        .rejects.toThrow('InMemorySchemaRegistry only supports JSON Schema validation')
    })

    it('should validate against the latest schema version', async () => {
      const registry = new InMemorySchemaRegistry()

      // v1: only requires orderId
      await registry.register('orders-value', {
        type: 'object',
        properties: { orderId: { type: 'string' } },
        required: ['orderId'],
      })

      // v2: also requires amount
      await registry.register('orders-value', {
        type: 'object',
        properties: {
          orderId: { type: 'string' },
          amount: { type: 'number' },
        },
        required: ['orderId', 'amount'],
      })

      // Should validate against v2 (latest)
      const validV2 = await registry.validate('orders-value', {
        orderId: 'ord-1',
        amount: 10,
      })
      expect(validV2).toBe(true)

      // Missing amount, which v2 requires
      const invalidV2 = await registry.validate('orders-value', {
        orderId: 'ord-1',
      })
      expect(invalidV2).toBe(false)
    })
  })

  describe('getSchema', () => {
    it('should return schema by version', async () => {
      const registry = new InMemorySchemaRegistry()
      await registry.register('test-value', { type: 'string' })
      await registry.register('test-value', { type: 'number' })

      const v1 = await registry.getSchema('test-value', 1)
      expect(v1).not.toBeNull()
      expect(v1!.schema).toEqual({ type: 'string' })

      const v2 = await registry.getSchema('test-value', 2)
      expect(v2).not.toBeNull()
      expect(v2!.schema).toEqual({ type: 'number' })
    })

    it('should return null for nonexistent version', async () => {
      const registry = new InMemorySchemaRegistry()
      await registry.register('test-value', { type: 'string' })

      expect(await registry.getSchema('test-value', 2)).toBeNull()
      expect(await registry.getSchema('test-value', 0)).toBeNull()
      expect(await registry.getSchema('nonexistent', 1)).toBeNull()
    })
  })

  describe('getLatestSchema', () => {
    it('should return the latest registered schema', async () => {
      const registry = new InMemorySchemaRegistry()
      await registry.register('test-value', { type: 'string' })
      await registry.register('test-value', { type: 'number' })

      const latest = await registry.getLatestSchema('test-value')
      expect(latest).not.toBeNull()
      expect(latest!.version).toBe(2)
      expect(latest!.schema).toEqual({ type: 'number' })
    })

    it('should return null for unregistered subject', async () => {
      const registry = new InMemorySchemaRegistry()
      expect(await registry.getLatestSchema('nonexistent')).toBeNull()
    })
  })

  describe('compatibility checking', () => {
    it('should allow any change with compatibility: none', async () => {
      const registry = new InMemorySchemaRegistry({ compatibility: 'none' })

      await registry.register('test', {
        type: 'object',
        required: ['a'],
      })

      // Adding required fields should not throw
      const v2 = await registry.register('test', {
        type: 'object',
        required: ['a', 'b'],
      })
      expect(v2.version).toBe(2)
    })

    it('should reject new required fields with backward compatibility', async () => {
      const registry = new InMemorySchemaRegistry({ compatibility: 'backward' })

      await registry.register('test', {
        type: 'object',
        required: ['a'],
      })

      await expect(registry.register('test', {
        type: 'object',
        required: ['a', 'b'],
      })).rejects.toThrow('Backward compatibility violation')
    })

    it('should allow removing required fields with backward compatibility', async () => {
      const registry = new InMemorySchemaRegistry({ compatibility: 'backward' })

      await registry.register('test', {
        type: 'object',
        required: ['a', 'b'],
      })

      const v2 = await registry.register('test', {
        type: 'object',
        required: ['a'],
      })
      expect(v2.version).toBe(2)
    })

    it('should reject removing required fields with forward compatibility', async () => {
      const registry = new InMemorySchemaRegistry({ compatibility: 'forward' })

      await registry.register('test', {
        type: 'object',
        required: ['a', 'b'],
      })

      await expect(registry.register('test', {
        type: 'object',
        required: ['a'],
      })).rejects.toThrow('Forward compatibility violation')
    })

    it('should reject both adding and removing required fields with full compatibility', async () => {
      const registry = new InMemorySchemaRegistry({ compatibility: 'full' })

      await registry.register('test', {
        type: 'object',
        required: ['a', 'b'],
      })

      // Adding new required field
      await expect(registry.register('test', {
        type: 'object',
        required: ['a', 'b', 'c'],
      })).rejects.toThrow('Backward compatibility violation')

      // Removing required field
      await expect(registry.register('test', {
        type: 'object',
        required: ['a'],
      })).rejects.toThrow('Forward compatibility violation')

      // Same required fields is fine
      const v2 = await registry.register('test', {
        type: 'object',
        required: ['a', 'b'],
        properties: { a: { type: 'string' }, b: { type: 'number' }, c: { type: 'boolean' } },
      })
      expect(v2.version).toBe(2)
    })
  })
})

// =============================================================================
// validateJsonSchema Tests
// =============================================================================

describe('validateJsonSchema', () => {
  it('should validate type: string', () => {
    expect(validateJsonSchema('hello', { type: 'string' })).toBe(true)
    expect(validateJsonSchema(42, { type: 'string' })).toBe(false)
  })

  it('should validate type: number', () => {
    expect(validateJsonSchema(42, { type: 'number' })).toBe(true)
    expect(validateJsonSchema(3.14, { type: 'number' })).toBe(true)
    expect(validateJsonSchema('42', { type: 'number' })).toBe(false)
    expect(validateJsonSchema(NaN, { type: 'number' })).toBe(false)
    expect(validateJsonSchema(Infinity, { type: 'number' })).toBe(false)
  })

  it('should validate type: integer', () => {
    expect(validateJsonSchema(42, { type: 'integer' })).toBe(true)
    expect(validateJsonSchema(3.14, { type: 'integer' })).toBe(false)
  })

  it('should validate type: boolean', () => {
    expect(validateJsonSchema(true, { type: 'boolean' })).toBe(true)
    expect(validateJsonSchema(false, { type: 'boolean' })).toBe(true)
    expect(validateJsonSchema(1, { type: 'boolean' })).toBe(false)
  })

  it('should validate type: null', () => {
    expect(validateJsonSchema(null, { type: 'null' })).toBe(true)
    expect(validateJsonSchema(undefined, { type: 'null' })).toBe(false)
  })

  it('should validate type: array', () => {
    expect(validateJsonSchema([1, 2], { type: 'array' })).toBe(true)
    expect(validateJsonSchema('not array', { type: 'array' })).toBe(false)
  })

  it('should validate type: object', () => {
    expect(validateJsonSchema({}, { type: 'object' })).toBe(true)
    expect(validateJsonSchema([], { type: 'object' })).toBe(false)
    expect(validateJsonSchema(null, { type: 'object' })).toBe(false)
  })

  it('should validate enum', () => {
    const schema = { enum: ['red', 'green', 'blue'] }
    expect(validateJsonSchema('red', schema)).toBe(true)
    expect(validateJsonSchema('yellow', schema)).toBe(false)
  })

  it('should validate const', () => {
    expect(validateJsonSchema('fixed', { const: 'fixed' })).toBe(true)
    expect(validateJsonSchema('other', { const: 'fixed' })).toBe(false)
  })

  it('should validate minimum/maximum', () => {
    expect(validateJsonSchema(5, { type: 'number', minimum: 0, maximum: 10 })).toBe(true)
    expect(validateJsonSchema(-1, { type: 'number', minimum: 0 })).toBe(false)
    expect(validateJsonSchema(11, { type: 'number', maximum: 10 })).toBe(false)
  })

  it('should validate exclusiveMinimum/exclusiveMaximum', () => {
    expect(validateJsonSchema(1, { type: 'number', exclusiveMinimum: 0, exclusiveMaximum: 2 })).toBe(true)
    expect(validateJsonSchema(0, { type: 'number', exclusiveMinimum: 0 })).toBe(false)
    expect(validateJsonSchema(2, { type: 'number', exclusiveMaximum: 2 })).toBe(false)
  })

  it('should validate minLength/maxLength', () => {
    expect(validateJsonSchema('abc', { type: 'string', minLength: 2, maxLength: 5 })).toBe(true)
    expect(validateJsonSchema('a', { type: 'string', minLength: 2 })).toBe(false)
    expect(validateJsonSchema('abcdef', { type: 'string', maxLength: 5 })).toBe(false)
  })

  it('should validate pattern', () => {
    expect(validateJsonSchema('abc123', { type: 'string', pattern: '^[a-z]+\\d+$' })).toBe(true)
    expect(validateJsonSchema('123abc', { type: 'string', pattern: '^[a-z]+\\d+$' })).toBe(false)
  })

  it('should validate required properties', () => {
    const schema = {
      type: 'object',
      required: ['name', 'age'],
    }
    expect(validateJsonSchema({ name: 'Alice', age: 30 }, schema)).toBe(true)
    expect(validateJsonSchema({ name: 'Alice' }, schema)).toBe(false)
  })

  it('should validate nested properties', () => {
    const schema = {
      type: 'object',
      properties: {
        name: { type: 'string' },
        age: { type: 'number' },
      },
    }
    expect(validateJsonSchema({ name: 'Alice', age: 30 }, schema)).toBe(true)
    expect(validateJsonSchema({ name: 'Alice', age: 'thirty' }, schema)).toBe(false)
  })

  it('should validate additionalProperties: false', () => {
    const schema = {
      type: 'object',
      properties: { name: { type: 'string' } },
      additionalProperties: false,
    }
    expect(validateJsonSchema({ name: 'Alice' }, schema)).toBe(true)
    expect(validateJsonSchema({ name: 'Alice', extra: true }, schema)).toBe(false)
  })

  it('should validate array items', () => {
    const schema = {
      type: 'array',
      items: { type: 'number' },
    }
    expect(validateJsonSchema([1, 2, 3], schema)).toBe(true)
    expect(validateJsonSchema([1, 'two', 3], schema)).toBe(false)
  })

  it('should validate minItems/maxItems', () => {
    expect(validateJsonSchema([1, 2], { type: 'array', minItems: 1, maxItems: 3 })).toBe(true)
    expect(validateJsonSchema([], { type: 'array', minItems: 1 })).toBe(false)
    expect(validateJsonSchema([1, 2, 3, 4], { type: 'array', maxItems: 3 })).toBe(false)
  })

  it('should accept any value with empty schema', () => {
    expect(validateJsonSchema('anything', {})).toBe(true)
    expect(validateJsonSchema(42, {})).toBe(true)
    expect(validateJsonSchema(null, {})).toBe(true)
  })
})

// =============================================================================
// deriveSubject Tests
// =============================================================================

describe('deriveSubject', () => {
  it('should use topic-value strategy by default', () => {
    expect(deriveSubject('orders', undefined)).toBe('orders-value')
  })

  it('should use topic-value strategy explicitly', () => {
    expect(deriveSubject('orders', 'topic-value')).toBe('orders-value')
  })

  it('should use topic-key strategy', () => {
    expect(deriveSubject('orders', 'topic-key')).toBe('orders-key')
  })

  it('should use topic strategy (no suffix)', () => {
    expect(deriveSubject('orders', 'topic')).toBe('orders')
  })

  it('should use custom function strategy', () => {
    const strategy = (topic: string) => `custom.${topic}.schema`
    expect(deriveSubject('orders', strategy)).toBe('custom.orders.schema')
  })
})

// =============================================================================
// validateWithRegistry Tests
// =============================================================================

describe('validateWithRegistry', () => {
  it('should validate successfully for a valid message', async () => {
    const registry = new InMemorySchemaRegistry()
    await registry.register('events-value', {
      type: 'object',
      properties: { action: { type: 'string' } },
      required: ['action'],
    })

    const config: SchemaRegistryConfig = { registry }

    // Should not throw
    await validateWithRegistry(config, 'events', { action: 'click' })
  })

  it('should throw SchemaValidationError for invalid message', async () => {
    const registry = new InMemorySchemaRegistry()
    await registry.register('events-value', {
      type: 'object',
      properties: { action: { type: 'string' } },
      required: ['action'],
    })

    const config: SchemaRegistryConfig = { registry }

    await expect(validateWithRegistry(config, 'events', { wrong: 'field' }))
      .rejects.toThrow(SchemaValidationError)
    await expect(validateWithRegistry(config, 'events', { wrong: 'field' }))
      .rejects.toThrow('Message validation failed for subject "events-value"')
  })

  it('should skip validation when validateOnProduce is false', async () => {
    const registry = new InMemorySchemaRegistry()
    await registry.register('events-value', {
      type: 'object',
      required: ['action'],
    })

    const config: SchemaRegistryConfig = {
      registry,
      validateOnProduce: false,
    }

    // Should not throw even for invalid message
    await validateWithRegistry(config, 'events', { wrong: 'field' })
  })

  it('should skip validation when no schema is registered', async () => {
    const registry = new InMemorySchemaRegistry()
    const config: SchemaRegistryConfig = { registry }

    // Should not throw when no schema registered
    await validateWithRegistry(config, 'events', { anything: true })
  })

  it('should use custom subject name strategy', async () => {
    const registry = new InMemorySchemaRegistry()
    await registry.register('events', {
      type: 'object',
      required: ['action'],
    })

    const config: SchemaRegistryConfig = {
      registry,
      subjectNameStrategy: 'topic',
    }

    // Uses 'events' as subject (not 'events-value')
    await validateWithRegistry(config, 'events', { action: 'click' })
  })
})

// =============================================================================
// Interface / Type Tests
// =============================================================================

describe('SchemaRegistry interface', () => {
  it('should allow implementing a custom SchemaRegistry', async () => {
    const schemas: RegisteredSchema[] = []

    const customRegistry: SchemaRegistry = {
      async register(subject, schema, schemaType = 'json') {
        const registered: RegisteredSchema = {
          id: schemas.length + 1,
          subject,
          version: schemas.filter(s => s.subject === subject).length + 1,
          schemaType,
          schema,
        }
        schemas.push(registered)
        return registered
      },
      async validate(_subject, _value) {
        return true // Always valid
      },
      async getSchema(subject, version) {
        return schemas.find(s => s.subject === subject && s.version === version) ?? null
      },
      async getLatestSchema(subject) {
        const matching = schemas.filter(s => s.subject === subject)
        return matching[matching.length - 1] ?? null
      },
    }

    const result = await customRegistry.register('test', { type: 'string' })
    expect(result.id).toBe(1)
    expect(result.subject).toBe('test')
    expect(result.version).toBe(1)

    expect(await customRegistry.validate('test', 'anything')).toBe(true)
  })

  it('should be assignable to KafkaLakeOptions schemaRegistry field', () => {
    const registry = new InMemorySchemaRegistry()

    const options: import('../../src/types.js').KafkaLakeOptions = {
      schemaRegistry: {
        registry,
        subjectNameStrategy: 'topic-value',
        validateOnProduce: true,
      },
    }

    expect(options.schemaRegistry).toBeDefined()
    expect(options.schemaRegistry!.registry).toBe(registry)
  })
})

// =============================================================================
// Error Classes Tests
// =============================================================================

describe('SchemaRegistryError', () => {
  it('should have correct name', () => {
    const error = new SchemaRegistryError('test error')
    expect(error.name).toBe('SchemaRegistryError')
    expect(error.message).toBe('test error')
    expect(error).toBeInstanceOf(Error)
  })

  it('should support error cause', () => {
    const cause = new Error('root cause')
    const error = new SchemaRegistryError('wrapped', { cause })
    expect(error.cause).toBe(cause)
  })
})

describe('SchemaValidationError', () => {
  it('should have correct name and fields', () => {
    const error = new SchemaValidationError('orders-value', 3, 'validation failed')
    expect(error.name).toBe('SchemaValidationError')
    expect(error.message).toBe('validation failed')
    expect(error.subject).toBe('orders-value')
    expect(error.schemaVersion).toBe(3)
    expect(error).toBeInstanceOf(SchemaRegistryError)
    expect(error).toBeInstanceOf(Error)
  })
})
