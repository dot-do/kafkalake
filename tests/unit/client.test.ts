/**
 * Unit tests for KafkaLake client
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { KafkaLakeClient, kafka } from '../../src/client/index.js'
import { ValidationError } from '../../src/errors.js'

describe('KafkaLakeClient', () => {
  let client: KafkaLakeClient

  beforeEach(() => {
    client = new KafkaLakeClient()
  })

  describe('topic()', () => {
    it('should return a topic handle', () => {
      const topic = client.topic('events')

      expect(topic.name).toBe('events')
      expect(typeof topic.produce).toBe('function')
      expect(typeof topic.find).toBe('function')
      expect(typeof topic.findOne).toBe('function')
      expect(typeof topic.count).toBe('function')
    })
  })

  describe('produce()', () => {
    it('should produce to local mode by default', async () => {
      const result = await client.produce('test', { value: 123 })

      expect(result.offset).toBe(0n)
      expect(result.partition).toBe(0)
    })
  })

  describe('find()', () => {
    beforeEach(async () => {
      await client.produce('events', { type: 'click' })
      await client.produce('events', { type: 'view' })
    })

    it('should find messages', async () => {
      const messages = []
      for await (const msg of client.find('events')) {
        messages.push(msg)
      }

      expect(messages).toHaveLength(2)
    })
  })
})

describe('scalePartitions()', () => {
  let client: KafkaLakeClient

  beforeEach(() => {
    client = new KafkaLakeClient()
  })

  it('should allow increasing partition count', async () => {
    // Create topic with 2 partitions
    await client.createTopic('scale-test', { partitions: 2 })

    // Scale up to 4 partitions should succeed
    await expect(client.scalePartitions('scale-test', 4)).resolves.toBeUndefined()

    // Verify partition count was updated
    const count = await client.getPartitionCount('scale-test')
    expect(count).toBe(4)
  })

  it('should reject reducing partition count', async () => {
    // Create topic with 4 partitions
    await client.createTopic('scale-reject-test', { partitions: 4 })

    // Try to scale down to 2 partitions - should fail
    await expect(client.scalePartitions('scale-reject-test', 2)).rejects.toThrow(
      'Cannot reduce partition count from 4 to 2'
    )

    // Verify partition count was NOT changed
    const count = await client.getPartitionCount('scale-reject-test')
    expect(count).toBe(4)
  })

  it('should reject keeping the same partition count', async () => {
    // Create topic with 3 partitions
    await client.createTopic('scale-same-test', { partitions: 3 })

    // Try to scale to same count - should fail
    await expect(client.scalePartitions('scale-same-test', 3)).rejects.toThrow(
      'Cannot reduce partition count from 3 to 3'
    )
  })

  it('should reject partition count less than 1', async () => {
    await client.createTopic('scale-invalid-test', { partitions: 2 })

    await expect(client.scalePartitions('scale-invalid-test', 0)).rejects.toThrow(
      'Partition count must be a positive integer (>= 1)'
    )

    await expect(client.scalePartitions('scale-invalid-test', -1)).rejects.toThrow(
      'Partition count must be a positive integer (>= 1)'
    )
  })

  it('should scale a topic that defaults to 1 partition', async () => {
    // Topic without explicit partition count defaults to 1
    await client.produce('default-partition-test', { value: 1 })

    // Scale up from 1 to 3 partitions
    await expect(client.scalePartitions('default-partition-test', 3)).resolves.toBeUndefined()

    // Verify partition count was updated
    const count = await client.getPartitionCount('default-partition-test')
    expect(count).toBe(3)
  })

  it('should include helpful error message about data loss', async () => {
    await client.createTopic('scale-error-msg-test', { partitions: 5 })

    await expect(client.scalePartitions('scale-error-msg-test', 3)).rejects.toThrow(
      'Reducing partitions would orphan data'
    )
  })
})

describe('kafka (default export)', () => {
  it('should provide zero-config access', async () => {
    const result = await kafka.produce('quick-test', { hello: 'world' })

    expect(result.offset).toBeGreaterThanOrEqual(0n)
  })

  it('should provide topic() method', () => {
    const topic = kafka.topic('events')

    expect(topic.name).toBe('events')
  })
})

describe('Input validation', () => {
  let client: KafkaLakeClient

  beforeEach(() => {
    client = new KafkaLakeClient()
  })

  describe('topic name validation', () => {
    it('should reject empty topic name in produce()', async () => {
      await expect(client.produce('', { value: 1 })).rejects.toThrow(ValidationError)
    })

    it('should reject empty topic name in produceMany()', async () => {
      await expect(client.produceMany('', [{ value: 1 }])).rejects.toThrow(ValidationError)
    })

    it('should reject empty topic name in find()', async () => {
      const iterator = client.find('')
      await expect(iterator[Symbol.asyncIterator]().next()).rejects.toThrow(ValidationError)
    })

    it('should reject empty topic name in findOne()', async () => {
      await expect(client.findOne('')).rejects.toThrow(ValidationError)
    })

    it('should reject empty topic name in count()', async () => {
      await expect(client.count('')).rejects.toThrow(ValidationError)
    })

    it('should reject empty topic name in createTopic()', async () => {
      await expect(client.createTopic('', { partitions: 1 })).rejects.toThrow(ValidationError)
    })

    it('should reject empty topic name in scalePartitions()', async () => {
      await expect(client.scalePartitions('', 2)).rejects.toThrow(ValidationError)
    })

    it('should reject empty topic name in getPartitionCount()', async () => {
      await expect(client.getPartitionCount('')).rejects.toThrow(ValidationError)
    })

    it('should reject empty topic name in consumeStream()', () => {
      expect(() => client.consumeStream('')).toThrow(ValidationError)
    })

    it('should reject empty topic name in topic()', () => {
      expect(() => client.topic('')).toThrow(ValidationError)
    })

    it('should reject empty topic name in aggregate()', async () => {
      await expect(
        client.aggregate('', [{ $match: { type: 'click' } }])
      ).rejects.toThrow(ValidationError)
    })

    it('should reject null topic name', async () => {
      await expect(client.produce(null as unknown as string, { value: 1 })).rejects.toThrow(ValidationError)
    })

    it('should reject undefined topic name', async () => {
      await expect(client.produce(undefined as unknown as string, { value: 1 })).rejects.toThrow(ValidationError)
    })

    it('should reject whitespace-only topic name', async () => {
      await expect(client.produce('   ', { value: 1 })).rejects.toThrow(ValidationError)
      await expect(client.produce('   ', { value: 1 })).rejects.toThrow(
        'Topic name must not be blank'
      )
    })
  })

  describe('null/undefined message validation', () => {
    it('should allow null value in produce() (valid Variant)', async () => {
      const result = await client.produce('events', null)
      expect(result.offset).toBeGreaterThanOrEqual(0n)
    })

    it('should reject undefined value in produce()', async () => {
      await expect(client.produce('events', undefined)).rejects.toThrow(ValidationError)
      await expect(client.produce('events', undefined)).rejects.toThrow(
        'Message value must not be undefined'
      )
    })

    it('should reject undefined message value in produceMany()', async () => {
      await expect(
        client.produceMany('events', [{ value: undefined as unknown }])
      ).rejects.toThrow(ValidationError)
      await expect(
        client.produceMany('events', [{ value: undefined as unknown }])
      ).rejects.toThrow('Message value at index 0 must not be undefined')
    })

    it('should reject null entries in produceMany()', async () => {
      await expect(
        client.produceMany('events', [null as unknown as { value: unknown }])
      ).rejects.toThrow(ValidationError)
      await expect(
        client.produceMany('events', [null as unknown as { value: unknown }])
      ).rejects.toThrow('Message at index 0 must not be null or undefined')
    })

    it('should reject non-array messages in produceMany()', async () => {
      await expect(
        client.produceMany('events', 'not-an-array' as unknown as [])
      ).rejects.toThrow(ValidationError)
    })
  })

  describe('invalid partition count validation', () => {
    it('should reject zero partition count in createTopic()', async () => {
      await expect(client.createTopic('test', { partitions: 0 })).rejects.toThrow(ValidationError)
    })

    it('should reject negative partition count in createTopic()', async () => {
      await expect(client.createTopic('test', { partitions: -1 })).rejects.toThrow(ValidationError)
    })

    it('should reject non-integer partition count in createTopic()', async () => {
      await expect(client.createTopic('test', { partitions: 1.5 })).rejects.toThrow(ValidationError)
      await expect(client.createTopic('test', { partitions: 1.5 })).rejects.toThrow(
        'Partition count must be a positive integer (>= 1)'
      )
    })

    it('should reject non-integer partition count in scalePartitions()', async () => {
      await client.createTopic('scale-int-test', { partitions: 1 })
      await expect(client.scalePartitions('scale-int-test', 2.5)).rejects.toThrow(ValidationError)
    })
  })

  describe('invalid offset validation', () => {
    it('should reject negative offsets in stream()', async () => {
      const iterator = client.stream('events', { offset: -1n })
      await expect(iterator[Symbol.asyncIterator]().next()).rejects.toThrow(ValidationError)
      const iterator2 = client.stream('events', { offset: -1n })
      await expect(iterator2[Symbol.asyncIterator]().next()).rejects.toThrow(
        'Stream offset must be a non-negative bigint'
      )
    })
  })

  describe('SQL validation', () => {
    it('should reject empty SQL query', async () => {
      await expect(client.sql('')).rejects.toThrow(ValidationError)
      await expect(client.sql('')).rejects.toThrow('SQL query must be a non-empty string')
    })

    it('should reject non-string SQL query', async () => {
      await expect(client.sql(null as unknown as string)).rejects.toThrow(ValidationError)
      await expect(client.sql(123 as unknown as string)).rejects.toThrow(ValidationError)
    })
  })

  describe('aggregation pipeline validation', () => {
    it('should reject empty pipeline', async () => {
      await expect(client.aggregate('events', [])).rejects.toThrow(ValidationError)
      await expect(client.aggregate('events', [])).rejects.toThrow(
        'Aggregation pipeline must not be empty'
      )
    })

    it('should reject non-array pipeline', async () => {
      await expect(
        client.aggregate('events', 'not-an-array' as unknown as [])
      ).rejects.toThrow(ValidationError)
    })
  })
})
