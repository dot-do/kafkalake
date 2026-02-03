import { describe, it, expect, beforeAll, afterAll } from 'vitest'
import { LocalKafkaLake } from '../../src/local'
import { uniqueTestId } from '../lib/test-utils'

const hasKafka = Boolean(process.env.KAFKA_BROKERS)

describe.skipIf(!hasKafka)('Kafka Conformance', () => {
  let kafkalake: LocalKafkaLake
  let topic: string

  beforeAll(async () => {
    kafkalake = new LocalKafkaLake({ clearStorageOnInit: true })
    topic = 'conformance-' + uniqueTestId()
  })

  afterAll(async () => {
    await kafkalake.close()
  })

  it('produce response includes offset', async () => {
    const result = await kafkalake.produce(topic, { test: 'data' })
    expect(result).toHaveProperty('offset')
    expect(typeof result.offset).toBe('bigint')
  })
})

describe('Kafka Conformance (Mocked)', () => {
  let kafkalake: LocalKafkaLake
  let topic: string

  beforeAll(async () => {
    kafkalake = new LocalKafkaLake({ clearStorageOnInit: true })
    topic = 'conformance-mock-' + uniqueTestId()
  })

  afterAll(async () => {
    await kafkalake.close()
  })

  it('demonstrates conformance testing pattern', async () => {
    const result = await kafkalake.produce(topic, { test: 'data' })
    expect(typeof result.offset).toBe('bigint')
    expect(typeof result.partition).toBe('number')
  })
})
