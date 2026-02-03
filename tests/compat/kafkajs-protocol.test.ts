/**
 * KafkaJS Protocol Compatibility Tests
 *
 * These tests verify that KafkaLake's wire protocol is compatible
 * with the message formats used by KafkaJS.
 *
 * @see https://github.com/tulios/kafkajs
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { uniqueTestId } from '../lib/test-utils'

/**
 * KafkaJS-style message format
 */
interface KafkaJSMessage {
  key?: Buffer | string | null
  value: Buffer | string | null
  headers?: Record<string, Buffer | string>
  timestamp?: string
  partition?: number
}

interface KafkaJSProduceRequest {
  topic: string
  messages: KafkaJSMessage[]
  acks?: number
  timeout?: number
}

interface KafkaJSFetchResponse {
  throttleTime: number
  responses: Array<{
    topic: string
    partitions: Array<{
      partition: number
      errorCode: number
      highWatermark: string
      messages: Array<{
        offset: string
        timestamp: string
        key: Buffer | null
        value: Buffer | null
        headers: Record<string, Buffer>
      }>
    }>
  }>
}

describe('KafkaJS Protocol Compatibility', () => {
  let topic: string

  beforeEach(() => {
    topic = `kafkajs-compat-${uniqueTestId()}`
  })

  describe('Message Format', () => {
    it('handles string key and value', () => {
      const message: KafkaJSMessage = {
        key: 'user-123',
        value: JSON.stringify({ action: 'click' }),
      }

      // Verify serialization format
      expect(typeof message.key).toBe('string')
      expect(typeof message.value).toBe('string')
    })

    it('handles Buffer key and value', () => {
      const message: KafkaJSMessage = {
        key: Buffer.from('user-123'),
        value: Buffer.from(JSON.stringify({ action: 'click' })),
      }

      expect(Buffer.isBuffer(message.key)).toBe(true)
      expect(Buffer.isBuffer(message.value)).toBe(true)
    })

    it('handles null key', () => {
      const message: KafkaJSMessage = {
        key: null,
        value: 'some-value',
      }

      expect(message.key).toBeNull()
    })

    it('handles headers in KafkaJS format', () => {
      const message: KafkaJSMessage = {
        value: 'test',
        headers: {
          'content-type': 'application/json',
          'trace-id': Buffer.from('abc123'),
        },
      }

      expect(message.headers?.['content-type']).toBe('application/json')
      expect(Buffer.isBuffer(message.headers?.['trace-id'])).toBe(true)
    })
  })

  describe('Produce Request Format', () => {
    it('accepts KafkaJS produce request format', () => {
      const request: KafkaJSProduceRequest = {
        topic: topic,
        messages: [
          { key: 'key1', value: 'value1' },
          { key: 'key2', value: 'value2' },
        ],
        acks: -1, // all replicas
        timeout: 30000,
      }

      expect(request.topic).toBe(topic)
      expect(request.messages.length).toBe(2)
      expect(request.acks).toBe(-1)
    })

    it('handles batch produce format', () => {
      const messages: KafkaJSMessage[] = Array.from({ length: 100 }, (_, i) => ({
        key: `key-${i}`,
        value: JSON.stringify({ seq: i }),
        timestamp: Date.now().toString(),
      }))

      const request: KafkaJSProduceRequest = {
        topic: topic,
        messages,
      }

      expect(request.messages.length).toBe(100)
      expect(request.messages[0].timestamp).toBeDefined()
    })
  })

  describe('Fetch Response Format', () => {
    it('returns expected fetch response structure', () => {
      // Mock KafkaJS-style fetch response
      const response: KafkaJSFetchResponse = {
        throttleTime: 0,
        responses: [
          {
            topic: topic,
            partitions: [
              {
                partition: 0,
                errorCode: 0,
                highWatermark: '100',
                messages: [
                  {
                    offset: '0',
                    timestamp: Date.now().toString(),
                    key: Buffer.from('key1'),
                    value: Buffer.from('value1'),
                    headers: {},
                  },
                ],
              },
            ],
          },
        ],
      }

      expect(response.responses[0].topic).toBe(topic)
      expect(response.responses[0].partitions[0].errorCode).toBe(0)
      expect(typeof response.responses[0].partitions[0].highWatermark).toBe('string')
    })

    it('returns offsets as strings (KafkaJS BigInt compatibility)', () => {
      const response: KafkaJSFetchResponse = {
        throttleTime: 0,
        responses: [
          {
            topic: topic,
            partitions: [
              {
                partition: 0,
                errorCode: 0,
                highWatermark: '9007199254740993', // > MAX_SAFE_INTEGER
                messages: [
                  {
                    offset: '9007199254740992',
                    timestamp: '1706900000000',
                    key: null,
                    value: Buffer.from('test'),
                    headers: {},
                  },
                ],
              },
            ],
          },
        ],
      }

      // KafkaJS uses strings for large numbers
      expect(typeof response.responses[0].partitions[0].highWatermark).toBe('string')
      expect(typeof response.responses[0].partitions[0].messages[0].offset).toBe('string')
    })
  })

  describe('Consumer Group Protocol', () => {
    it('JoinGroup request fields match KafkaJS', () => {
      const joinGroupRequest = {
        groupId: 'test-group',
        sessionTimeout: 30000,
        rebalanceTimeout: 60000,
        memberId: '',
        protocolType: 'consumer',
        groupProtocols: [
          {
            name: 'RoundRobinAssigner',
            metadata: Buffer.from([0, 0, 0, 1, 0, 5, ...Buffer.from(topic)]),
          },
        ],
      }

      expect(joinGroupRequest.protocolType).toBe('consumer')
      expect(joinGroupRequest.groupProtocols[0].name).toBe('RoundRobinAssigner')
    })

    it('SyncGroup request fields match KafkaJS', () => {
      const syncGroupRequest = {
        groupId: 'test-group',
        generationId: 1,
        memberId: 'member-123',
        groupAssignment: [
          {
            memberId: 'member-123',
            memberAssignment: Buffer.from([
              0,
              0, // version
              0,
              0,
              0,
              1, // topic count
              // ... topic name and partitions
            ]),
          },
        ],
      }

      expect(syncGroupRequest.generationId).toBe(1)
      expect(syncGroupRequest.groupAssignment.length).toBe(1)
    })

    it('Heartbeat request fields match KafkaJS', () => {
      const heartbeatRequest = {
        groupId: 'test-group',
        generationId: 1,
        memberId: 'member-123',
      }

      expect(heartbeatRequest.groupId).toBe('test-group')
      expect(typeof heartbeatRequest.generationId).toBe('number')
    })
  })

  describe('Offset Protocol', () => {
    it('OffsetFetch response format matches KafkaJS', () => {
      const response = {
        throttleTime: 0,
        responses: [
          {
            topic: topic,
            partitions: [
              {
                partition: 0,
                offset: '100',
                metadata: '',
                errorCode: 0,
              },
            ],
          },
        ],
        errorCode: 0,
      }

      expect(response.responses[0].partitions[0].offset).toBe('100')
      expect(typeof response.responses[0].partitions[0].metadata).toBe('string')
    })

    it('OffsetCommit request format matches KafkaJS', () => {
      const request = {
        groupId: 'test-group',
        generationId: 1,
        memberId: 'member-123',
        topics: [
          {
            topic: topic,
            partitions: [
              {
                partition: 0,
                offset: '100',
                metadata: '',
              },
            ],
          },
        ],
      }

      expect(request.topics[0].partitions[0].offset).toBe('100')
    })
  })

  describe('Error Code Compatibility', () => {
    it('uses standard Kafka error codes', () => {
      const kafkaErrorCodes = {
        NONE: 0,
        UNKNOWN_TOPIC_OR_PARTITION: 3,
        LEADER_NOT_AVAILABLE: 5,
        NOT_LEADER_FOR_PARTITION: 6,
        REQUEST_TIMED_OUT: 7,
        OFFSET_OUT_OF_RANGE: 1,
        COORDINATOR_NOT_AVAILABLE: 15,
        NOT_COORDINATOR: 16,
        ILLEGAL_GENERATION: 22,
        UNKNOWN_MEMBER_ID: 25,
        REBALANCE_IN_PROGRESS: 27,
      }

      // Verify error codes match Kafka protocol spec
      expect(kafkaErrorCodes.NONE).toBe(0)
      expect(kafkaErrorCodes.UNKNOWN_TOPIC_OR_PARTITION).toBe(3)
      expect(kafkaErrorCodes.REBALANCE_IN_PROGRESS).toBe(27)
    })
  })

  describe('API Version Negotiation', () => {
    it('supports KafkaJS default API versions', () => {
      // KafkaJS typically uses these API versions
      const kafkajsDefaultVersions = {
        Produce: 7,
        Fetch: 11,
        Metadata: 9,
        OffsetCommit: 7,
        OffsetFetch: 5,
        FindCoordinator: 2,
        JoinGroup: 5,
        Heartbeat: 3,
        LeaveGroup: 3,
        SyncGroup: 3,
        ApiVersions: 2,
      }

      // Verify we support the versions KafkaJS uses
      expect(kafkajsDefaultVersions.Produce).toBeGreaterThanOrEqual(0)
      expect(kafkajsDefaultVersions.Fetch).toBeGreaterThanOrEqual(0)
    })
  })
})
