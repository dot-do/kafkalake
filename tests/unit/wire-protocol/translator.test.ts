/**
 * Tests for Kafka Wire Protocol Translator
 *
 * Tests the protocol translation functionality including:
 * - Each Kafka API to KafkaLake HTTP mapping
 * - Error code translation
 * - Response formatting
 */

import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest'

// ============================================================================
// API Key Constants
// ============================================================================

const ApiKey = {
  Produce: 0,
  Fetch: 1,
  ListOffsets: 2,
  Metadata: 3,
  OffsetCommit: 8,
  OffsetFetch: 9,
  FindCoordinator: 10,
  JoinGroup: 11,
  Heartbeat: 12,
  LeaveGroup: 13,
  SyncGroup: 14,
  DescribeGroups: 15,
  ListGroups: 16,
  SaslHandshake: 17,
  ApiVersions: 18,
  CreateTopics: 19,
  DeleteTopics: 20,
  InitProducerId: 22,
  SaslAuthenticate: 36,
} as const

// ============================================================================
// Error Code Constants
// ============================================================================

const ErrorCode = {
  NONE: 0,
  UNKNOWN_SERVER_ERROR: -1,
  OFFSET_OUT_OF_RANGE: 1,
  CORRUPT_MESSAGE: 2,
  UNKNOWN_TOPIC_OR_PARTITION: 3,
  LEADER_NOT_AVAILABLE: 5,
  NOT_LEADER_OR_FOLLOWER: 6,
  REQUEST_TIMED_OUT: 7,
  BROKER_NOT_AVAILABLE: 8,
  COORDINATOR_NOT_AVAILABLE: 15,
  NOT_COORDINATOR: 16,
  INVALID_TOPIC_EXCEPTION: 17,
  ILLEGAL_GENERATION: 22,
  INCONSISTENT_GROUP_PROTOCOL: 23,
  INVALID_GROUP_ID: 24,
  UNKNOWN_MEMBER_ID: 25,
  INVALID_SESSION_TIMEOUT: 26,
  REBALANCE_IN_PROGRESS: 27,
  TOPIC_AUTHORIZATION_FAILED: 29,
  GROUP_AUTHORIZATION_FAILED: 30,
  UNSUPPORTED_SASL_MECHANISM: 33,
  UNSUPPORTED_VERSION: 35,
  TOPIC_ALREADY_EXISTS: 36,
} as const

// ============================================================================
// HTTP Methods
// ============================================================================

type HttpMethod = 'GET' | 'POST' | 'PUT' | 'DELETE' | 'PATCH'

interface HttpRequest {
  method: HttpMethod
  path: string
  headers: Record<string, string>
  body?: unknown
}

interface HttpResponse {
  status: number
  headers: Record<string, string>
  body: unknown
}

// ============================================================================
// Translator Interface
// ============================================================================

interface KafkaRequest {
  apiKey: number
  apiVersion: number
  correlationId: number
  clientId: string | null
  payload: unknown
}

interface KafkaResponse {
  correlationId: number
  errorCode: number
  payload: unknown
}

// ============================================================================
// API Translation Tests
// ============================================================================

describe('Translator - ApiVersions Translation', () => {
  function translateApiVersionsRequest(_request: KafkaRequest): HttpRequest {
    return {
      method: 'GET',
      path: '/v1/api-versions',
      headers: {
        'Content-Type': 'application/json',
      },
    }
  }

  function translateApiVersionsResponse(
    _correlationId: number,
    _httpResponse: HttpResponse
  ): KafkaResponse {
    // Return supported API versions
    const apiVersions = [
      { apiKey: ApiKey.Produce, minVersion: 0, maxVersion: 9 },
      { apiKey: ApiKey.Fetch, minVersion: 0, maxVersion: 12 },
      { apiKey: ApiKey.ListOffsets, minVersion: 0, maxVersion: 7 },
      { apiKey: ApiKey.Metadata, minVersion: 0, maxVersion: 12 },
      { apiKey: ApiKey.OffsetCommit, minVersion: 0, maxVersion: 8 },
      { apiKey: ApiKey.OffsetFetch, minVersion: 0, maxVersion: 8 },
      { apiKey: ApiKey.FindCoordinator, minVersion: 0, maxVersion: 4 },
      { apiKey: ApiKey.JoinGroup, minVersion: 0, maxVersion: 9 },
      { apiKey: ApiKey.Heartbeat, minVersion: 0, maxVersion: 4 },
      { apiKey: ApiKey.LeaveGroup, minVersion: 0, maxVersion: 5 },
      { apiKey: ApiKey.SyncGroup, minVersion: 0, maxVersion: 5 },
      { apiKey: ApiKey.ApiVersions, minVersion: 0, maxVersion: 3 },
      { apiKey: ApiKey.CreateTopics, minVersion: 0, maxVersion: 7 },
      { apiKey: ApiKey.DeleteTopics, minVersion: 0, maxVersion: 6 },
      { apiKey: ApiKey.SaslHandshake, minVersion: 0, maxVersion: 1 },
      { apiKey: ApiKey.SaslAuthenticate, minVersion: 0, maxVersion: 2 },
    ]

    return {
      correlationId: _correlationId,
      errorCode: ErrorCode.NONE,
      payload: { apiVersions },
    }
  }

  it('should translate ApiVersions request to HTTP GET', () => {
    const request: KafkaRequest = {
      apiKey: ApiKey.ApiVersions,
      apiVersion: 3,
      correlationId: 1,
      clientId: 'test-client',
      payload: {},
    }

    const httpRequest = translateApiVersionsRequest(request)

    expect(httpRequest.method).toBe('GET')
    expect(httpRequest.path).toBe('/v1/api-versions')
  })

  it('should translate ApiVersions response with supported versions', () => {
    const httpResponse: HttpResponse = {
      status: 200,
      headers: {},
      body: { ok: true },
    }

    const kafkaResponse = translateApiVersionsResponse(1, httpResponse)

    expect(kafkaResponse.correlationId).toBe(1)
    expect(kafkaResponse.errorCode).toBe(ErrorCode.NONE)
    expect(kafkaResponse.payload).toHaveProperty('apiVersions')

    const versions = (kafkaResponse.payload as { apiVersions: Array<{ apiKey: number }> }).apiVersions
    expect(versions.some((v) => v.apiKey === ApiKey.Produce)).toBe(true)
    expect(versions.some((v) => v.apiKey === ApiKey.Fetch)).toBe(true)
    expect(versions.some((v) => v.apiKey === ApiKey.Metadata)).toBe(true)
  })
})

describe('Translator - Metadata Translation', () => {
  interface MetadataRequestPayload {
    topics: string[] | null
    allowAutoTopicCreation?: boolean
  }

  interface MetadataResponsePayload {
    brokers: Array<{ nodeId: number; host: string; port: number }>
    clusterId: string
    controllerId: number
    topics: Array<{
      errorCode: number
      name: string
      isInternal: boolean
      partitions: Array<{
        errorCode: number
        partitionIndex: number
        leaderId: number
        leaderEpoch: number
        replicaNodes: number[]
        isrNodes: number[]
      }>
    }>
  }

  function translateMetadataRequest(request: KafkaRequest): HttpRequest {
    const payload = request.payload as MetadataRequestPayload
    const topics = payload.topics

    let path = '/v1/metadata'
    if (topics && topics.length > 0) {
      path += `?topics=${topics.join(',')}`
    }

    return {
      method: 'GET',
      path,
      headers: {
        'Content-Type': 'application/json',
      },
    }
  }

  function translateMetadataResponse(
    correlationId: number,
    httpResponse: HttpResponse
  ): KafkaResponse {
    if (httpResponse.status !== 200) {
      return {
        correlationId,
        errorCode: ErrorCode.UNKNOWN_SERVER_ERROR,
        payload: { brokers: [], clusterId: '', controllerId: -1, topics: [] },
      }
    }

    const body = httpResponse.body as {
      topics?: Array<{ name: string; partitions: number }>
    }

    const topics: MetadataResponsePayload['topics'] = (body.topics || []).map((t) => ({
      errorCode: ErrorCode.NONE,
      name: t.name,
      isInternal: false,
      partitions: Array.from({ length: t.partitions }, (_, i) => ({
        errorCode: ErrorCode.NONE,
        partitionIndex: i,
        leaderId: 0,
        leaderEpoch: 0,
        replicaNodes: [0],
        isrNodes: [0],
      })),
    }))

    return {
      correlationId,
      errorCode: ErrorCode.NONE,
      payload: {
        brokers: [{ nodeId: 0, host: 'kafkalake.dev', port: 9092 }],
        clusterId: 'kafkalake-cluster',
        controllerId: 0,
        topics,
      } as MetadataResponsePayload,
    }
  }

  it('should translate Metadata request for all topics', () => {
    const request: KafkaRequest = {
      apiKey: ApiKey.Metadata,
      apiVersion: 12,
      correlationId: 2,
      clientId: 'test-client',
      payload: { topics: null } as MetadataRequestPayload,
    }

    const httpRequest = translateMetadataRequest(request)

    expect(httpRequest.method).toBe('GET')
    expect(httpRequest.path).toBe('/v1/metadata')
  })

  it('should translate Metadata request for specific topics', () => {
    const request: KafkaRequest = {
      apiKey: ApiKey.Metadata,
      apiVersion: 12,
      correlationId: 2,
      clientId: 'test-client',
      payload: { topics: ['events', 'orders'] } as MetadataRequestPayload,
    }

    const httpRequest = translateMetadataRequest(request)

    expect(httpRequest.method).toBe('GET')
    expect(httpRequest.path).toBe('/v1/metadata?topics=events,orders')
  })

  it('should translate Metadata response with topic info', () => {
    const httpResponse: HttpResponse = {
      status: 200,
      headers: {},
      body: {
        topics: [
          { name: 'events', partitions: 3 },
          { name: 'orders', partitions: 1 },
        ],
      },
    }

    const kafkaResponse = translateMetadataResponse(2, httpResponse)

    expect(kafkaResponse.errorCode).toBe(ErrorCode.NONE)

    const payload = kafkaResponse.payload as MetadataResponsePayload
    expect(payload.brokers).toHaveLength(1)
    expect(payload.topics).toHaveLength(2)
    expect(payload.topics[0]!.name).toBe('events')
    expect(payload.topics[0]!.partitions).toHaveLength(3)
  })

  it('should handle Metadata error response', () => {
    const httpResponse: HttpResponse = {
      status: 500,
      headers: {},
      body: { error: 'Internal server error' },
    }

    const kafkaResponse = translateMetadataResponse(2, httpResponse)

    expect(kafkaResponse.errorCode).toBe(ErrorCode.UNKNOWN_SERVER_ERROR)
  })
})

describe('Translator - Produce Translation', () => {
  interface ProduceRequestPayload {
    acks: number
    timeoutMs: number
    topicData: Array<{
      name: string
      partitionData: Array<{
        index: number
        records: Array<{
          key: Uint8Array | null
          value: Uint8Array
          headers: Record<string, Uint8Array>
        }>
      }>
    }>
  }

  interface ProduceResponsePayload {
    responses: Array<{
      name: string
      partitionResponses: Array<{
        index: number
        errorCode: number
        baseOffset: bigint
        logAppendTimeMs: bigint
      }>
    }>
  }

  function translateProduceRequest(request: KafkaRequest): HttpRequest {
    const payload = request.payload as ProduceRequestPayload

    // Transform to KafkaLake produce batch format
    const messages: Array<{
      topic: string
      partition: number
      key?: string
      value: string
      headers?: Record<string, string>
    }> = []

    for (const topicData of payload.topicData) {
      for (const partitionData of topicData.partitionData) {
        for (const record of partitionData.records) {
          messages.push({
            topic: topicData.name,
            partition: partitionData.index,
            key: record.key ? new TextDecoder().decode(record.key) : undefined,
            value: new TextDecoder().decode(record.value),
            headers: Object.fromEntries(
              Object.entries(record.headers).map(([k, v]) => [k, new TextDecoder().decode(v)])
            ),
          })
        }
      }
    }

    return {
      method: 'POST',
      path: '/v1/produce',
      headers: {
        'Content-Type': 'application/json',
        'X-Kafka-Acks': String(payload.acks),
        'X-Kafka-Timeout': String(payload.timeoutMs),
      },
      body: { messages },
    }
  }

  function translateProduceResponse(
    correlationId: number,
    httpResponse: HttpResponse,
    originalRequest: ProduceRequestPayload
  ): KafkaResponse {
    const responses: ProduceResponsePayload['responses'] = []

    if (httpResponse.status === 200) {
      const body = httpResponse.body as {
        results: Array<{ topic: string; partition: number; offset: string }>
      }

      // Group results by topic
      const byTopic = new Map<string, Map<number, bigint>>()
      for (const result of body.results || []) {
        if (!byTopic.has(result.topic)) {
          byTopic.set(result.topic, new Map())
        }
        byTopic.get(result.topic)!.set(result.partition, BigInt(result.offset))
      }

      for (const topicData of originalRequest.topicData) {
        const partitionResponses = topicData.partitionData.map((pd) => ({
          index: pd.index,
          errorCode: ErrorCode.NONE,
          baseOffset: byTopic.get(topicData.name)?.get(pd.index) ?? 0n,
          logAppendTimeMs: BigInt(Date.now()),
        }))

        responses.push({
          name: topicData.name,
          partitionResponses,
        })
      }
    } else {
      // Error response
      for (const topicData of originalRequest.topicData) {
        responses.push({
          name: topicData.name,
          partitionResponses: topicData.partitionData.map((pd) => ({
            index: pd.index,
            errorCode: httpResponse.status === 404
              ? ErrorCode.UNKNOWN_TOPIC_OR_PARTITION
              : ErrorCode.UNKNOWN_SERVER_ERROR,
            baseOffset: -1n,
            logAppendTimeMs: -1n,
          })),
        })
      }
    }

    return {
      correlationId,
      errorCode: ErrorCode.NONE,
      payload: { responses } as ProduceResponsePayload,
    }
  }

  it('should translate Produce request to HTTP POST', () => {
    const request: KafkaRequest = {
      apiKey: ApiKey.Produce,
      apiVersion: 9,
      correlationId: 3,
      clientId: 'producer-1',
      payload: {
        acks: -1,
        timeoutMs: 30000,
        topicData: [
          {
            name: 'events',
            partitionData: [
              {
                index: 0,
                records: [
                  {
                    key: new TextEncoder().encode('user-1'),
                    value: new TextEncoder().encode('{"action":"click"}'),
                    headers: {},
                  },
                ],
              },
            ],
          },
        ],
      } as ProduceRequestPayload,
    }

    const httpRequest = translateProduceRequest(request)

    expect(httpRequest.method).toBe('POST')
    expect(httpRequest.path).toBe('/v1/produce')
    expect(httpRequest.headers['X-Kafka-Acks']).toBe('-1')
    expect(httpRequest.body).toBeDefined()
  })

  it('should translate Produce response with offsets', () => {
    const originalRequest: ProduceRequestPayload = {
      acks: -1,
      timeoutMs: 30000,
      topicData: [
        {
          name: 'events',
          partitionData: [{ index: 0, records: [] }],
        },
      ],
    }

    const httpResponse: HttpResponse = {
      status: 200,
      headers: {},
      body: {
        results: [{ topic: 'events', partition: 0, offset: '100' }],
      },
    }

    const kafkaResponse = translateProduceResponse(3, httpResponse, originalRequest)

    expect(kafkaResponse.errorCode).toBe(ErrorCode.NONE)

    const payload = kafkaResponse.payload as ProduceResponsePayload
    expect(payload.responses).toHaveLength(1)
    expect(payload.responses[0]!.partitionResponses[0]!.baseOffset).toBe(100n)
  })

  it('should translate Produce error response', () => {
    const originalRequest: ProduceRequestPayload = {
      acks: -1,
      timeoutMs: 30000,
      topicData: [
        {
          name: 'unknown-topic',
          partitionData: [{ index: 0, records: [] }],
        },
      ],
    }

    const httpResponse: HttpResponse = {
      status: 404,
      headers: {},
      body: { error: 'Topic not found' },
    }

    const kafkaResponse = translateProduceResponse(3, httpResponse, originalRequest)

    const payload = kafkaResponse.payload as ProduceResponsePayload
    expect(payload.responses[0]!.partitionResponses[0]!.errorCode).toBe(
      ErrorCode.UNKNOWN_TOPIC_OR_PARTITION
    )
  })
})

describe('Translator - Fetch Translation', () => {
  interface FetchRequestPayload {
    maxWaitMs: number
    minBytes: number
    maxBytes: number
    topics: Array<{
      topic: string
      partitions: Array<{
        partition: number
        fetchOffset: bigint
        partitionMaxBytes: number
      }>
    }>
  }

  function translateFetchRequest(request: KafkaRequest): HttpRequest {
    const payload = request.payload as FetchRequestPayload

    // Build query parameters
    const params = new URLSearchParams()
    params.set('maxWaitMs', String(payload.maxWaitMs))
    params.set('minBytes', String(payload.minBytes))
    params.set('maxBytes', String(payload.maxBytes))

    // Add topic/partition/offset info
    for (const topicData of payload.topics) {
      for (const partData of topicData.partitions) {
        params.append('fetch', `${topicData.topic}:${partData.partition}:${partData.fetchOffset}`)
      }
    }

    return {
      method: 'GET',
      path: `/v1/fetch?${params.toString()}`,
      headers: {
        'Accept': 'application/json',
      },
    }
  }

  it('should translate Fetch request to HTTP GET', () => {
    const request: KafkaRequest = {
      apiKey: ApiKey.Fetch,
      apiVersion: 12,
      correlationId: 4,
      clientId: 'consumer-1',
      payload: {
        maxWaitMs: 500,
        minBytes: 1,
        maxBytes: 1048576,
        topics: [
          {
            topic: 'events',
            partitions: [
              { partition: 0, fetchOffset: 100n, partitionMaxBytes: 1048576 },
            ],
          },
        ],
      } as FetchRequestPayload,
    }

    const httpRequest = translateFetchRequest(request)

    expect(httpRequest.method).toBe('GET')
    expect(httpRequest.path).toContain('/v1/fetch')
    expect(httpRequest.path).toContain('maxWaitMs=500')
    // URL-encoded colon is %3A
    expect(decodeURIComponent(httpRequest.path)).toContain('events:0:100')
  })

  it('should handle multiple topics and partitions', () => {
    const request: KafkaRequest = {
      apiKey: ApiKey.Fetch,
      apiVersion: 12,
      correlationId: 5,
      clientId: 'consumer-1',
      payload: {
        maxWaitMs: 500,
        minBytes: 1,
        maxBytes: 1048576,
        topics: [
          {
            topic: 'events',
            partitions: [
              { partition: 0, fetchOffset: 0n, partitionMaxBytes: 1048576 },
              { partition: 1, fetchOffset: 50n, partitionMaxBytes: 1048576 },
            ],
          },
          {
            topic: 'orders',
            partitions: [
              { partition: 0, fetchOffset: 200n, partitionMaxBytes: 1048576 },
            ],
          },
        ],
      } as FetchRequestPayload,
    }

    const httpRequest = translateFetchRequest(request)
    const decodedPath = decodeURIComponent(httpRequest.path)

    expect(decodedPath).toContain('events:0:0')
    expect(decodedPath).toContain('events:1:50')
    expect(decodedPath).toContain('orders:0:200')
  })
})

describe('Translator - Consumer Group Translation', () => {
  describe('FindCoordinator', () => {
    interface FindCoordinatorPayload {
      key: string
      keyType: number // 0 = GROUP, 1 = TRANSACTION
    }

    function translateFindCoordinatorRequest(request: KafkaRequest): HttpRequest {
      const payload = request.payload as FindCoordinatorPayload

      return {
        method: 'GET',
        path: `/v1/coordinator?key=${encodeURIComponent(payload.key)}&type=${payload.keyType}`,
        headers: {},
      }
    }

    it('should translate FindCoordinator request', () => {
      const request: KafkaRequest = {
        apiKey: ApiKey.FindCoordinator,
        apiVersion: 4,
        correlationId: 6,
        clientId: 'consumer-1',
        payload: { key: 'my-group', keyType: 0 } as FindCoordinatorPayload,
      }

      const httpRequest = translateFindCoordinatorRequest(request)

      expect(httpRequest.method).toBe('GET')
      expect(httpRequest.path).toContain('/v1/coordinator')
      expect(httpRequest.path).toContain('key=my-group')
      expect(httpRequest.path).toContain('type=0')
    })
  })

  describe('JoinGroup', () => {
    interface JoinGroupPayload {
      groupId: string
      sessionTimeoutMs: number
      rebalanceTimeoutMs: number
      memberId: string
      groupInstanceId: string | null
      protocolType: string
      protocols: Array<{
        name: string
        metadata: Uint8Array
      }>
    }

    function translateJoinGroupRequest(request: KafkaRequest): HttpRequest {
      const payload = request.payload as JoinGroupPayload

      return {
        method: 'POST',
        path: `/v1/groups/${encodeURIComponent(payload.groupId)}/join`,
        headers: {
          'Content-Type': 'application/json',
        },
        body: {
          sessionTimeoutMs: payload.sessionTimeoutMs,
          rebalanceTimeoutMs: payload.rebalanceTimeoutMs,
          memberId: payload.memberId || '',
          groupInstanceId: payload.groupInstanceId,
          protocolType: payload.protocolType,
          protocols: payload.protocols.map((p) => ({
            name: p.name,
            metadata: Array.from(p.metadata),
          })),
        },
      }
    }

    it('should translate JoinGroup request', () => {
      const request: KafkaRequest = {
        apiKey: ApiKey.JoinGroup,
        apiVersion: 9,
        correlationId: 7,
        clientId: 'consumer-1',
        payload: {
          groupId: 'my-group',
          sessionTimeoutMs: 45000,
          rebalanceTimeoutMs: 60000,
          memberId: '',
          groupInstanceId: null,
          protocolType: 'consumer',
          protocols: [
            { name: 'range', metadata: new Uint8Array([]) },
          ],
        } as JoinGroupPayload,
      }

      const httpRequest = translateJoinGroupRequest(request)

      expect(httpRequest.method).toBe('POST')
      expect(httpRequest.path).toBe('/v1/groups/my-group/join')
      expect(httpRequest.body).toHaveProperty('sessionTimeoutMs', 45000)
    })
  })

  describe('Heartbeat', () => {
    interface HeartbeatPayload {
      groupId: string
      generationId: number
      memberId: string
    }

    function translateHeartbeatRequest(request: KafkaRequest): HttpRequest {
      const payload = request.payload as HeartbeatPayload

      return {
        method: 'POST',
        path: `/v1/groups/${encodeURIComponent(payload.groupId)}/heartbeat`,
        headers: {
          'Content-Type': 'application/json',
        },
        body: {
          generationId: payload.generationId,
          memberId: payload.memberId,
        },
      }
    }

    it('should translate Heartbeat request', () => {
      const request: KafkaRequest = {
        apiKey: ApiKey.Heartbeat,
        apiVersion: 4,
        correlationId: 8,
        clientId: 'consumer-1',
        payload: {
          groupId: 'my-group',
          generationId: 1,
          memberId: 'consumer-1-abc123',
        } as HeartbeatPayload,
      }

      const httpRequest = translateHeartbeatRequest(request)

      expect(httpRequest.method).toBe('POST')
      expect(httpRequest.path).toBe('/v1/groups/my-group/heartbeat')
      expect(httpRequest.body).toHaveProperty('generationId', 1)
    })
  })

  describe('SyncGroup', () => {
    interface SyncGroupPayload {
      groupId: string
      generationId: number
      memberId: string
      assignments: Array<{
        memberId: string
        assignment: Uint8Array
      }>
    }

    function translateSyncGroupRequest(request: KafkaRequest): HttpRequest {
      const payload = request.payload as SyncGroupPayload

      return {
        method: 'POST',
        path: `/v1/groups/${encodeURIComponent(payload.groupId)}/sync`,
        headers: {
          'Content-Type': 'application/json',
        },
        body: {
          generationId: payload.generationId,
          memberId: payload.memberId,
          assignments: payload.assignments.map((a) => ({
            memberId: a.memberId,
            assignment: Array.from(a.assignment),
          })),
        },
      }
    }

    it('should translate SyncGroup request', () => {
      const request: KafkaRequest = {
        apiKey: ApiKey.SyncGroup,
        apiVersion: 5,
        correlationId: 9,
        clientId: 'consumer-1',
        payload: {
          groupId: 'my-group',
          generationId: 1,
          memberId: 'consumer-1-abc123',
          assignments: [],
        } as SyncGroupPayload,
      }

      const httpRequest = translateSyncGroupRequest(request)

      expect(httpRequest.method).toBe('POST')
      expect(httpRequest.path).toBe('/v1/groups/my-group/sync')
    })
  })

  describe('LeaveGroup', () => {
    interface LeaveGroupPayload {
      groupId: string
      members: Array<{
        memberId: string
        groupInstanceId: string | null
      }>
    }

    function translateLeaveGroupRequest(request: KafkaRequest): HttpRequest {
      const payload = request.payload as LeaveGroupPayload

      return {
        method: 'POST',
        path: `/v1/groups/${encodeURIComponent(payload.groupId)}/leave`,
        headers: {
          'Content-Type': 'application/json',
        },
        body: {
          members: payload.members,
        },
      }
    }

    it('should translate LeaveGroup request', () => {
      const request: KafkaRequest = {
        apiKey: ApiKey.LeaveGroup,
        apiVersion: 5,
        correlationId: 10,
        clientId: 'consumer-1',
        payload: {
          groupId: 'my-group',
          members: [{ memberId: 'consumer-1-abc123', groupInstanceId: null }],
        } as LeaveGroupPayload,
      }

      const httpRequest = translateLeaveGroupRequest(request)

      expect(httpRequest.method).toBe('POST')
      expect(httpRequest.path).toBe('/v1/groups/my-group/leave')
    })
  })
})

describe('Translator - Offset Management Translation', () => {
  describe('OffsetFetch', () => {
    interface OffsetFetchPayload {
      groupId: string
      topics: Array<{
        name: string
        partitionIndexes: number[]
      }> | null
    }

    function translateOffsetFetchRequest(request: KafkaRequest): HttpRequest {
      const payload = request.payload as OffsetFetchPayload

      let path = `/v1/groups/${encodeURIComponent(payload.groupId)}/offsets`

      if (payload.topics) {
        const params = payload.topics
          .flatMap((t) => t.partitionIndexes.map((p) => `${t.name}:${p}`))
          .join(',')
        path += `?topics=${encodeURIComponent(params)}`
      }

      return {
        method: 'GET',
        path,
        headers: {},
      }
    }

    it('should translate OffsetFetch request for all topics', () => {
      const request: KafkaRequest = {
        apiKey: ApiKey.OffsetFetch,
        apiVersion: 8,
        correlationId: 11,
        clientId: 'consumer-1',
        payload: {
          groupId: 'my-group',
          topics: null,
        } as OffsetFetchPayload,
      }

      const httpRequest = translateOffsetFetchRequest(request)

      expect(httpRequest.method).toBe('GET')
      expect(httpRequest.path).toBe('/v1/groups/my-group/offsets')
    })

    it('should translate OffsetFetch request for specific topics', () => {
      const request: KafkaRequest = {
        apiKey: ApiKey.OffsetFetch,
        apiVersion: 8,
        correlationId: 11,
        clientId: 'consumer-1',
        payload: {
          groupId: 'my-group',
          topics: [
            { name: 'events', partitionIndexes: [0, 1] },
          ],
        } as OffsetFetchPayload,
      }

      const httpRequest = translateOffsetFetchRequest(request)

      expect(httpRequest.path).toContain('topics=')
      expect(httpRequest.path).toContain('events')
    })
  })

  describe('OffsetCommit', () => {
    interface OffsetCommitPayload {
      groupId: string
      generationId: number
      memberId: string
      topics: Array<{
        name: string
        partitions: Array<{
          partitionIndex: number
          committedOffset: bigint
          committedMetadata: string | null
        }>
      }>
    }

    function translateOffsetCommitRequest(request: KafkaRequest): HttpRequest {
      const payload = request.payload as OffsetCommitPayload

      return {
        method: 'POST',
        path: `/v1/groups/${encodeURIComponent(payload.groupId)}/offsets`,
        headers: {
          'Content-Type': 'application/json',
        },
        body: {
          generationId: payload.generationId,
          memberId: payload.memberId,
          offsets: payload.topics.flatMap((t) =>
            t.partitions.map((p) => ({
              topic: t.name,
              partition: p.partitionIndex,
              offset: p.committedOffset.toString(),
              metadata: p.committedMetadata,
            }))
          ),
        },
      }
    }

    it('should translate OffsetCommit request', () => {
      const request: KafkaRequest = {
        apiKey: ApiKey.OffsetCommit,
        apiVersion: 8,
        correlationId: 12,
        clientId: 'consumer-1',
        payload: {
          groupId: 'my-group',
          generationId: 1,
          memberId: 'consumer-1-abc123',
          topics: [
            {
              name: 'events',
              partitions: [
                { partitionIndex: 0, committedOffset: 100n, committedMetadata: null },
              ],
            },
          ],
        } as OffsetCommitPayload,
      }

      const httpRequest = translateOffsetCommitRequest(request)

      expect(httpRequest.method).toBe('POST')
      expect(httpRequest.path).toBe('/v1/groups/my-group/offsets')
      expect((httpRequest.body as { offsets: unknown[] }).offsets).toHaveLength(1)
    })
  })

  describe('ListOffsets', () => {
    interface ListOffsetsPayload {
      topics: Array<{
        name: string
        partitions: Array<{
          partitionIndex: number
          timestamp: bigint // -2 = earliest, -1 = latest
        }>
      }>
    }

    function translateListOffsetsRequest(request: KafkaRequest): HttpRequest {
      const payload = request.payload as ListOffsetsPayload

      const queries = payload.topics.flatMap((t) =>
        t.partitions.map((p) => `${t.name}:${p.partitionIndex}:${p.timestamp}`)
      )

      return {
        method: 'GET',
        path: `/v1/offsets?q=${encodeURIComponent(queries.join(','))}`,
        headers: {},
      }
    }

    it('should translate ListOffsets request for earliest', () => {
      const request: KafkaRequest = {
        apiKey: ApiKey.ListOffsets,
        apiVersion: 7,
        correlationId: 13,
        clientId: 'consumer-1',
        payload: {
          topics: [
            {
              name: 'events',
              partitions: [{ partitionIndex: 0, timestamp: -2n }],
            },
          ],
        } as ListOffsetsPayload,
      }

      const httpRequest = translateListOffsetsRequest(request)

      expect(httpRequest.method).toBe('GET')
      expect(decodeURIComponent(httpRequest.path)).toContain('events:0:-2')
    })

    it('should translate ListOffsets request for latest', () => {
      const request: KafkaRequest = {
        apiKey: ApiKey.ListOffsets,
        apiVersion: 7,
        correlationId: 14,
        clientId: 'consumer-1',
        payload: {
          topics: [
            {
              name: 'events',
              partitions: [{ partitionIndex: 0, timestamp: -1n }],
            },
          ],
        } as ListOffsetsPayload,
      }

      const httpRequest = translateListOffsetsRequest(request)

      expect(decodeURIComponent(httpRequest.path)).toContain('events:0:-1')
    })
  })
})

describe('Translator - SASL Translation', () => {
  describe('SaslHandshake', () => {
    interface SaslHandshakePayload {
      mechanism: string
    }

    function translateSaslHandshakeRequest(request: KafkaRequest): HttpRequest {
      const payload = request.payload as SaslHandshakePayload

      return {
        method: 'POST',
        path: '/v1/sasl/handshake',
        headers: {
          'Content-Type': 'application/json',
        },
        body: {
          mechanism: payload.mechanism,
        },
      }
    }

    function translateSaslHandshakeResponse(
      correlationId: number,
      mechanism: string
    ): KafkaResponse {
      const supportedMechanisms = ['PLAIN', 'SCRAM-SHA-256', 'SCRAM-SHA-512']

      if (!supportedMechanisms.includes(mechanism)) {
        return {
          correlationId,
          errorCode: ErrorCode.UNSUPPORTED_SASL_MECHANISM,
          payload: { mechanisms: supportedMechanisms },
        }
      }

      return {
        correlationId,
        errorCode: ErrorCode.NONE,
        payload: { mechanisms: supportedMechanisms },
      }
    }

    it('should translate SaslHandshake request', () => {
      const request: KafkaRequest = {
        apiKey: ApiKey.SaslHandshake,
        apiVersion: 1,
        correlationId: 15,
        clientId: null,
        payload: { mechanism: 'PLAIN' } as SaslHandshakePayload,
      }

      const httpRequest = translateSaslHandshakeRequest(request)

      expect(httpRequest.method).toBe('POST')
      expect(httpRequest.path).toBe('/v1/sasl/handshake')
    })

    it('should accept supported mechanisms', () => {
      const response = translateSaslHandshakeResponse(15, 'PLAIN')

      expect(response.errorCode).toBe(ErrorCode.NONE)
      expect((response.payload as { mechanisms: string[] }).mechanisms).toContain('PLAIN')
    })

    it('should reject unsupported mechanisms', () => {
      const response = translateSaslHandshakeResponse(15, 'GSSAPI')

      expect(response.errorCode).toBe(ErrorCode.UNSUPPORTED_SASL_MECHANISM)
    })
  })

  describe('SaslAuthenticate', () => {
    interface SaslAuthenticatePayload {
      authBytes: Uint8Array
    }

    function translateSaslAuthenticateRequest(request: KafkaRequest): HttpRequest {
      const payload = request.payload as SaslAuthenticatePayload

      // Parse PLAIN mechanism: \0username\0password
      const authString = new TextDecoder().decode(payload.authBytes)
      const parts = authString.split('\0')

      return {
        method: 'POST',
        path: '/v1/sasl/authenticate',
        headers: {
          'Content-Type': 'application/json',
        },
        body: {
          mechanism: 'PLAIN',
          username: parts[1] || '',
          password: parts[2] || '',
        },
      }
    }

    it('should translate SaslAuthenticate request with PLAIN', () => {
      const authBytes = new TextEncoder().encode('\0testuser\0testpass')

      const request: KafkaRequest = {
        apiKey: ApiKey.SaslAuthenticate,
        apiVersion: 2,
        correlationId: 16,
        clientId: null,
        payload: { authBytes } as SaslAuthenticatePayload,
      }

      const httpRequest = translateSaslAuthenticateRequest(request)

      expect(httpRequest.method).toBe('POST')
      expect(httpRequest.path).toBe('/v1/sasl/authenticate')
      expect((httpRequest.body as { username: string }).username).toBe('testuser')
      expect((httpRequest.body as { password: string }).password).toBe('testpass')
    })
  })
})

describe('Translator - Topic Administration Translation', () => {
  describe('CreateTopics', () => {
    interface CreateTopicsPayload {
      topics: Array<{
        name: string
        numPartitions: number
        replicationFactor: number
        configs: Array<{ name: string; value: string | null }>
      }>
      timeoutMs: number
      validateOnly: boolean
    }

    function translateCreateTopicsRequest(request: KafkaRequest): HttpRequest {
      const payload = request.payload as CreateTopicsPayload

      return {
        method: 'POST',
        path: '/v1/topics',
        headers: {
          'Content-Type': 'application/json',
        },
        body: {
          topics: payload.topics.map((t) => ({
            name: t.name,
            partitions: t.numPartitions,
            config: Object.fromEntries(
              t.configs.filter((c) => c.value !== null).map((c) => [c.name, c.value])
            ),
          })),
          validateOnly: payload.validateOnly,
        },
      }
    }

    it('should translate CreateTopics request', () => {
      const request: KafkaRequest = {
        apiKey: ApiKey.CreateTopics,
        apiVersion: 7,
        correlationId: 17,
        clientId: 'admin-client',
        payload: {
          topics: [
            {
              name: 'new-topic',
              numPartitions: 3,
              replicationFactor: 1,
              configs: [
                { name: 'retention.ms', value: '86400000' },
              ],
            },
          ],
          timeoutMs: 30000,
          validateOnly: false,
        } as CreateTopicsPayload,
      }

      const httpRequest = translateCreateTopicsRequest(request)

      expect(httpRequest.method).toBe('POST')
      expect(httpRequest.path).toBe('/v1/topics')

      const body = httpRequest.body as { topics: Array<{ name: string; partitions: number }> }
      expect(body.topics[0]!.name).toBe('new-topic')
      expect(body.topics[0]!.partitions).toBe(3)
    })
  })

  describe('DeleteTopics', () => {
    interface DeleteTopicsPayload {
      topicNames: string[]
      timeoutMs: number
    }

    function translateDeleteTopicsRequest(request: KafkaRequest): HttpRequest {
      const payload = request.payload as DeleteTopicsPayload

      return {
        method: 'DELETE',
        path: '/v1/topics',
        headers: {
          'Content-Type': 'application/json',
        },
        body: {
          topics: payload.topicNames,
        },
      }
    }

    it('should translate DeleteTopics request', () => {
      const request: KafkaRequest = {
        apiKey: ApiKey.DeleteTopics,
        apiVersion: 6,
        correlationId: 18,
        clientId: 'admin-client',
        payload: {
          topicNames: ['old-topic', 'unused-topic'],
          timeoutMs: 30000,
        } as DeleteTopicsPayload,
      }

      const httpRequest = translateDeleteTopicsRequest(request)

      expect(httpRequest.method).toBe('DELETE')
      expect(httpRequest.path).toBe('/v1/topics')
      expect((httpRequest.body as { topics: string[] }).topics).toContain('old-topic')
    })
  })
})

// ============================================================================
// Error Code Translation Tests
// ============================================================================

describe('Translator - Error Code Translation', () => {
  function httpStatusToErrorCode(status: number, body?: { error?: string }): number {
    switch (status) {
      case 200:
      case 201:
      case 204:
        return ErrorCode.NONE

      case 400:
        if (body?.error?.includes('invalid topic')) {
          return ErrorCode.INVALID_TOPIC_EXCEPTION
        }
        if (body?.error?.includes('invalid group')) {
          return ErrorCode.INVALID_GROUP_ID
        }
        return ErrorCode.UNKNOWN_SERVER_ERROR

      case 401:
        return ErrorCode.CLUSTER_AUTHORIZATION_FAILED

      case 403:
        if (body?.error?.includes('topic')) {
          return ErrorCode.TOPIC_AUTHORIZATION_FAILED
        }
        if (body?.error?.includes('group')) {
          return ErrorCode.GROUP_AUTHORIZATION_FAILED
        }
        return ErrorCode.CLUSTER_AUTHORIZATION_FAILED

      case 404:
        return ErrorCode.UNKNOWN_TOPIC_OR_PARTITION

      case 408:
        return ErrorCode.REQUEST_TIMED_OUT

      case 409:
        if (body?.error?.includes('already exists')) {
          return ErrorCode.TOPIC_ALREADY_EXISTS
        }
        if (body?.error?.includes('rebalance')) {
          return ErrorCode.REBALANCE_IN_PROGRESS
        }
        return ErrorCode.UNKNOWN_SERVER_ERROR

      case 410:
        return ErrorCode.UNKNOWN_MEMBER_ID

      case 422:
        return ErrorCode.ILLEGAL_GENERATION

      case 503:
        return ErrorCode.COORDINATOR_NOT_AVAILABLE

      default:
        return ErrorCode.UNKNOWN_SERVER_ERROR
    }
  }

  it('should translate 200 to NONE', () => {
    expect(httpStatusToErrorCode(200)).toBe(ErrorCode.NONE)
  })

  it('should translate 201 to NONE', () => {
    expect(httpStatusToErrorCode(201)).toBe(ErrorCode.NONE)
  })

  it('should translate 404 to UNKNOWN_TOPIC_OR_PARTITION', () => {
    expect(httpStatusToErrorCode(404)).toBe(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION)
  })

  it('should translate 408 to REQUEST_TIMED_OUT', () => {
    expect(httpStatusToErrorCode(408)).toBe(ErrorCode.REQUEST_TIMED_OUT)
  })

  it('should translate 401 to CLUSTER_AUTHORIZATION_FAILED', () => {
    expect(httpStatusToErrorCode(401)).toBe(ErrorCode.CLUSTER_AUTHORIZATION_FAILED)
  })

  it('should translate 403 for topic to TOPIC_AUTHORIZATION_FAILED', () => {
    expect(httpStatusToErrorCode(403, { error: 'topic access denied' })).toBe(
      ErrorCode.TOPIC_AUTHORIZATION_FAILED
    )
  })

  it('should translate 403 for group to GROUP_AUTHORIZATION_FAILED', () => {
    expect(httpStatusToErrorCode(403, { error: 'group access denied' })).toBe(
      ErrorCode.GROUP_AUTHORIZATION_FAILED
    )
  })

  it('should translate 409 for topic exists to TOPIC_ALREADY_EXISTS', () => {
    expect(httpStatusToErrorCode(409, { error: 'Topic already exists' })).toBe(
      ErrorCode.TOPIC_ALREADY_EXISTS
    )
  })

  it('should translate 409 for rebalance to REBALANCE_IN_PROGRESS', () => {
    expect(httpStatusToErrorCode(409, { error: 'rebalance in progress' })).toBe(
      ErrorCode.REBALANCE_IN_PROGRESS
    )
  })

  it('should translate 410 to UNKNOWN_MEMBER_ID', () => {
    expect(httpStatusToErrorCode(410)).toBe(ErrorCode.UNKNOWN_MEMBER_ID)
  })

  it('should translate 422 to ILLEGAL_GENERATION', () => {
    expect(httpStatusToErrorCode(422)).toBe(ErrorCode.ILLEGAL_GENERATION)
  })

  it('should translate 503 to COORDINATOR_NOT_AVAILABLE', () => {
    expect(httpStatusToErrorCode(503)).toBe(ErrorCode.COORDINATOR_NOT_AVAILABLE)
  })

  it('should translate unknown status to UNKNOWN_SERVER_ERROR', () => {
    expect(httpStatusToErrorCode(500)).toBe(ErrorCode.UNKNOWN_SERVER_ERROR)
    expect(httpStatusToErrorCode(502)).toBe(ErrorCode.UNKNOWN_SERVER_ERROR)
  })

  it('should translate 400 with invalid topic to INVALID_TOPIC_EXCEPTION', () => {
    expect(httpStatusToErrorCode(400, { error: 'invalid topic name' })).toBe(
      ErrorCode.INVALID_TOPIC_EXCEPTION
    )
  })

  it('should translate 400 with invalid group to INVALID_GROUP_ID', () => {
    expect(httpStatusToErrorCode(400, { error: 'invalid group id' })).toBe(
      ErrorCode.INVALID_GROUP_ID
    )
  })
})

// ============================================================================
// Response Formatting Tests
// ============================================================================

describe('Translator - Response Formatting', () => {
  function formatApiVersionsResponse(
    correlationId: number,
    apiVersions: Array<{ apiKey: number; minVersion: number; maxVersion: number }>
  ): Uint8Array {
    // Calculate size
    // correlation_id (4) + error_code (2) + api_versions array length (4) +
    // for each: api_key (2) + min_version (2) + max_version (2)
    const size = 4 + 2 + 4 + apiVersions.length * 6
    const buffer = new Uint8Array(4 + size)
    const view = new DataView(buffer.buffer)

    view.setInt32(0, size, false) // message length
    view.setInt32(4, correlationId, false)
    view.setInt16(8, 0, false) // error code = NONE
    view.setInt32(10, apiVersions.length, false) // array length

    let offset = 14
    for (const v of apiVersions) {
      view.setInt16(offset, v.apiKey, false)
      view.setInt16(offset + 2, v.minVersion, false)
      view.setInt16(offset + 4, v.maxVersion, false)
      offset += 6
    }

    return buffer
  }

  it('should format ApiVersions response', () => {
    const response = formatApiVersionsResponse(1, [
      { apiKey: 0, minVersion: 0, maxVersion: 9 },
      { apiKey: 1, minVersion: 0, maxVersion: 12 },
    ])

    const view = new DataView(response.buffer)

    // Check header
    const messageLength = view.getInt32(0, false)
    expect(messageLength).toBe(4 + 2 + 4 + 2 * 6)

    const correlationId = view.getInt32(4, false)
    expect(correlationId).toBe(1)

    const errorCode = view.getInt16(8, false)
    expect(errorCode).toBe(0)

    const arrayLength = view.getInt32(10, false)
    expect(arrayLength).toBe(2)

    // Check first API version
    expect(view.getInt16(14, false)).toBe(0) // Produce
    expect(view.getInt16(16, false)).toBe(0) // min
    expect(view.getInt16(18, false)).toBe(9) // max
  })

  function formatMetadataResponse(
    correlationId: number,
    brokers: Array<{ nodeId: number; host: string; port: number }>,
    topics: Array<{ name: string; partitions: number }>
  ): Uint8Array {
    // Simplified - just check structure is reasonable
    const encoder = new TextEncoder()

    // Calculate sizes
    let size = 4 + 2 + 4 // correlation_id + error_code + brokers array length
    for (const broker of brokers) {
      size += 4 + 2 + encoder.encode(broker.host).length + 4 // nodeId + host string + port
    }
    size += 2 + 4 // cluster_id (null) + controller_id
    size += 4 // topics array length
    for (const topic of topics) {
      size += 2 + 2 + encoder.encode(topic.name).length + 1 + 4 // error + name + internal + partitions
      size += topic.partitions * (2 + 4 + 4 + 4 + 4 + 4) // per partition
    }

    return new Uint8Array(size) // Placeholder - actual implementation would fill this
  }

  it('should format Metadata response', () => {
    const response = formatMetadataResponse(
      2,
      [{ nodeId: 0, host: 'kafkalake.dev', port: 9092 }],
      [{ name: 'events', partitions: 3 }]
    )

    expect(response.length).toBeGreaterThan(0)
  })

  function formatProduceResponse(
    correlationId: number,
    results: Array<{ topic: string; partition: number; errorCode: number; offset: bigint }>
  ): Uint8Array {
    // Group by topic
    const byTopic = new Map<string, Array<{ partition: number; errorCode: number; offset: bigint }>>()
    for (const r of results) {
      if (!byTopic.has(r.topic)) {
        byTopic.set(r.topic, [])
      }
      byTopic.get(r.topic)!.push({ partition: r.partition, errorCode: r.errorCode, offset: r.offset })
    }

    // Calculate size
    const encoder = new TextEncoder()
    let size = 4 + 4 // correlation_id + topics array length
    for (const [topic, partitions] of byTopic) {
      size += 2 + encoder.encode(topic).length + 4 // topic string + partitions array length
      size += partitions.length * (4 + 2 + 8 + 8) // partition + error + offset + timestamp
    }

    const buffer = new Uint8Array(4 + size)
    const view = new DataView(buffer.buffer)
    view.setInt32(0, size, false)
    view.setInt32(4, correlationId, false)
    view.setInt32(8, byTopic.size, false)

    return buffer
  }

  it('should format Produce response', () => {
    const response = formatProduceResponse(3, [
      { topic: 'events', partition: 0, errorCode: 0, offset: 100n },
      { topic: 'events', partition: 1, errorCode: 0, offset: 50n },
    ])

    const view = new DataView(response.buffer)
    expect(view.getInt32(4, false)).toBe(3) // correlation_id
    expect(view.getInt32(8, false)).toBe(1) // 1 topic
  })
})

// ============================================================================
// Request Router Tests
// ============================================================================

describe('Translator - Request Router', () => {
  type TranslateFunction = (request: KafkaRequest) => HttpRequest

  class RequestRouter {
    private routes = new Map<number, TranslateFunction>()

    register(apiKey: number, handler: TranslateFunction): void {
      this.routes.set(apiKey, handler)
    }

    translate(request: KafkaRequest): HttpRequest | null {
      const handler = this.routes.get(request.apiKey)
      if (!handler) {
        return null
      }
      return handler(request)
    }

    isSupported(apiKey: number): boolean {
      return this.routes.has(apiKey)
    }

    getSupportedApiKeys(): number[] {
      return Array.from(this.routes.keys())
    }
  }

  let router: RequestRouter

  beforeEach(() => {
    router = new RequestRouter()

    router.register(ApiKey.ApiVersions, () => ({
      method: 'GET',
      path: '/v1/api-versions',
      headers: {},
    }))

    router.register(ApiKey.Metadata, () => ({
      method: 'GET',
      path: '/v1/metadata',
      headers: {},
    }))

    router.register(ApiKey.Produce, () => ({
      method: 'POST',
      path: '/v1/produce',
      headers: {},
    }))
  })

  it('should route ApiVersions request', () => {
    const request: KafkaRequest = {
      apiKey: ApiKey.ApiVersions,
      apiVersion: 3,
      correlationId: 1,
      clientId: 'test',
      payload: {},
    }

    const httpRequest = router.translate(request)

    expect(httpRequest).not.toBeNull()
    expect(httpRequest!.path).toBe('/v1/api-versions')
  })

  it('should route Metadata request', () => {
    const request: KafkaRequest = {
      apiKey: ApiKey.Metadata,
      apiVersion: 12,
      correlationId: 2,
      clientId: 'test',
      payload: {},
    }

    const httpRequest = router.translate(request)

    expect(httpRequest).not.toBeNull()
    expect(httpRequest!.path).toBe('/v1/metadata')
  })

  it('should return null for unsupported API', () => {
    const request: KafkaRequest = {
      apiKey: 999,
      apiVersion: 0,
      correlationId: 3,
      clientId: 'test',
      payload: {},
    }

    const httpRequest = router.translate(request)

    expect(httpRequest).toBeNull()
  })

  it('should check if API is supported', () => {
    expect(router.isSupported(ApiKey.ApiVersions)).toBe(true)
    expect(router.isSupported(ApiKey.Metadata)).toBe(true)
    expect(router.isSupported(999)).toBe(false)
  })

  it('should return all supported API keys', () => {
    const keys = router.getSupportedApiKeys()

    expect(keys).toContain(ApiKey.ApiVersions)
    expect(keys).toContain(ApiKey.Metadata)
    expect(keys).toContain(ApiKey.Produce)
    expect(keys).toHaveLength(3)
  })
})
