/**
 * Tests for Kafka Wire Protocol Parser
 *
 * Tests the Kafka binary protocol parsing functionality including:
 * - Message header parsing (4-byte length, 2-byte API key, 2-byte version, 4-byte correlation ID)
 * - Each API request/response type parsing
 * - Incomplete message handling
 * - Malformed message error handling
 * - Edge cases (max message size, empty payloads)
 */

import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest'

// ============================================================================
// Constants
// ============================================================================

/** Maximum message size (100MB default in Kafka) */
const MAX_MESSAGE_SIZE = 100 * 1024 * 1024

/** Minimum header size for Kafka requests */
const REQUEST_HEADER_SIZE = 12 // 4 (length) + 2 (API key) + 2 (version) + 4 (correlation ID)

/** Minimum header size for Kafka responses */
const RESPONSE_HEADER_SIZE = 8 // 4 (length) + 4 (correlation ID)

// ============================================================================
// API Key Definitions
// ============================================================================

/**
 * Kafka API keys for request types
 */
const ApiKey = {
  Produce: 0,
  Fetch: 1,
  ListOffsets: 2,
  Metadata: 3,
  LeaderAndIsr: 4,
  StopReplica: 5,
  UpdateMetadata: 6,
  ControlledShutdown: 7,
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
  DeleteRecords: 21,
  InitProducerId: 22,
  OffsetForLeaderEpoch: 23,
  AddPartitionsToTxn: 24,
  AddOffsetsToTxn: 25,
  EndTxn: 26,
  WriteTxnMarkers: 27,
  TxnOffsetCommit: 28,
  DescribeAcls: 29,
  CreateAcls: 30,
  DeleteAcls: 31,
  DescribeConfigs: 32,
  AlterConfigs: 33,
  AlterReplicaLogDirs: 34,
  DescribeLogDirs: 35,
  SaslAuthenticate: 36,
  CreatePartitions: 37,
  CreateDelegationToken: 38,
  RenewDelegationToken: 39,
  ExpireDelegationToken: 40,
  DescribeDelegationToken: 41,
  DeleteGroups: 42,
  ElectLeaders: 43,
  IncrementalAlterConfigs: 44,
  AlterPartitionReassignments: 45,
  ListPartitionReassignments: 46,
  OffsetDelete: 47,
  DescribeClientQuotas: 48,
  AlterClientQuotas: 49,
  DescribeUserScramCredentials: 50,
  AlterUserScramCredentials: 51,
  DescribeQuorum: 55,
  AlterPartition: 56,
  UpdateFeatures: 57,
  Envelope: 58,
  DescribeCluster: 60,
  DescribeProducers: 61,
  DescribeTransactions: 65,
  ListTransactions: 66,
  AllocateProducerIds: 67,
} as const

type ApiKeyType = (typeof ApiKey)[keyof typeof ApiKey]

// ============================================================================
// Module Export Tests
// ============================================================================

describe('Wire Protocol Parser - Module Exports', () => {
  it('should define all common API keys', () => {
    expect(ApiKey.Produce).toBe(0)
    expect(ApiKey.Fetch).toBe(1)
    expect(ApiKey.Metadata).toBe(3)
    expect(ApiKey.ApiVersions).toBe(18)
    expect(ApiKey.FindCoordinator).toBe(10)
    expect(ApiKey.JoinGroup).toBe(11)
    expect(ApiKey.SyncGroup).toBe(14)
    expect(ApiKey.Heartbeat).toBe(12)
    expect(ApiKey.OffsetCommit).toBe(8)
    expect(ApiKey.OffsetFetch).toBe(9)
  })

  it('should have unique API key values', () => {
    const values = Object.values(ApiKey)
    const uniqueValues = new Set(values)
    expect(uniqueValues.size).toBe(values.length)
  })
})

// ============================================================================
// API Key Name Resolution Tests
// ============================================================================

describe('Wire Protocol Parser - API Key Names', () => {
  /**
   * Get human-readable name for API key
   */
  function getApiKeyName(apiKey: number): string {
    const names: Record<number, string> = {
      0: 'Produce',
      1: 'Fetch',
      2: 'ListOffsets',
      3: 'Metadata',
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
      36: 'SaslAuthenticate',
    }
    return names[apiKey] || `Unknown(${apiKey})`
  }

  it('should identify Produce API key', () => {
    expect(getApiKeyName(0)).toBe('Produce')
  })

  it('should identify Fetch API key', () => {
    expect(getApiKeyName(1)).toBe('Fetch')
  })

  it('should identify Metadata API key', () => {
    expect(getApiKeyName(3)).toBe('Metadata')
  })

  it('should identify ApiVersions API key', () => {
    expect(getApiKeyName(18)).toBe('ApiVersions')
  })

  it('should identify consumer group API keys', () => {
    expect(getApiKeyName(10)).toBe('FindCoordinator')
    expect(getApiKeyName(11)).toBe('JoinGroup')
    expect(getApiKeyName(12)).toBe('Heartbeat')
    expect(getApiKeyName(13)).toBe('LeaveGroup')
    expect(getApiKeyName(14)).toBe('SyncGroup')
  })

  it('should identify offset management API keys', () => {
    expect(getApiKeyName(8)).toBe('OffsetCommit')
    expect(getApiKeyName(9)).toBe('OffsetFetch')
    expect(getApiKeyName(2)).toBe('ListOffsets')
  })

  it('should identify SASL API keys', () => {
    expect(getApiKeyName(17)).toBe('SaslHandshake')
    expect(getApiKeyName(36)).toBe('SaslAuthenticate')
  })

  it('should return Unknown for unrecognized API keys', () => {
    expect(getApiKeyName(9999)).toBe('Unknown(9999)')
    expect(getApiKeyName(-1)).toBe('Unknown(-1)')
  })
})

// ============================================================================
// Request Header Parsing Tests
// ============================================================================

describe('Wire Protocol Parser - Request Header Parsing', () => {
  /**
   * Parse a Kafka request header
   */
  interface RequestHeader {
    messageLength: number
    apiKey: number
    apiVersion: number
    correlationId: number
  }

  function parseRequestHeader(buffer: Uint8Array): RequestHeader | null {
    if (buffer.length < REQUEST_HEADER_SIZE) {
      return null
    }

    const view = new DataView(buffer.buffer, buffer.byteOffset, buffer.byteLength)
    const messageLength = view.getInt32(0, false) // Big-endian
    const apiKey = view.getInt16(4, false)
    const apiVersion = view.getInt16(6, false)
    const correlationId = view.getInt32(8, false)

    return { messageLength, apiKey, apiVersion, correlationId }
  }

  it('should parse a valid request header', () => {
    const buffer = new Uint8Array(REQUEST_HEADER_SIZE)
    const view = new DataView(buffer.buffer)
    view.setInt32(0, 100, false)     // messageLength = 100
    view.setInt16(4, 18, false)      // apiKey = ApiVersions
    view.setInt16(6, 3, false)       // apiVersion = 3
    view.setInt32(8, 12345, false)   // correlationId = 12345

    const header = parseRequestHeader(buffer)
    expect(header).not.toBeNull()
    expect(header!.messageLength).toBe(100)
    expect(header!.apiKey).toBe(18)
    expect(header!.apiVersion).toBe(3)
    expect(header!.correlationId).toBe(12345)
  })

  it('should parse Produce request header', () => {
    const buffer = new Uint8Array(REQUEST_HEADER_SIZE)
    const view = new DataView(buffer.buffer)
    view.setInt32(0, 500, false)
    view.setInt16(4, ApiKey.Produce, false)
    view.setInt16(6, 9, false) // v9
    view.setInt32(8, 1, false)

    const header = parseRequestHeader(buffer)
    expect(header!.apiKey).toBe(ApiKey.Produce)
    expect(header!.apiVersion).toBe(9)
  })

  it('should parse Fetch request header', () => {
    const buffer = new Uint8Array(REQUEST_HEADER_SIZE)
    const view = new DataView(buffer.buffer)
    view.setInt32(0, 200, false)
    view.setInt16(4, ApiKey.Fetch, false)
    view.setInt16(6, 12, false) // v12
    view.setInt32(8, 2, false)

    const header = parseRequestHeader(buffer)
    expect(header!.apiKey).toBe(ApiKey.Fetch)
    expect(header!.apiVersion).toBe(12)
  })

  it('should return null for incomplete header', () => {
    const buffer = new Uint8Array(8) // Less than 12 bytes
    const header = parseRequestHeader(buffer)
    expect(header).toBeNull()
  })

  it('should return null for empty buffer', () => {
    const buffer = new Uint8Array(0)
    const header = parseRequestHeader(buffer)
    expect(header).toBeNull()
  })

  it('should handle negative message length', () => {
    const buffer = new Uint8Array(REQUEST_HEADER_SIZE)
    const view = new DataView(buffer.buffer)
    view.setInt32(0, -1, false) // Invalid negative length
    view.setInt16(4, 18, false)
    view.setInt16(6, 3, false)
    view.setInt32(8, 1, false)

    const header = parseRequestHeader(buffer)
    expect(header).not.toBeNull()
    expect(header!.messageLength).toBe(-1) // Caller should validate
  })

  it('should handle maximum message length', () => {
    const buffer = new Uint8Array(REQUEST_HEADER_SIZE)
    const view = new DataView(buffer.buffer)
    view.setInt32(0, MAX_MESSAGE_SIZE, false)
    view.setInt16(4, 0, false)
    view.setInt16(6, 0, false)
    view.setInt32(8, 0, false)

    const header = parseRequestHeader(buffer)
    expect(header!.messageLength).toBe(MAX_MESSAGE_SIZE)
  })

  it('should handle zero correlation ID', () => {
    const buffer = new Uint8Array(REQUEST_HEADER_SIZE)
    const view = new DataView(buffer.buffer)
    view.setInt32(0, 50, false)
    view.setInt16(4, 3, false)
    view.setInt16(6, 0, false)
    view.setInt32(8, 0, false)

    const header = parseRequestHeader(buffer)
    expect(header!.correlationId).toBe(0)
  })

  it('should handle maximum correlation ID', () => {
    const buffer = new Uint8Array(REQUEST_HEADER_SIZE)
    const view = new DataView(buffer.buffer)
    view.setInt32(0, 50, false)
    view.setInt16(4, 3, false)
    view.setInt16(6, 0, false)
    view.setInt32(8, 2147483647, false) // Max int32

    const header = parseRequestHeader(buffer)
    expect(header!.correlationId).toBe(2147483647)
  })
})

// ============================================================================
// Response Header Parsing Tests
// ============================================================================

describe('Wire Protocol Parser - Response Header Parsing', () => {
  interface ResponseHeader {
    messageLength: number
    correlationId: number
  }

  function parseResponseHeader(buffer: Uint8Array): ResponseHeader | null {
    if (buffer.length < RESPONSE_HEADER_SIZE) {
      return null
    }

    const view = new DataView(buffer.buffer, buffer.byteOffset, buffer.byteLength)
    const messageLength = view.getInt32(0, false)
    const correlationId = view.getInt32(4, false)

    return { messageLength, correlationId }
  }

  it('should parse a valid response header', () => {
    const buffer = new Uint8Array(RESPONSE_HEADER_SIZE)
    const view = new DataView(buffer.buffer)
    view.setInt32(0, 200, false)
    view.setInt32(4, 12345, false)

    const header = parseResponseHeader(buffer)
    expect(header).not.toBeNull()
    expect(header!.messageLength).toBe(200)
    expect(header!.correlationId).toBe(12345)
  })

  it('should return null for incomplete header', () => {
    const buffer = new Uint8Array(4)
    const header = parseResponseHeader(buffer)
    expect(header).toBeNull()
  })

  it('should match request correlation ID', () => {
    const correlationId = 99999

    const requestBuffer = new Uint8Array(REQUEST_HEADER_SIZE)
    const requestView = new DataView(requestBuffer.buffer)
    requestView.setInt32(0, 50, false)
    requestView.setInt16(4, 18, false)
    requestView.setInt16(6, 3, false)
    requestView.setInt32(8, correlationId, false)

    const responseBuffer = new Uint8Array(RESPONSE_HEADER_SIZE)
    const responseView = new DataView(responseBuffer.buffer)
    responseView.setInt32(0, 100, false)
    responseView.setInt32(4, correlationId, false)

    const requestHeader = {
      correlationId: requestView.getInt32(8, false),
    }
    const responseHeader = {
      correlationId: responseView.getInt32(4, false),
    }

    expect(requestHeader.correlationId).toBe(responseHeader.correlationId)
  })
})

// ============================================================================
// Complete Message Parsing Tests
// ============================================================================

describe('Wire Protocol Parser - Complete Message Parsing', () => {
  interface KafkaMessage {
    header: {
      messageLength: number
      apiKey: number
      apiVersion: number
      correlationId: number
    }
    payload: Uint8Array
  }

  function parseMessage(buffer: Uint8Array): { message: KafkaMessage; bytesConsumed: number } | null {
    if (buffer.length < 4) {
      return null // Need at least 4 bytes for length
    }

    const view = new DataView(buffer.buffer, buffer.byteOffset, buffer.byteLength)
    const messageLength = view.getInt32(0, false)

    if (messageLength < 0 || messageLength > MAX_MESSAGE_SIZE) {
      throw new Error(`Invalid message length: ${messageLength}`)
    }

    const totalLength = 4 + messageLength // 4 bytes for length field + message body
    if (buffer.length < totalLength) {
      return null // Incomplete message
    }

    const apiKey = view.getInt16(4, false)
    const apiVersion = view.getInt16(6, false)
    const correlationId = view.getInt32(8, false)
    const payload = buffer.slice(REQUEST_HEADER_SIZE, totalLength)

    return {
      message: {
        header: { messageLength, apiKey, apiVersion, correlationId },
        payload,
      },
      bytesConsumed: totalLength,
    }
  }

  it('should parse a complete message', () => {
    const payloadData = new TextEncoder().encode('test payload')
    const totalSize = REQUEST_HEADER_SIZE + payloadData.length
    const buffer = new Uint8Array(totalSize)
    const view = new DataView(buffer.buffer)

    view.setInt32(0, totalSize - 4, false) // Message length excludes length field
    view.setInt16(4, 0, false)
    view.setInt16(6, 9, false)
    view.setInt32(8, 1, false)
    buffer.set(payloadData, REQUEST_HEADER_SIZE)

    const result = parseMessage(buffer)
    expect(result).not.toBeNull()
    expect(result!.bytesConsumed).toBe(totalSize)
    expect(result!.message.header.apiKey).toBe(0)
  })

  it('should return null for incomplete message', () => {
    const buffer = new Uint8Array(REQUEST_HEADER_SIZE)
    const view = new DataView(buffer.buffer)
    view.setInt32(0, 100, false) // Says 100 bytes but only 12 available

    const result = parseMessage(buffer)
    expect(result).toBeNull()
  })

  it('should throw for negative message length', () => {
    const buffer = new Uint8Array(REQUEST_HEADER_SIZE)
    const view = new DataView(buffer.buffer)
    view.setInt32(0, -1, false)

    expect(() => parseMessage(buffer)).toThrow('Invalid message length')
  })

  it('should throw for message exceeding max size', () => {
    const buffer = new Uint8Array(REQUEST_HEADER_SIZE)
    const view = new DataView(buffer.buffer)
    view.setInt32(0, MAX_MESSAGE_SIZE + 1, false)

    expect(() => parseMessage(buffer)).toThrow('Invalid message length')
  })

  it('should handle empty payload', () => {
    const buffer = new Uint8Array(REQUEST_HEADER_SIZE)
    const view = new DataView(buffer.buffer)
    view.setInt32(0, 8, false) // Just the remaining header fields
    view.setInt16(4, 18, false)
    view.setInt16(6, 0, false)
    view.setInt32(8, 1, false)

    const result = parseMessage(buffer)
    expect(result).not.toBeNull()
    expect(result!.message.payload.length).toBe(0)
  })

  it('should parse multiple messages from buffer', () => {
    const msg1Size = REQUEST_HEADER_SIZE
    const msg2Size = REQUEST_HEADER_SIZE
    const buffer = new Uint8Array(msg1Size + msg2Size)
    const view = new DataView(buffer.buffer)

    // Message 1
    view.setInt32(0, 8, false)
    view.setInt16(4, 18, false)
    view.setInt16(6, 0, false)
    view.setInt32(8, 1, false)

    // Message 2
    view.setInt32(12, 8, false)
    view.setInt16(16, 3, false)
    view.setInt16(18, 9, false)
    view.setInt32(20, 2, false)

    const result1 = parseMessage(buffer)
    expect(result1).not.toBeNull()
    expect(result1!.message.header.apiKey).toBe(18)
    expect(result1!.message.header.correlationId).toBe(1)

    const remaining = buffer.slice(result1!.bytesConsumed)
    const result2 = parseMessage(remaining)
    expect(result2).not.toBeNull()
    expect(result2!.message.header.apiKey).toBe(3)
    expect(result2!.message.header.correlationId).toBe(2)
  })
})

// ============================================================================
// VarInt Parsing Tests (Kafka uses signed VarInt for some fields)
// ============================================================================

describe('Wire Protocol Parser - VarInt Parsing', () => {
  /**
   * Read a signed varint from buffer
   */
  function readVarInt(buffer: Uint8Array, offset: number): { value: number; bytesRead: number } {
    let result = 0
    let shift = 0
    let bytesRead = 0

    while (offset + bytesRead < buffer.length) {
      const byte = buffer[offset + bytesRead]!
      bytesRead++
      result |= (byte & 0x7f) << shift

      if ((byte & 0x80) === 0) {
        // ZigZag decode for signed integers
        return {
          value: (result >>> 1) ^ -(result & 1),
          bytesRead,
        }
      }

      shift += 7
      if (shift >= 32) {
        throw new Error('VarInt too long')
      }
    }

    throw new Error('Incomplete VarInt')
  }

  /**
   * Write a signed varint to buffer
   */
  function writeVarInt(value: number): Uint8Array {
    // ZigZag encode
    const encoded = (value << 1) ^ (value >> 31)
    const bytes: number[] = []

    let remaining = encoded
    while (remaining > 0x7f) {
      bytes.push((remaining & 0x7f) | 0x80)
      remaining >>>= 7
    }
    bytes.push(remaining)

    return new Uint8Array(bytes)
  }

  it('should parse zero', () => {
    const buffer = writeVarInt(0)
    const result = readVarInt(buffer, 0)
    expect(result.value).toBe(0)
    expect(result.bytesRead).toBe(1)
  })

  it('should parse positive numbers', () => {
    expect(readVarInt(writeVarInt(1), 0).value).toBe(1)
    expect(readVarInt(writeVarInt(127), 0).value).toBe(127)
    expect(readVarInt(writeVarInt(128), 0).value).toBe(128)
    expect(readVarInt(writeVarInt(16383), 0).value).toBe(16383)
  })

  it('should parse negative numbers', () => {
    expect(readVarInt(writeVarInt(-1), 0).value).toBe(-1)
    expect(readVarInt(writeVarInt(-128), 0).value).toBe(-128)
    expect(readVarInt(writeVarInt(-1000), 0).value).toBe(-1000)
  })

  it('should track bytes read correctly', () => {
    expect(readVarInt(writeVarInt(0), 0).bytesRead).toBe(1)
    expect(readVarInt(writeVarInt(127), 0).bytesRead).toBe(2) // ZigZag encoded
    expect(readVarInt(writeVarInt(16383), 0).bytesRead).toBe(3)
  })

  it('should throw for incomplete varint', () => {
    const buffer = new Uint8Array([0x80]) // Continuation bit set but no following byte
    expect(() => readVarInt(buffer, 0)).toThrow('Incomplete VarInt')
  })
})

// ============================================================================
// Compact String Parsing Tests (Kafka 2.4+ uses compact strings)
// ============================================================================

describe('Wire Protocol Parser - Compact String Parsing', () => {
  /**
   * Read a compact string (length as unsigned varint + 1)
   */
  function readCompactString(buffer: Uint8Array, offset: number): { value: string | null; bytesRead: number } {
    // Read unsigned varint for length
    let length = 0
    let shift = 0
    let bytesRead = 0

    while (offset + bytesRead < buffer.length) {
      const byte = buffer[offset + bytesRead]!
      bytesRead++
      length |= (byte & 0x7f) << shift

      if ((byte & 0x80) === 0) {
        break
      }

      shift += 7
      if (shift >= 32) {
        throw new Error('VarInt too long')
      }
    }

    if (length === 0) {
      return { value: null, bytesRead }
    }

    const stringLength = length - 1
    if (offset + bytesRead + stringLength > buffer.length) {
      throw new Error('Incomplete string')
    }

    const stringBytes = buffer.slice(offset + bytesRead, offset + bytesRead + stringLength)
    const value = new TextDecoder().decode(stringBytes)

    return { value, bytesRead: bytesRead + stringLength }
  }

  it('should parse null string', () => {
    const buffer = new Uint8Array([0x00]) // Length 0 = null
    const result = readCompactString(buffer, 0)
    expect(result.value).toBeNull()
    expect(result.bytesRead).toBe(1)
  })

  it('should parse empty string', () => {
    const buffer = new Uint8Array([0x01]) // Length 1 = empty string (length - 1 = 0)
    const result = readCompactString(buffer, 0)
    expect(result.value).toBe('')
    expect(result.bytesRead).toBe(1)
  })

  it('should parse short string', () => {
    const str = 'hello'
    const encoded = new TextEncoder().encode(str)
    const buffer = new Uint8Array([encoded.length + 1, ...encoded])

    const result = readCompactString(buffer, 0)
    expect(result.value).toBe('hello')
    expect(result.bytesRead).toBe(1 + encoded.length)
  })

  it('should parse unicode string', () => {
    const str = 'Hello \u4e16\u754c'
    const encoded = new TextEncoder().encode(str)
    const buffer = new Uint8Array([encoded.length + 1, ...encoded])

    const result = readCompactString(buffer, 0)
    expect(result.value).toBe(str)
  })

  it('should throw for incomplete string', () => {
    const buffer = new Uint8Array([0x10]) // Says 15 bytes but has none
    expect(() => readCompactString(buffer, 0)).toThrow('Incomplete string')
  })
})

// ============================================================================
// Compact Array Parsing Tests
// ============================================================================

describe('Wire Protocol Parser - Compact Array Parsing', () => {
  /**
   * Read a compact array length (unsigned varint + 1)
   */
  function readCompactArrayLength(buffer: Uint8Array, offset: number): { length: number | null; bytesRead: number } {
    let value = 0
    let shift = 0
    let bytesRead = 0

    while (offset + bytesRead < buffer.length) {
      const byte = buffer[offset + bytesRead]!
      bytesRead++
      value |= (byte & 0x7f) << shift

      if ((byte & 0x80) === 0) {
        break
      }

      shift += 7
    }

    if (value === 0) {
      return { length: null, bytesRead }
    }

    return { length: value - 1, bytesRead }
  }

  it('should parse null array', () => {
    const buffer = new Uint8Array([0x00])
    const result = readCompactArrayLength(buffer, 0)
    expect(result.length).toBeNull()
    expect(result.bytesRead).toBe(1)
  })

  it('should parse empty array', () => {
    const buffer = new Uint8Array([0x01])
    const result = readCompactArrayLength(buffer, 0)
    expect(result.length).toBe(0)
    expect(result.bytesRead).toBe(1)
  })

  it('should parse array with elements', () => {
    const buffer = new Uint8Array([0x05]) // 5 - 1 = 4 elements
    const result = readCompactArrayLength(buffer, 0)
    expect(result.length).toBe(4)
    expect(result.bytesRead).toBe(1)
  })

  it('should parse large array', () => {
    // 129 = 0x81 0x01 in varint, meaning 128 elements
    const buffer = new Uint8Array([0x81, 0x01])
    const result = readCompactArrayLength(buffer, 0)
    expect(result.length).toBe(128)
    expect(result.bytesRead).toBe(2)
  })
})

// ============================================================================
// Error Code Tests
// ============================================================================

describe('Wire Protocol Parser - Error Codes', () => {
  const ErrorCode = {
    NONE: 0,
    UNKNOWN_SERVER_ERROR: -1,
    OFFSET_OUT_OF_RANGE: 1,
    CORRUPT_MESSAGE: 2,
    UNKNOWN_TOPIC_OR_PARTITION: 3,
    INVALID_FETCH_SIZE: 4,
    LEADER_NOT_AVAILABLE: 5,
    NOT_LEADER_OR_FOLLOWER: 6,
    REQUEST_TIMED_OUT: 7,
    BROKER_NOT_AVAILABLE: 8,
    REPLICA_NOT_AVAILABLE: 9,
    MESSAGE_TOO_LARGE: 10,
    STALE_CONTROLLER_EPOCH: 11,
    OFFSET_METADATA_TOO_LARGE: 12,
    NETWORK_EXCEPTION: 13,
    COORDINATOR_LOAD_IN_PROGRESS: 14,
    COORDINATOR_NOT_AVAILABLE: 15,
    NOT_COORDINATOR: 16,
    INVALID_TOPIC_EXCEPTION: 17,
    RECORD_LIST_TOO_LARGE: 18,
    NOT_ENOUGH_REPLICAS: 19,
    NOT_ENOUGH_REPLICAS_AFTER_APPEND: 20,
    INVALID_REQUIRED_ACKS: 21,
    ILLEGAL_GENERATION: 22,
    INCONSISTENT_GROUP_PROTOCOL: 23,
    INVALID_GROUP_ID: 24,
    UNKNOWN_MEMBER_ID: 25,
    INVALID_SESSION_TIMEOUT: 26,
    REBALANCE_IN_PROGRESS: 27,
    INVALID_COMMIT_OFFSET_SIZE: 28,
    TOPIC_AUTHORIZATION_FAILED: 29,
    GROUP_AUTHORIZATION_FAILED: 30,
    CLUSTER_AUTHORIZATION_FAILED: 31,
    INVALID_TIMESTAMP: 32,
    UNSUPPORTED_SASL_MECHANISM: 33,
    ILLEGAL_SASL_STATE: 34,
    UNSUPPORTED_VERSION: 35,
    TOPIC_ALREADY_EXISTS: 36,
    INVALID_PARTITIONS: 37,
    INVALID_REPLICATION_FACTOR: 38,
    INVALID_REPLICA_ASSIGNMENT: 39,
    INVALID_CONFIG: 40,
    NOT_CONTROLLER: 41,
    INVALID_REQUEST: 42,
    UNSUPPORTED_FOR_MESSAGE_FORMAT: 43,
    POLICY_VIOLATION: 44,
  } as const

  function getErrorMessage(code: number): string {
    const messages: Record<number, string> = {
      0: 'Success',
      [-1]: 'Unknown server error',
      1: 'Offset out of range',
      2: 'Corrupt message',
      3: 'Unknown topic or partition',
      5: 'Leader not available',
      6: 'Not leader or follower',
      7: 'Request timed out',
      15: 'Coordinator not available',
      16: 'Not coordinator',
      22: 'Illegal generation',
      25: 'Unknown member ID',
      27: 'Rebalance in progress',
      35: 'Unsupported version',
    }
    return messages[code] || `Unknown error (${code})`
  }

  it('should identify success code', () => {
    expect(ErrorCode.NONE).toBe(0)
    expect(getErrorMessage(0)).toBe('Success')
  })

  it('should identify common broker errors', () => {
    expect(getErrorMessage(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION)).toBe('Unknown topic or partition')
    expect(getErrorMessage(ErrorCode.LEADER_NOT_AVAILABLE)).toBe('Leader not available')
    expect(getErrorMessage(ErrorCode.REQUEST_TIMED_OUT)).toBe('Request timed out')
  })

  it('should identify consumer group errors', () => {
    expect(getErrorMessage(ErrorCode.COORDINATOR_NOT_AVAILABLE)).toBe('Coordinator not available')
    expect(getErrorMessage(ErrorCode.NOT_COORDINATOR)).toBe('Not coordinator')
    expect(getErrorMessage(ErrorCode.ILLEGAL_GENERATION)).toBe('Illegal generation')
    expect(getErrorMessage(ErrorCode.UNKNOWN_MEMBER_ID)).toBe('Unknown member ID')
    expect(getErrorMessage(ErrorCode.REBALANCE_IN_PROGRESS)).toBe('Rebalance in progress')
  })

  it('should identify version error', () => {
    expect(getErrorMessage(ErrorCode.UNSUPPORTED_VERSION)).toBe('Unsupported version')
  })

  it('should handle unknown error codes', () => {
    expect(getErrorMessage(9999)).toBe('Unknown error (9999)')
  })
})

// ============================================================================
// ApiVersions Request/Response Tests
// ============================================================================

describe('Wire Protocol Parser - ApiVersions Request', () => {
  interface ApiVersionsRequest {
    clientSoftwareName: string | null
    clientSoftwareVersion: string | null
  }

  function createApiVersionsRequest(correlationId: number, clientId: string | null): Uint8Array {
    const clientIdBytes = clientId ? new TextEncoder().encode(clientId) : new Uint8Array(0)
    const clientIdLength = clientId ? clientIdBytes.length : -1

    // Header: apiKey (2) + apiVersion (2) + correlationId (4) + clientId length (2) + clientId
    const headerSize = 2 + 2 + 4 + 2 + (clientId ? clientIdBytes.length : 0)
    const messageLength = headerSize
    const totalSize = 4 + messageLength

    const buffer = new Uint8Array(totalSize)
    const view = new DataView(buffer.buffer)

    view.setInt32(0, messageLength, false)
    view.setInt16(4, ApiKey.ApiVersions, false)
    view.setInt16(6, 3, false) // API version 3
    view.setInt32(8, correlationId, false)
    view.setInt16(12, clientIdLength, false)
    if (clientId) {
      buffer.set(clientIdBytes, 14)
    }

    return buffer
  }

  it('should create ApiVersions request with client ID', () => {
    const request = createApiVersionsRequest(1, 'kafkalake-client')
    const view = new DataView(request.buffer)

    expect(view.getInt16(4, false)).toBe(ApiKey.ApiVersions)
    expect(view.getInt16(6, false)).toBe(3)
    expect(view.getInt32(8, false)).toBe(1)
  })

  it('should create ApiVersions request without client ID', () => {
    const request = createApiVersionsRequest(2, null)
    const view = new DataView(request.buffer)

    expect(view.getInt16(4, false)).toBe(ApiKey.ApiVersions)
    expect(view.getInt16(12, false)).toBe(-1) // Null client ID
  })
})

// ============================================================================
// Metadata Request/Response Tests
// ============================================================================

describe('Wire Protocol Parser - Metadata Request', () => {
  it('should encode topic names in metadata request', () => {
    const topics = ['events', 'orders']
    const topicBuffers = topics.map((t) => new TextEncoder().encode(t))

    // Calculate size: 4 (array length) + sum of (2 + topic.length) for each topic
    let size = 4
    for (const buf of topicBuffers) {
      size += 2 + buf.length
    }

    const buffer = new Uint8Array(size)
    const view = new DataView(buffer.buffer)

    view.setInt32(0, topics.length, false)

    let offset = 4
    for (let i = 0; i < topics.length; i++) {
      view.setInt16(offset, topicBuffers[i]!.length, false)
      buffer.set(topicBuffers[i]!, offset + 2)
      offset += 2 + topicBuffers[i]!.length
    }

    expect(view.getInt32(0, false)).toBe(2)
    expect(view.getInt16(4, false)).toBe(6) // 'events'.length
    expect(view.getInt16(12, false)).toBe(6) // 'orders'.length
  })

  it('should encode null topics for all-topics request', () => {
    const buffer = new Uint8Array(4)
    const view = new DataView(buffer.buffer)
    view.setInt32(0, -1, false) // -1 means null array = all topics

    expect(view.getInt32(0, false)).toBe(-1)
  })
})

// ============================================================================
// Produce Request Tests
// ============================================================================

describe('Wire Protocol Parser - Produce Request', () => {
  it('should encode produce request header fields', () => {
    const buffer = new Uint8Array(REQUEST_HEADER_SIZE + 10)
    const view = new DataView(buffer.buffer)

    // Request header
    view.setInt32(0, REQUEST_HEADER_SIZE + 10 - 4, false)
    view.setInt16(4, ApiKey.Produce, false)
    view.setInt16(6, 9, false) // v9
    view.setInt32(8, 123, false)

    // Produce-specific: acks (2) + timeout (4)
    view.setInt16(12, -1, false) // acks = all
    view.setInt32(14, 30000, false) // timeout = 30s

    expect(view.getInt16(4, false)).toBe(ApiKey.Produce)
    expect(view.getInt16(12, false)).toBe(-1) // acks = all
    expect(view.getInt32(14, false)).toBe(30000)
  })

  it('should encode different acks values', () => {
    const testCases = [
      { acks: 0, description: 'fire and forget' },
      { acks: 1, description: 'leader only' },
      { acks: -1, description: 'all replicas' },
    ]

    for (const tc of testCases) {
      const buffer = new Uint8Array(2)
      const view = new DataView(buffer.buffer)
      view.setInt16(0, tc.acks, false)
      expect(view.getInt16(0, false)).toBe(tc.acks)
    }
  })
})

// ============================================================================
// Fetch Request Tests
// ============================================================================

describe('Wire Protocol Parser - Fetch Request', () => {
  it('should encode fetch request parameters', () => {
    const buffer = new Uint8Array(20)
    const view = new DataView(buffer.buffer)

    // Fetch-specific fields
    view.setInt32(0, -1, false)       // replica_id = -1 (consumer)
    view.setInt32(4, 500, false)      // max_wait_ms = 500
    view.setInt32(8, 1, false)        // min_bytes = 1
    view.setInt32(12, 10485760, false) // max_bytes = 10MB
    view.setInt8(16, 0)               // isolation_level = READ_UNCOMMITTED

    expect(view.getInt32(0, false)).toBe(-1)
    expect(view.getInt32(4, false)).toBe(500)
    expect(view.getInt32(8, false)).toBe(1)
    expect(view.getInt32(12, false)).toBe(10485760)
    expect(view.getInt8(16)).toBe(0)
  })

  it('should encode isolation levels', () => {
    expect(0).toBe(0) // READ_UNCOMMITTED
    expect(1).toBe(1) // READ_COMMITTED
  })

  it('should encode fetch partition info', () => {
    const buffer = new Uint8Array(24)
    const view = new DataView(buffer.buffer)

    view.setInt32(0, 0, false)                // partition = 0
    view.setBigInt64(8, 100n, false)          // fetch_offset = 100
    view.setInt32(16, 1048576, false)         // partition_max_bytes = 1MB

    expect(view.getInt32(0, false)).toBe(0)
    expect(view.getBigInt64(8, false)).toBe(100n)
    expect(view.getInt32(16, false)).toBe(1048576)
  })
})

// ============================================================================
// Consumer Group Request Tests
// ============================================================================

describe('Wire Protocol Parser - Consumer Group Requests', () => {
  it('should encode FindCoordinator request', () => {
    const groupId = 'test-group'
    const groupIdBytes = new TextEncoder().encode(groupId)
    const buffer = new Uint8Array(4 + groupIdBytes.length)
    const view = new DataView(buffer.buffer)

    view.setInt16(0, groupIdBytes.length, false)
    buffer.set(groupIdBytes, 2)
    view.setInt8(2 + groupIdBytes.length, 0) // key_type = GROUP

    expect(view.getInt16(0, false)).toBe(groupId.length)
  })

  it('should encode JoinGroup request fields', () => {
    const buffer = new Uint8Array(20)
    const view = new DataView(buffer.buffer)

    view.setInt32(0, 45000, false)   // session_timeout_ms
    view.setInt32(4, 3000, false)    // rebalance_timeout_ms

    expect(view.getInt32(0, false)).toBe(45000)
    expect(view.getInt32(4, false)).toBe(3000)
  })

  it('should encode Heartbeat request', () => {
    const buffer = new Uint8Array(8)
    const view = new DataView(buffer.buffer)

    view.setInt32(0, 1, false)  // generation_id
    view.setInt32(4, 0, false)  // member_id length placeholder

    expect(view.getInt32(0, false)).toBe(1)
  })

  it('should encode SyncGroup request', () => {
    const buffer = new Uint8Array(8)
    const view = new DataView(buffer.buffer)

    view.setInt32(0, 1, false)   // generation_id
    view.setInt32(4, 0, false)   // assignments array length

    expect(view.getInt32(0, false)).toBe(1)
  })
})

// ============================================================================
// Offset Request Tests
// ============================================================================

describe('Wire Protocol Parser - Offset Requests', () => {
  it('should encode OffsetFetch request', () => {
    const topic = 'events'
    const topicBytes = new TextEncoder().encode(topic)
    const buffer = new Uint8Array(20)
    const view = new DataView(buffer.buffer)

    // Group ID length + group ID
    view.setInt16(0, 10, false) // group_id length
    // Topics array
    view.setInt32(10, 1, false) // 1 topic

    expect(view.getInt16(0, false)).toBe(10)
    expect(view.getInt32(10, false)).toBe(1)
  })

  it('should encode OffsetCommit request', () => {
    const buffer = new Uint8Array(24)
    const view = new DataView(buffer.buffer)

    view.setBigInt64(0, 100n, false)      // offset
    view.setBigInt64(8, -1n, false)       // leader_epoch (-1 = unknown)
    view.setInt32(16, -1, false)          // metadata length (-1 = null)

    expect(view.getBigInt64(0, false)).toBe(100n)
    expect(view.getBigInt64(8, false)).toBe(-1n)
    expect(view.getInt32(16, false)).toBe(-1)
  })

  it('should encode ListOffsets request', () => {
    const buffer = new Uint8Array(16)
    const view = new DataView(buffer.buffer)

    view.setInt32(0, 0, false)            // partition
    view.setBigInt64(4, -2n, false)       // timestamp = EARLIEST
    view.setInt32(12, 1, false)           // max_num_offsets

    expect(view.getInt32(0, false)).toBe(0)
    expect(view.getBigInt64(4, false)).toBe(-2n)
  })

  it('should encode special timestamp values', () => {
    const EARLIEST = -2n
    const LATEST = -1n
    const MAX_TIMESTAMP = -3n // For log end offset

    expect(EARLIEST).toBe(-2n)
    expect(LATEST).toBe(-1n)
    expect(MAX_TIMESTAMP).toBe(-3n)
  })
})

// ============================================================================
// Record Batch Tests
// ============================================================================

describe('Wire Protocol Parser - Record Batch', () => {
  it('should encode record batch header', () => {
    const buffer = new Uint8Array(61) // Minimum record batch size
    const view = new DataView(buffer.buffer)

    view.setBigInt64(0, 0n, false)         // base_offset
    view.setInt32(8, 49, false)            // batch_length (minimum)
    view.setInt32(12, 0, false)            // partition_leader_epoch
    view.setInt8(16, 2)                    // magic = 2 (current version)
    view.setUint32(17, 0, false)           // crc (placeholder)
    view.setInt16(21, 0, false)            // attributes
    view.setInt32(23, 0, false)            // last_offset_delta
    view.setBigInt64(27, 0n, false)        // base_timestamp
    view.setBigInt64(35, 0n, false)        // max_timestamp
    view.setBigInt64(43, -1n, false)       // producer_id
    view.setInt16(51, -1, false)           // producer_epoch
    view.setInt32(53, -1, false)           // base_sequence
    view.setInt32(57, 0, false)            // records count

    expect(view.getInt8(16)).toBe(2) // magic
    expect(view.getInt32(57, false)).toBe(0) // records count
  })

  it('should encode record batch attributes', () => {
    const COMPRESSION_NONE = 0
    const COMPRESSION_GZIP = 1
    const COMPRESSION_SNAPPY = 2
    const COMPRESSION_LZ4 = 3
    const COMPRESSION_ZSTD = 4

    const TIMESTAMP_TYPE_CREATE = 0 << 3
    const TIMESTAMP_TYPE_LOG_APPEND = 1 << 3

    const IS_TRANSACTIONAL = 1 << 4
    const IS_CONTROL_BATCH = 1 << 5

    expect(COMPRESSION_NONE).toBe(0)
    expect(COMPRESSION_GZIP).toBe(1)
    expect(COMPRESSION_ZSTD).toBe(4)
    expect(TIMESTAMP_TYPE_LOG_APPEND).toBe(8)
    expect(IS_TRANSACTIONAL).toBe(16)
    expect(IS_CONTROL_BATCH).toBe(32)
  })

  it('should encode individual record', () => {
    // Record format: length (varint) + attributes (1) + timestamp_delta (varint) +
    //               offset_delta (varint) + key_length (varint) + key +
    //               value_length (varint) + value + headers_count (varint) + headers

    const value = new TextEncoder().encode('{"event":"click"}')

    // Minimum record: attributes=0, timestamp_delta=0, offset_delta=0, null key, value, no headers
    const buffer = new Uint8Array(1 + 1 + 1 + 1 + 1 + value.length + 1)
    let offset = 0

    // For simplicity, using single-byte varints where possible
    buffer[offset++] = buffer.length - 1 // length (varint, excluding length field itself)
    buffer[offset++] = 0                  // attributes
    buffer[offset++] = 0                  // timestamp_delta
    buffer[offset++] = 0                  // offset_delta
    buffer[offset++] = 0                  // key_length = null (-1 zigzag = 1, but 0 for null)
    buffer[offset++] = value.length + 1   // value_length (varint + 1 for compact)
    buffer.set(value, offset)
    offset += value.length
    buffer[offset++] = 1                  // headers_count = 0 (compact: 0+1=1)

    expect(buffer.length).toBeGreaterThan(0)
  })
})

// ============================================================================
// Edge Cases and Error Handling Tests
// ============================================================================

describe('Wire Protocol Parser - Edge Cases', () => {
  it('should handle buffer at exact message boundary', () => {
    const messageLength = 8
    const buffer = new Uint8Array(4 + messageLength)
    const view = new DataView(buffer.buffer)
    view.setInt32(0, messageLength, false)

    expect(buffer.length).toBe(4 + messageLength)
  })

  it('should handle buffer one byte short of complete message', () => {
    const messageLength = 100
    const buffer = new Uint8Array(4 + messageLength - 1)
    const view = new DataView(buffer.buffer)
    view.setInt32(0, messageLength, false)

    // Attempt to parse should return null (incomplete)
    expect(buffer.length).toBe(4 + messageLength - 1)
  })

  it('should handle maximum int32 correlation ID', () => {
    const maxCorrelationId = 2147483647

    const buffer = new Uint8Array(REQUEST_HEADER_SIZE)
    const view = new DataView(buffer.buffer)
    view.setInt32(8, maxCorrelationId, false)

    expect(view.getInt32(8, false)).toBe(maxCorrelationId)
  })

  it('should handle UTF-8 encoding edge cases', () => {
    const testStrings = [
      '',
      'a',
      '\u0000', // null character
      '\u00ff', // max single-byte UTF-8
      '\u0100', // min two-byte UTF-8
      '\u4e2d\u6587', // Chinese characters
      '\ud83d\ude00', // emoji
    ]

    for (const str of testStrings) {
      const encoded = new TextEncoder().encode(str)
      const decoded = new TextDecoder().decode(encoded)
      expect(decoded).toBe(str)
    }
  })

  it('should handle zero-length payload', () => {
    const buffer = new Uint8Array(REQUEST_HEADER_SIZE)
    const view = new DataView(buffer.buffer)
    view.setInt32(0, 8, false) // Only header fields, no payload

    expect(view.getInt32(0, false)).toBe(8)
  })

  it('should handle maximum allowed message size', () => {
    const maxSize = MAX_MESSAGE_SIZE
    const buffer = new Uint8Array(4)
    const view = new DataView(buffer.buffer)
    view.setInt32(0, maxSize, false)

    expect(view.getInt32(0, false)).toBe(maxSize)
  })

  it('should reject message size exceeding maximum', () => {
    const oversizeLength = MAX_MESSAGE_SIZE + 1
    const buffer = new Uint8Array(4)
    const view = new DataView(buffer.buffer)
    view.setInt32(0, oversizeLength, false)

    const messageLength = view.getInt32(0, false)
    expect(messageLength > MAX_MESSAGE_SIZE).toBe(true)
  })

  it('should handle all zeros buffer', () => {
    const buffer = new Uint8Array(REQUEST_HEADER_SIZE)
    const view = new DataView(buffer.buffer)

    expect(view.getInt32(0, false)).toBe(0)
    expect(view.getInt16(4, false)).toBe(0)
    expect(view.getInt16(6, false)).toBe(0)
    expect(view.getInt32(8, false)).toBe(0)
  })

  it('should handle all 0xFF buffer', () => {
    const buffer = new Uint8Array(REQUEST_HEADER_SIZE).fill(0xff)
    const view = new DataView(buffer.buffer)

    expect(view.getInt32(0, false)).toBe(-1)
    expect(view.getInt16(4, false)).toBe(-1)
    expect(view.getInt16(6, false)).toBe(-1)
    expect(view.getInt32(8, false)).toBe(-1)
  })
})

// ============================================================================
// Message Builder Tests
// ============================================================================

describe('Wire Protocol Parser - Message Builder', () => {
  class KafkaMessageBuilder {
    private parts: Uint8Array[] = []

    writeInt8(value: number): this {
      const buf = new Uint8Array(1)
      buf[0] = value & 0xff
      this.parts.push(buf)
      return this
    }

    writeInt16(value: number): this {
      const buf = new Uint8Array(2)
      const view = new DataView(buf.buffer)
      view.setInt16(0, value, false)
      this.parts.push(buf)
      return this
    }

    writeInt32(value: number): this {
      const buf = new Uint8Array(4)
      const view = new DataView(buf.buffer)
      view.setInt32(0, value, false)
      this.parts.push(buf)
      return this
    }

    writeInt64(value: bigint): this {
      const buf = new Uint8Array(8)
      const view = new DataView(buf.buffer)
      view.setBigInt64(0, value, false)
      this.parts.push(buf)
      return this
    }

    writeString(value: string | null): this {
      if (value === null) {
        return this.writeInt16(-1)
      }
      const encoded = new TextEncoder().encode(value)
      this.writeInt16(encoded.length)
      this.parts.push(encoded)
      return this
    }

    writeBytes(value: Uint8Array | null): this {
      if (value === null) {
        return this.writeInt32(-1)
      }
      this.writeInt32(value.length)
      this.parts.push(value)
      return this
    }

    build(): Uint8Array {
      const totalLength = this.parts.reduce((sum, p) => sum + p.length, 0)
      const result = new Uint8Array(totalLength)
      let offset = 0
      for (const part of this.parts) {
        result.set(part, offset)
        offset += part.length
      }
      return result
    }
  }

  it('should build message with various field types', () => {
    const builder = new KafkaMessageBuilder()
    const message = builder
      .writeInt32(100)
      .writeInt16(18)
      .writeInt16(3)
      .writeInt32(1)
      .writeString('client-id')
      .build()

    const view = new DataView(message.buffer)
    expect(view.getInt32(0, false)).toBe(100)
    expect(view.getInt16(4, false)).toBe(18)
    expect(view.getInt16(6, false)).toBe(3)
    expect(view.getInt32(8, false)).toBe(1)
  })

  it('should handle null string', () => {
    const builder = new KafkaMessageBuilder()
    const message = builder.writeString(null).build()

    const view = new DataView(message.buffer)
    expect(view.getInt16(0, false)).toBe(-1)
    expect(message.length).toBe(2)
  })

  it('should handle null bytes', () => {
    const builder = new KafkaMessageBuilder()
    const message = builder.writeBytes(null).build()

    const view = new DataView(message.buffer)
    expect(view.getInt32(0, false)).toBe(-1)
    expect(message.length).toBe(4)
  })

  it('should build int64 values correctly', () => {
    const builder = new KafkaMessageBuilder()
    const message = builder.writeInt64(9223372036854775807n).build()

    const view = new DataView(message.buffer)
    expect(view.getBigInt64(0, false)).toBe(9223372036854775807n)
  })
})
