/**
 * Kafka Wire Protocol to KafkaLake HTTP API Translator
 *
 * Converts between Kafka binary protocol requests and KafkaLake HTTP API calls.
 * This enables native Kafka clients to communicate with KafkaLake through a
 * protocol-translating proxy.
 *
 * Supported Kafka APIs:
 * - ApiVersions (18): Return supported API versions
 * - Metadata (3): Topic/partition discovery
 * - Produce (0): Message production
 * - Fetch (1): Message consumption
 * - FindCoordinator (10): Consumer group coordinator lookup
 * - OffsetFetch (9): Fetch committed offsets
 * - OffsetCommit (8): Commit offsets
 *
 * @module wire-protocol/translator
 */

import type {
  ProduceMessage,
  KafkaLakeMessage,
  QueryFilter,
} from '../types.js'
import type {
  SaslHandshakeRequest,
  SaslHandshakeResponse,
  SaslAuthenticateRequest,
  SaslAuthenticateResponse,
  AuthenticationState,
} from './sasl-handler.js'
import { SaslHandler, createAuthenticationState } from './sasl-handler.js'
import {
  VERSION_HEADER,
  API_VERSION,
} from '../api/index.js'
import type {
  ProduceResponse,
  ReadResponse,
  MetadataResponse,
} from '../api/schemas.js'

// =============================================================================
// Kafka API Keys
// =============================================================================

/**
 * Kafka protocol API keys
 * @see https://kafka.apache.org/protocol#protocol_api_keys
 */
export enum KafkaApiKey {
  Produce = 0,
  Fetch = 1,
  ListOffsets = 2,
  Metadata = 3,
  OffsetCommit = 8,
  OffsetFetch = 9,
  FindCoordinator = 10,
  JoinGroup = 11,
  Heartbeat = 12,
  LeaveGroup = 13,
  SyncGroup = 14,
  DescribeGroups = 15,
  ListGroups = 16,
  SaslHandshake = 17,
  ApiVersions = 18,
  CreateTopics = 19,
  DeleteTopics = 20,
  InitProducerId = 22,
  EndTxn = 26,
  SaslAuthenticate = 36,
}

// =============================================================================
// Kafka Error Codes
// =============================================================================

/**
 * Kafka protocol error codes
 * @see https://kafka.apache.org/protocol#protocol_error_codes
 */
export enum KafkaErrorCode {
  None = 0,
  Unknown = -1,
  OffsetOutOfRange = 1,
  CorruptMessage = 2,
  UnknownTopicOrPartition = 3,
  InvalidFetchSize = 4,
  LeaderNotAvailable = 5,
  NotLeaderOrFollower = 6,
  RequestTimedOut = 7,
  BrokerNotAvailable = 8,
  ReplicaNotAvailable = 9,
  MessageTooLarge = 10,
  StaleControllerEpoch = 11,
  OffsetMetadataTooLarge = 12,
  NetworkException = 13,
  CoordinatorLoadInProgress = 14,
  CoordinatorNotAvailable = 15,
  NotCoordinator = 16,
  InvalidTopicException = 17,
  RecordListTooLarge = 18,
  NotEnoughReplicas = 19,
  NotEnoughReplicasAfterAppend = 20,
  InvalidRequiredAcks = 21,
  IllegalGeneration = 22,
  InconsistentGroupProtocol = 23,
  InvalidGroupId = 24,
  UnknownMemberId = 25,
  InvalidSessionTimeout = 26,
  RebalanceInProgress = 27,
  InvalidCommitOffsetSize = 28,
  TopicAuthorizationFailed = 29,
  GroupAuthorizationFailed = 30,
  ClusterAuthorizationFailed = 31,
  InvalidTimestamp = 32,
  UnsupportedSaslMechanism = 33,
  IllegalSaslState = 34,
  UnsupportedVersion = 35,
  TopicAlreadyExists = 36,
  InvalidPartitions = 37,
  InvalidReplicationFactor = 38,
  InvalidReplicaAssignment = 39,
  InvalidConfig = 40,
  NotController = 41,
  InvalidRequest = 42,
  UnsupportedForMessageFormat = 43,
  PolicyViolation = 44,
  OutOfOrderSequenceNumber = 45,
  DuplicateSequenceNumber = 46,
  InvalidProducerEpoch = 47,
  InvalidTxnState = 48,
  InvalidProducerIdMapping = 49,
  InvalidTransactionTimeout = 50,
  ConcurrentTransactions = 51,
  TransactionCoordinatorFenced = 52,
  TransactionalIdAuthorizationFailed = 53,
  SecurityDisabled = 54,
  OperationNotAttempted = 55,
  KafkaStorageError = 56,
  LogDirNotFound = 57,
  SaslAuthenticationFailed = 58,
  UnknownProducerId = 59,
  ReassignmentInProgress = 60,
  DelegationTokenAuthDisabled = 61,
  DelegationTokenNotFound = 62,
  DelegationTokenOwnerMismatch = 63,
  DelegationTokenRequestNotAllowed = 64,
  DelegationTokenAuthorizationFailed = 65,
  DelegationTokenExpired = 66,
  InvalidPrincipalType = 67,
  NonEmptyGroup = 68,
  GroupIdNotFound = 69,
  FetchSessionIdNotFound = 70,
  InvalidFetchSessionEpoch = 71,
  ListenerNotFound = 72,
  TopicDeletionDisabled = 73,
  FencedLeaderEpoch = 74,
  UnknownLeaderEpoch = 75,
  UnsupportedCompressionType = 76,
  StaleBrokerEpoch = 77,
  OffsetNotAvailable = 78,
  MemberIdRequired = 79,
  PreferredLeaderNotAvailable = 80,
  GroupMaxSizeReached = 81,
  FencedInstanceId = 82,
  EligibleLeadersNotAvailable = 83,
  ElectionNotNeeded = 84,
  NoReassignmentInProgress = 85,
  GroupSubscribedToTopic = 86,
  InvalidRecord = 87,
  UnstableOffsetCommit = 88,
}

// =============================================================================
// API Version Information
// =============================================================================

/**
 * Supported API version range for each API key
 */
export interface ApiVersionRange {
  apiKey: KafkaApiKey
  minVersion: number
  maxVersion: number
}

/**
 * API versions supported by this translator
 */
export const SUPPORTED_API_VERSIONS: ApiVersionRange[] = [
  { apiKey: KafkaApiKey.ApiVersions, minVersion: 0, maxVersion: 3 },
  { apiKey: KafkaApiKey.Metadata, minVersion: 0, maxVersion: 12 },
  { apiKey: KafkaApiKey.Produce, minVersion: 0, maxVersion: 9 },
  { apiKey: KafkaApiKey.Fetch, minVersion: 0, maxVersion: 13 },
  { apiKey: KafkaApiKey.FindCoordinator, minVersion: 0, maxVersion: 4 },
  { apiKey: KafkaApiKey.OffsetFetch, minVersion: 0, maxVersion: 8 },
  { apiKey: KafkaApiKey.OffsetCommit, minVersion: 0, maxVersion: 8 },
  { apiKey: KafkaApiKey.ListOffsets, minVersion: 0, maxVersion: 7 },
  { apiKey: KafkaApiKey.JoinGroup, minVersion: 0, maxVersion: 7 },
  { apiKey: KafkaApiKey.Heartbeat, minVersion: 0, maxVersion: 4 },
  { apiKey: KafkaApiKey.LeaveGroup, minVersion: 0, maxVersion: 4 },
  { apiKey: KafkaApiKey.SyncGroup, minVersion: 0, maxVersion: 5 },
  { apiKey: KafkaApiKey.SaslHandshake, minVersion: 0, maxVersion: 1 },
  { apiKey: KafkaApiKey.SaslAuthenticate, minVersion: 0, maxVersion: 2 },
]

// =============================================================================
// Request/Response Types
// =============================================================================

/**
 * Kafka request header
 */
export interface KafkaRequestHeader {
  apiKey: KafkaApiKey
  apiVersion: number
  correlationId: number
  clientId?: string
}

/**
 * Kafka response header
 */
export interface KafkaResponseHeader {
  correlationId: number
}

// --- ApiVersions ---

export interface ApiVersionsRequest {
  clientSoftwareName?: string
  clientSoftwareVersion?: string
}

export interface ApiVersionsResponse {
  errorCode: KafkaErrorCode
  apiVersions: ApiVersionRange[]
  throttleTimeMs?: number
}

// --- Metadata ---

export interface MetadataRequest {
  topics: string[] | null  // null means all topics
  allowAutoTopicCreation?: boolean
  includeClusterAuthorizedOperations?: boolean
  includeTopicAuthorizedOperations?: boolean
}

export interface BrokerMetadata {
  nodeId: number
  host: string
  port: number
  rack?: string
}

export interface PartitionMetadata {
  errorCode: KafkaErrorCode
  partitionIndex: number
  leaderId: number
  leaderEpoch?: number
  replicaNodes: number[]
  isrNodes: number[]
  offlineReplicas?: number[]
}

export interface TopicMetadata {
  errorCode: KafkaErrorCode
  name: string
  isInternal: boolean
  partitions: PartitionMetadata[]
  topicAuthorizedOperations?: number
}

export interface MetadataKafkaResponse {
  throttleTimeMs?: number
  brokers: BrokerMetadata[]
  clusterId?: string
  controllerId: number
  topics: TopicMetadata[]
  clusterAuthorizedOperations?: number
}

// --- Produce ---

export interface ProduceRequestPartition {
  index: number
  records: ProduceRequestRecord[]
}

export interface ProduceRequestRecord {
  key?: Uint8Array
  value: Uint8Array
  headers?: Array<{ key: string; value: Uint8Array }>
  timestamp?: bigint
}

export interface ProduceRequestTopic {
  name: string
  partitions: ProduceRequestPartition[]
}

export interface ProduceKafkaRequest {
  transactionalId?: string
  acks: number
  timeoutMs: number
  topics: ProduceRequestTopic[]
}

export interface ProduceResponsePartition {
  index: number
  errorCode: KafkaErrorCode
  baseOffset: bigint
  logAppendTimeMs?: bigint
  logStartOffset?: bigint
  recordErrors?: Array<{
    batchIndex: number
    batchIndexErrorMessage?: string
  }>
  errorMessage?: string
}

export interface ProduceResponseTopic {
  name: string
  partitions: ProduceResponsePartition[]
}

export interface ProduceKafkaResponse {
  topics: ProduceResponseTopic[]
  throttleTimeMs?: number
}

// --- Fetch ---

export interface FetchRequestPartition {
  partition: number
  currentLeaderEpoch?: number
  fetchOffset: bigint
  lastFetchedEpoch?: number
  logStartOffset?: bigint
  partitionMaxBytes: number
}

export interface FetchRequestTopic {
  topic: string
  partitions: FetchRequestPartition[]
}

export interface FetchKafkaRequest {
  replicaId?: number
  maxWaitMs: number
  minBytes: number
  maxBytes?: number
  isolationLevel?: number
  sessionId?: number
  sessionEpoch?: number
  topics: FetchRequestTopic[]
  forgottenTopicsData?: Array<{ topic: string; partitions: number[] }>
  rackId?: string
}

export interface FetchResponseRecord {
  offset: bigint
  timestamp: bigint
  key?: Uint8Array | undefined
  value: Uint8Array
  headers?: Array<{ key: string; value: Uint8Array }> | undefined
}

export interface FetchResponsePartition {
  partitionIndex: number
  errorCode: KafkaErrorCode
  highWatermark: bigint
  lastStableOffset?: bigint
  logStartOffset?: bigint
  abortedTransactions?: Array<{
    producerId: bigint
    firstOffset: bigint
  }>
  preferredReadReplica?: number
  records: FetchResponseRecord[]
}

export interface FetchResponseTopic {
  topic: string
  partitions: FetchResponsePartition[]
}

export interface FetchKafkaResponse {
  throttleTimeMs?: number
  errorCode?: KafkaErrorCode
  sessionId?: number
  topics: FetchResponseTopic[]
}

// --- FindCoordinator ---

export interface FindCoordinatorRequest {
  key: string
  keyType: number  // 0 = group, 1 = transaction
  coordinatorKeys?: string[]
}

export interface Coordinator {
  key: string
  nodeId: number
  host: string
  port: number
  errorCode: KafkaErrorCode
  errorMessage?: string
}

export interface FindCoordinatorResponse {
  throttleTimeMs?: number
  errorCode?: KafkaErrorCode
  errorMessage?: string
  nodeId?: number
  host?: string
  port?: number
  coordinators?: Coordinator[]
}

// --- OffsetFetch ---

export interface OffsetFetchRequestTopic {
  name: string
  partitionIndexes: number[]
}

export interface OffsetFetchRequestGroup {
  groupId: string
  topics?: OffsetFetchRequestTopic[] | null
}

export interface OffsetFetchRequest {
  groupId?: string
  topics?: OffsetFetchRequestTopic[] | null
  groups?: OffsetFetchRequestGroup[]
  requireStable?: boolean
}

export interface OffsetFetchResponsePartition {
  partitionIndex: number
  committedOffset: bigint
  committedLeaderEpoch?: number
  metadata?: string
  errorCode: KafkaErrorCode
}

export interface OffsetFetchResponseTopic {
  name: string
  partitions: OffsetFetchResponsePartition[]
}

export interface OffsetFetchResponseGroup {
  groupId: string
  topics: OffsetFetchResponseTopic[]
  errorCode: KafkaErrorCode
}

export interface OffsetFetchResponse {
  throttleTimeMs?: number
  topics?: OffsetFetchResponseTopic[]
  errorCode?: KafkaErrorCode
  groups?: OffsetFetchResponseGroup[]
}

// --- OffsetCommit ---

export interface OffsetCommitRequestPartition {
  partitionIndex: number
  committedOffset: bigint
  committedLeaderEpoch?: number
  commitTimestamp?: bigint
  committedMetadata?: string
}

export interface OffsetCommitRequestTopic {
  name: string
  partitions: OffsetCommitRequestPartition[]
}

export interface OffsetCommitRequest {
  groupId: string
  generationId?: number
  memberId?: string
  groupInstanceId?: string
  retentionTimeMs?: bigint
  topics: OffsetCommitRequestTopic[]
}

export interface OffsetCommitResponsePartition {
  partitionIndex: number
  errorCode: KafkaErrorCode
}

export interface OffsetCommitResponseTopic {
  name: string
  partitions: OffsetCommitResponsePartition[]
}

export interface OffsetCommitResponse {
  throttleTimeMs?: number
  topics: OffsetCommitResponseTopic[]
}

// --- LeaveGroup ---

export interface LeaveGroupMember {
  memberId: string
  groupInstanceId?: string
}

export interface LeaveGroupRequest {
  groupId: string
  memberId?: string  // v0-v2
  members?: LeaveGroupMember[]  // v3+
}

export interface LeaveGroupMemberResponse {
  memberId: string
  groupInstanceId?: string | undefined
  errorCode: number
}

export interface LeaveGroupResponse {
  throttleTimeMs: number
  errorCode: number
  members?: LeaveGroupMemberResponse[]
}

// --- JoinGroup ---

export interface JoinGroupProtocol {
  name: string
  metadata: Uint8Array
}

export interface JoinGroupRequest {
  groupId: string
  sessionTimeoutMs: number
  rebalanceTimeoutMs: number
  memberId: string
  groupInstanceId?: string
  protocolType: string
  protocols: JoinGroupProtocol[]
}

export interface JoinGroupMember {
  memberId: string
  groupInstanceId?: string | undefined
  metadata: Uint8Array
}

export interface JoinGroupResponse {
  throttleTimeMs: number
  errorCode: number
  generationId: number
  protocolType?: string
  protocolName?: string
  leader: string
  memberId: string
  members: JoinGroupMember[]
}

// --- Heartbeat ---

export interface HeartbeatRequest {
  groupId: string
  generationId: number
  memberId: string
  groupInstanceId?: string
}

export interface HeartbeatResponse {
  throttleTimeMs: number
  errorCode: KafkaErrorCode
}

// --- SyncGroup ---

/**
 * Member assignment in SyncGroup request
 * Contains the binary-encoded partition assignments for a group member
 */
export interface SyncGroupAssignment {
  memberId: string
  assignment: Uint8Array
}

/**
 * SyncGroup request - used to synchronize partition assignments
 * The group leader sends assignments for all members, followers send empty
 */
export interface SyncGroupRequest {
  groupId: string
  generationId: number
  memberId: string
  groupInstanceId?: string
  protocolType?: string
  protocolName?: string
  assignments: SyncGroupAssignment[]  // Only leader sends non-empty
}

/**
 * SyncGroup response - contains this member's partition assignment
 */
export interface SyncGroupResponse {
  throttleTimeMs: number
  errorCode: number
  protocolType?: string | undefined
  protocolName?: string | undefined
  assignment: Uint8Array
}

// =============================================================================
// Error Mapping
// =============================================================================

/**
 * Map KafkaLake error codes/messages to Kafka error codes
 */
export function mapKafkaLakeErrorToKafka(
  error: unknown,
  context: { topic?: string; partition?: number } = {}
): KafkaErrorCode {
  if (error instanceof Error) {
    const message = error.message.toLowerCase()

    // Topic/partition errors
    if (message.includes('topic not found') || message.includes('unknown topic')) {
      return KafkaErrorCode.UnknownTopicOrPartition
    }
    if (message.includes('partition not found')) {
      return KafkaErrorCode.UnknownTopicOrPartition
    }

    // Offset errors
    if (message.includes('offset out of range') || message.includes('invalid offset')) {
      return KafkaErrorCode.OffsetOutOfRange
    }

    // Consumer group errors
    if (message.includes('member not found')) {
      return KafkaErrorCode.UnknownMemberId
    }
    if (message.includes('rebalance in progress')) {
      return KafkaErrorCode.RebalanceInProgress
    }
    if (message.includes('generation mismatch') || message.includes('illegal generation')) {
      return KafkaErrorCode.IllegalGeneration
    }
    if (message.includes('coordinator not available')) {
      return KafkaErrorCode.CoordinatorNotAvailable
    }

    // Validation errors
    if (message.includes('validation') || message.includes('invalid')) {
      return KafkaErrorCode.InvalidRequest
    }

    // Message size errors
    if (message.includes('too large') || message.includes('exceeds')) {
      return KafkaErrorCode.MessageTooLarge
    }

    // Timeout errors
    if (message.includes('timeout')) {
      return KafkaErrorCode.RequestTimedOut
    }

    // Network errors
    if (message.includes('network') || message.includes('connection')) {
      return KafkaErrorCode.NetworkException
    }

    // Authorization errors
    if (message.includes('unauthorized') || message.includes('forbidden')) {
      return KafkaErrorCode.TopicAuthorizationFailed
    }
  }

  // Handle HTTP status codes from response errors
  if (typeof error === 'object' && error !== null) {
    const errorObj = error as { statusCode?: number; status?: number }
    const statusCode = errorObj.statusCode ?? errorObj.status

    if (statusCode === 404) {
      return KafkaErrorCode.UnknownTopicOrPartition
    }
    if (statusCode === 401 || statusCode === 403) {
      return KafkaErrorCode.TopicAuthorizationFailed
    }
    if (statusCode === 408 || statusCode === 504) {
      return KafkaErrorCode.RequestTimedOut
    }
    if (statusCode === 429) {
      return KafkaErrorCode.RequestTimedOut
    }
    if (statusCode === 503) {
      return KafkaErrorCode.CoordinatorNotAvailable
    }
  }

  return KafkaErrorCode.Unknown
}

/**
 * Map Kafka error code to HTTP status code
 */
export function mapKafkaErrorToHttpStatus(errorCode: KafkaErrorCode): number {
  switch (errorCode) {
    case KafkaErrorCode.None:
      return 200
    case KafkaErrorCode.UnknownTopicOrPartition:
      return 404
    case KafkaErrorCode.TopicAuthorizationFailed:
    case KafkaErrorCode.GroupAuthorizationFailed:
    case KafkaErrorCode.ClusterAuthorizationFailed:
      return 403
    case KafkaErrorCode.InvalidRequest:
    case KafkaErrorCode.InvalidTopicException:
    case KafkaErrorCode.MessageTooLarge:
    case KafkaErrorCode.OffsetOutOfRange:
      return 400
    case KafkaErrorCode.RequestTimedOut:
      return 504
    case KafkaErrorCode.CoordinatorNotAvailable:
    case KafkaErrorCode.LeaderNotAvailable:
    case KafkaErrorCode.BrokerNotAvailable:
      return 503
    default:
      return 500
  }
}

/**
 * Map HTTP status code to Kafka error code
 */
export function mapHttpToKafkaError(status: number): KafkaErrorCode {
  switch (status) {
    case 200:
    case 201:
    case 204:
      return KafkaErrorCode.None
    case 400:
      return KafkaErrorCode.InvalidRequest
    case 401:
    case 403:
      return KafkaErrorCode.GroupAuthorizationFailed
    case 404:
      return KafkaErrorCode.GroupIdNotFound
    case 408:
    case 504:
      return KafkaErrorCode.RequestTimedOut
    case 409:
      return KafkaErrorCode.RebalanceInProgress
    case 429:
      return KafkaErrorCode.RequestTimedOut
    case 503:
      return KafkaErrorCode.CoordinatorNotAvailable
    default:
      return KafkaErrorCode.Unknown
  }
}

// =============================================================================
// Translator Configuration
// =============================================================================

/**
 * SASL configuration for the protocol translator
 */
export interface TranslatorSaslConfig {
  /** Enable SASL authentication */
  enabled: boolean
  /** Authentication mechanism */
  mechanism: 'PLAIN' | 'SCRAM-SHA-256'
  /** Map of username to password */
  users: Map<string, string>
}

/**
 * Configuration for the KafkaLake protocol translator
 */
export interface TranslatorConfig {
  /** KafkaLake HTTP endpoint base URL */
  endpoint: string
  /** Optional API key for authentication */
  apiKey?: string
  /** Broker ID to advertise (default: 1) */
  brokerId?: number
  /** Broker host to advertise */
  brokerHost: string
  /** Broker port to advertise */
  brokerPort: number
  /** Cluster ID to advertise */
  clusterId?: string
  /** Custom fetch function (for service bindings) */
  customFetch?: typeof fetch
  /** Default partition count for new topics */
  defaultPartitionCount?: number
  /** SASL authentication configuration */
  sasl?: TranslatorSaslConfig
}

// =============================================================================
// Protocol Translator
// =============================================================================

/**
 * Kafka Wire Protocol to KafkaLake HTTP API Translator
 *
 * Translates Kafka binary protocol requests to KafkaLake HTTP API calls
 * and converts responses back to Kafka protocol format.
 *
 * @example
 * ```typescript
 * const translator = new KafkaProtocolTranslator({
 *   endpoint: 'https://kafkalake.example.com',
 *   brokerHost: 'localhost',
 *   brokerPort: 9092,
 * })
 *
 * // Handle ApiVersions request
 * const apiVersionsResponse = await translator.handleApiVersions({})
 *
 * // Handle Produce request
 * const produceResponse = await translator.handleProduce({
 *   acks: 1,
 *   timeoutMs: 5000,
 *   topics: [{
 *     name: 'my-topic',
 *     partitions: [{
 *       index: 0,
 *       records: [{ value: new TextEncoder().encode('hello') }]
 *     }]
 *   }]
 * })
 * ```
 */
export class KafkaProtocolTranslator {
  private readonly config: Required<TranslatorConfig>
  private readonly fetchFn: typeof fetch
  private readonly saslHandler: SaslHandler | null

  constructor(config: TranslatorConfig) {
    this.config = {
      brokerId: 1,
      clusterId: 'kafkalake-cluster',
      defaultPartitionCount: 1,
      apiKey: undefined,
      customFetch: undefined,
      sasl: undefined,
      ...config,
    } as Required<TranslatorConfig>

    this.fetchFn = config.customFetch ?? fetch

    // Initialize SASL handler if configured
    if (config.sasl?.enabled) {
      this.saslHandler = new SaslHandler({
        mechanism: config.sasl.mechanism,
        users: config.sasl.users,
      })
    } else {
      this.saslHandler = null
    }
  }

  /**
   * Check if SASL authentication is enabled
   */
  isSaslEnabled(): boolean {
    return this.saslHandler !== null
  }

  /**
   * Create a new authentication state for a connection
   */
  createAuthState(): AuthenticationState {
    return createAuthenticationState()
  }

  // ---------------------------------------------------------------------------
  // HTTP Request Helpers
  // ---------------------------------------------------------------------------

  /**
   * Create standard headers for KafkaLake API requests
   */
  private createHeaders(): Record<string, string> {
    const headers: Record<string, string> = {
      'Content-Type': 'application/json',
      [VERSION_HEADER]: API_VERSION,
    }

    if (this.config.apiKey) {
      headers['Authorization'] = `Bearer ${this.config.apiKey}`
    }

    return headers
  }

  /**
   * Make an HTTP request to KafkaLake
   */
  private async httpRequest<T>(
    method: 'GET' | 'POST' | 'PUT' | 'DELETE',
    path: string,
    body?: unknown
  ): Promise<T> {
    const url = `${this.config.endpoint}${path}`
    const options: RequestInit = {
      method,
      headers: this.createHeaders(),
    }

    if (body !== undefined) {
      options.body = JSON.stringify(body)
    }

    const response = await this.fetchFn(url, options)

    if (!response.ok) {
      const errorBody = await response.text()
      throw Object.assign(
        new Error(`KafkaLake request failed: ${response.status} ${response.statusText}: ${errorBody}`),
        { statusCode: response.status }
      )
    }

    return await response.json() as T
  }

  // ---------------------------------------------------------------------------
  // ApiVersions (API Key 18)
  // ---------------------------------------------------------------------------

  /**
   * Handle ApiVersions request
   *
   * Returns the list of Kafka APIs supported by this translator
   * and their version ranges.
   */
  async handleApiVersions(
    _request: ApiVersionsRequest
  ): Promise<ApiVersionsResponse> {
    return {
      errorCode: KafkaErrorCode.None,
      apiVersions: SUPPORTED_API_VERSIONS,
      throttleTimeMs: 0,
    }
  }

  // ---------------------------------------------------------------------------
  // Metadata (API Key 3)
  // ---------------------------------------------------------------------------

  /**
   * Handle Metadata request
   *
   * Translates to KafkaLake metadata endpoints to discover topics and partitions.
   * Uses the centralized MetadataDO for topic registry and partition counts.
   */
  async handleMetadata(
    request: MetadataRequest
  ): Promise<MetadataKafkaResponse> {
    const brokers: BrokerMetadata[] = [
      {
        nodeId: this.config.brokerId,
        host: this.config.brokerHost,
        port: this.config.brokerPort,
      },
    ]

    const topics: TopicMetadata[] = []

    try {
      // Get topic list from MetadataDO
      let topicNames: string[]

      if (request.topics === null) {
        // Fetch all topics from MetadataDO
        const response = await this.httpRequest<{ topics: Array<{ name: string; partitionCount: number }> }>('GET', '/topics')
        topicNames = (response.topics ?? []).map(t => t.name)
      } else {
        topicNames = request.topics
      }

      // Fetch metadata for each topic from MetadataDO
      for (const topicName of topicNames) {
        try {
          const encodedTopic = encodeURIComponent(topicName)

          // Get topic metadata from MetadataDO
          const topicMeta = await this.httpRequest<{
            name: string
            partitionCount: number
            replicationFactor: number
            config: { cleanupPolicy: string; retentionMs?: number; maxMessageBytes?: number }
          }>('GET', `/topics/${encodedTopic}`)

          const partitionCount = topicMeta.partitionCount ?? this.config.defaultPartitionCount

          const partitions: PartitionMetadata[] = []
          for (let i = 0; i < partitionCount; i++) {
            partitions.push({
              errorCode: KafkaErrorCode.None,
              partitionIndex: i,
              leaderId: this.config.brokerId,
              leaderEpoch: 0,
              replicaNodes: [this.config.brokerId],
              isrNodes: [this.config.brokerId],
              offlineReplicas: [],
            })
          }

          topics.push({
            errorCode: KafkaErrorCode.None,
            name: topicName,
            isInternal: false,
            partitions,
          })
        } catch (error) {
          // Topic doesn't exist
          if (request.allowAutoTopicCreation) {
            // Create topic using MetadataDO's ensure-topic endpoint
            try {
              const created = await this.httpRequest<{ name: string; partitionCount: number }>(
                'POST',
                '/ensure-topic',
                { name: topicName }
              )

              const partitionCount = created.partitionCount ?? this.config.defaultPartitionCount
              topics.push({
                errorCode: KafkaErrorCode.None,
                name: topicName,
                isInternal: false,
                partitions: Array.from({ length: partitionCount }, (_, i) => ({
                  errorCode: KafkaErrorCode.None,
                  partitionIndex: i,
                  leaderId: this.config.brokerId,
                  leaderEpoch: 0,
                  replicaNodes: [this.config.brokerId],
                  isrNodes: [this.config.brokerId],
                  offlineReplicas: [],
                })),
              })
            } catch {
              // Fallback: return single partition if auto-creation fails
              topics.push({
                errorCode: KafkaErrorCode.None,
                name: topicName,
                isInternal: false,
                partitions: [
                  {
                    errorCode: KafkaErrorCode.None,
                    partitionIndex: 0,
                    leaderId: this.config.brokerId,
                    leaderEpoch: 0,
                    replicaNodes: [this.config.brokerId],
                    isrNodes: [this.config.brokerId],
                    offlineReplicas: [],
                  },
                ],
              })
            }
          } else {
            topics.push({
              errorCode: KafkaErrorCode.UnknownTopicOrPartition,
              name: topicName,
              isInternal: false,
              partitions: [],
            })
          }
        }
      }
    } catch (error) {
      // Return error for all topics
      if (request.topics) {
        for (const topicName of request.topics) {
          topics.push({
            errorCode: mapKafkaLakeErrorToKafka(error),
            name: topicName,
            isInternal: false,
            partitions: [],
          })
        }
      }
    }

    return {
      throttleTimeMs: 0,
      brokers,
      clusterId: this.config.clusterId,
      controllerId: this.config.brokerId,
      topics,
    }
  }

  // ---------------------------------------------------------------------------
  // Produce (API Key 0)
  // ---------------------------------------------------------------------------

  /**
   * Handle Produce request
   *
   * Translates Kafka produce requests to KafkaLake POST /produce calls.
   */
  async handleProduce(
    request: ProduceKafkaRequest
  ): Promise<ProduceKafkaResponse> {
    const responseTopics: ProduceResponseTopic[] = []

    for (const topic of request.topics) {
      const responsePartitions: ProduceResponsePartition[] = []

      for (const partition of topic.partitions) {
        try {
          // Convert Kafka records to KafkaLake produce messages
          const messages: ProduceMessage<unknown>[] = partition.records.map((record) => {
            // Decode value - try JSON first, fall back to string
            let value: unknown
            try {
              const valueStr = new TextDecoder().decode(record.value)
              value = JSON.parse(valueStr)
            } catch {
              value = new TextDecoder().decode(record.value)
            }

            // Decode key if present
            let key: string | undefined
            if (record.key && record.key.length > 0) {
              key = new TextDecoder().decode(record.key)
            }

            // Convert headers
            let headers: Record<string, string> | undefined
            if (record.headers && record.headers.length > 0) {
              headers = {}
              for (const header of record.headers) {
                headers[header.key] = new TextDecoder().decode(header.value)
              }
            }

            return { key, value, headers }
          })

          // Make produce request to KafkaLake
          const encodedTopic = encodeURIComponent(topic.name)
          const response = await this.httpRequest<ProduceResponse>(
            'POST',
            `/topics/${encodedTopic}/${partition.index}/produce`,
            {
              topic: topic.name,
              partition: partition.index,
              messages,
            }
          )

          // Get the base offset (first offset in the batch)
          const offsets = response.offsets ?? []
          const baseOffset = offsets.length > 0 ? BigInt(offsets[0]!) : 0n

          responsePartitions.push({
            index: partition.index,
            errorCode: KafkaErrorCode.None,
            baseOffset,
            logAppendTimeMs: BigInt(Date.now()),
          })
        } catch (error) {
          responsePartitions.push({
            index: partition.index,
            errorCode: mapKafkaLakeErrorToKafka(error, { topic: topic.name, partition: partition.index }),
            baseOffset: -1n,
            errorMessage: error instanceof Error ? error.message : 'Unknown error',
          })
        }
      }

      responseTopics.push({
        name: topic.name,
        partitions: responsePartitions,
      })
    }

    return {
      topics: responseTopics,
      throttleTimeMs: 0,
    }
  }

  // ---------------------------------------------------------------------------
  // Fetch (API Key 1)
  // ---------------------------------------------------------------------------

  /**
   * Handle Fetch request
   *
   * Translates Kafka fetch requests to KafkaLake GET /read or POST /find calls.
   */
  async handleFetch(
    request: FetchKafkaRequest
  ): Promise<FetchKafkaResponse> {
    const responseTopics: FetchResponseTopic[] = []

    for (const topic of request.topics) {
      const responsePartitions: FetchResponsePartition[] = []

      for (const partition of topic.partitions) {
        try {
          // Calculate max messages from max bytes (rough estimate: 1KB per message)
          const maxMessages = Math.max(1, Math.floor(partition.partitionMaxBytes / 1024))

          // Fetch messages from KafkaLake
          const encodedTopic = encodeURIComponent(topic.topic)
          const response = await this.httpRequest<ReadResponse>(
            'GET',
            `/topics/${encodedTopic}/${partition.partition}/read?startOffset=${partition.fetchOffset}&maxMessages=${maxMessages}`
          )

          // Get high watermark from metadata
          let highWatermark = partition.fetchOffset
          try {
            const metadata = await this.httpRequest<MetadataResponse>(
              'GET',
              `/topics/${encodedTopic}/${partition.partition}/metadata`
            )
            highWatermark = BigInt(metadata.highWatermark)
          } catch {
            // Use offset + message count as fallback
            highWatermark = partition.fetchOffset + BigInt(response.messages?.length ?? 0)
          }

          // Convert messages to Kafka format
          const records: FetchResponseRecord[] = (response.messages ?? []).map((msg) => {
            // Encode value to bytes
            let valueBytes: Uint8Array
            if (typeof msg._value === 'string') {
              valueBytes = new TextEncoder().encode(msg._value)
            } else {
              valueBytes = new TextEncoder().encode(JSON.stringify(msg._value))
            }

            // Encode key if present
            let keyBytes: Uint8Array | undefined
            if (msg._key !== undefined) {
              if (msg._key instanceof Uint8Array) {
                keyBytes = msg._key
              } else {
                keyBytes = new TextEncoder().encode(String(msg._key))
              }
            }

            // Convert headers (if present in the message)
            // Note: MessageResponseV1 doesn't include headers, but we check for them
            // in case of extended message types
            let headers: Array<{ key: string; value: Uint8Array }> | undefined
            const msgWithHeaders = msg as { _headers?: Record<string, string> }
            if (msgWithHeaders._headers) {
              headers = Object.entries(msgWithHeaders._headers).map(([key, value]) => ({
                key,
                value: new TextEncoder().encode(String(value)),
              }))
            }

            return {
              offset: BigInt(msg._offset),
              timestamp: BigInt(msg._ts) / 1000000n, // Convert ns to ms
              key: keyBytes,
              value: valueBytes,
              headers,
            }
          })

          responsePartitions.push({
            partitionIndex: partition.partition,
            errorCode: KafkaErrorCode.None,
            highWatermark,
            lastStableOffset: highWatermark,
            logStartOffset: 0n,
            records,
          })
        } catch (error) {
          responsePartitions.push({
            partitionIndex: partition.partition,
            errorCode: mapKafkaLakeErrorToKafka(error, { topic: topic.topic, partition: partition.partition }),
            highWatermark: 0n,
            records: [],
          })
        }
      }

      responseTopics.push({
        topic: topic.topic,
        partitions: responsePartitions,
      })
    }

    return {
      throttleTimeMs: 0,
      topics: responseTopics,
    }
  }

  // ---------------------------------------------------------------------------
  // FindCoordinator (API Key 10)
  // ---------------------------------------------------------------------------

  /**
   * Handle FindCoordinator request
   *
   * Returns this proxy as the coordinator for all consumer groups.
   */
  async handleFindCoordinator(
    request: FindCoordinatorRequest
  ): Promise<FindCoordinatorResponse> {
    // If using new format with coordinatorKeys
    if (request.coordinatorKeys && request.coordinatorKeys.length > 0) {
      const coordinators: Coordinator[] = request.coordinatorKeys.map((key) => ({
        key,
        nodeId: this.config.brokerId,
        host: this.config.brokerHost,
        port: this.config.brokerPort,
        errorCode: KafkaErrorCode.None,
      }))

      return {
        throttleTimeMs: 0,
        coordinators,
      }
    }

    // Old format - return single coordinator
    return {
      throttleTimeMs: 0,
      errorCode: KafkaErrorCode.None,
      nodeId: this.config.brokerId,
      host: this.config.brokerHost,
      port: this.config.brokerPort,
    }
  }

  // ---------------------------------------------------------------------------
  // OffsetFetch (API Key 9)
  // ---------------------------------------------------------------------------

  /**
   * Handle OffsetFetch request
   *
   * Translates to KafkaLake consumer group offset tracking.
   */
  async handleOffsetFetch(
    request: OffsetFetchRequest
  ): Promise<OffsetFetchResponse> {
    // Handle new multi-group format
    if (request.groups && request.groups.length > 0) {
      const groups: OffsetFetchResponseGroup[] = []

      for (const group of request.groups) {
        const topics: OffsetFetchResponseTopic[] = []

        if (group.topics) {
          for (const topic of group.topics) {
            const partitions: OffsetFetchResponsePartition[] = []

            for (const partitionIndex of topic.partitionIndexes) {
              try {
                // Fetch offset from KafkaLake consumer group
                const response = await this.httpRequest<Record<string, Record<number, string>>>(
                  'GET',
                  `/consumer-groups/${encodeURIComponent(group.groupId)}/offsets?topics=${encodeURIComponent(topic.name)}`
                )

                const topicOffsets = response[topic.name]
                const offset = topicOffsets?.[partitionIndex]

                partitions.push({
                  partitionIndex,
                  committedOffset: offset !== undefined ? BigInt(offset) : -1n,
                  errorCode: KafkaErrorCode.None,
                })
              } catch (error) {
                partitions.push({
                  partitionIndex,
                  committedOffset: -1n,
                  errorCode: mapKafkaLakeErrorToKafka(error),
                })
              }
            }

            topics.push({ name: topic.name, partitions })
          }
        }

        groups.push({
          groupId: group.groupId,
          topics,
          errorCode: KafkaErrorCode.None,
        })
      }

      return {
        throttleTimeMs: 0,
        groups,
      }
    }

    // Handle old single-group format
    const groupId = request.groupId ?? ''
    const topics: OffsetFetchResponseTopic[] = []

    if (request.topics) {
      for (const topic of request.topics) {
        const partitions: OffsetFetchResponsePartition[] = []

        for (const partitionIndex of topic.partitionIndexes) {
          try {
            const response = await this.httpRequest<Record<string, Record<number, string>>>(
              'GET',
              `/consumer-groups/${encodeURIComponent(groupId)}/offsets?topics=${encodeURIComponent(topic.name)}`
            )

            const topicOffsets = response[topic.name]
            const offset = topicOffsets?.[partitionIndex]

            partitions.push({
              partitionIndex,
              committedOffset: offset !== undefined ? BigInt(offset) : -1n,
              errorCode: KafkaErrorCode.None,
            })
          } catch (error) {
            partitions.push({
              partitionIndex,
              committedOffset: -1n,
              errorCode: mapKafkaLakeErrorToKafka(error),
            })
          }
        }

        topics.push({ name: topic.name, partitions })
      }
    }

    return {
      throttleTimeMs: 0,
      topics,
      errorCode: KafkaErrorCode.None,
    }
  }

  // ---------------------------------------------------------------------------
  // OffsetCommit (API Key 8)
  // ---------------------------------------------------------------------------

  /**
   * Handle OffsetCommit request
   *
   * Translates to KafkaLake consumer group offset commit.
   */
  async handleOffsetCommit(
    request: OffsetCommitRequest
  ): Promise<OffsetCommitResponse> {
    const responseTopics: OffsetCommitResponseTopic[] = []

    // Build offsets map for KafkaLake
    const offsets: Record<string, Record<number, string>> = {}

    for (const topic of request.topics) {
      offsets[topic.name] = {}
      for (const partition of topic.partitions) {
        offsets[topic.name]![partition.partitionIndex] = partition.committedOffset.toString()
      }
    }

    try {
      // Commit offsets to KafkaLake
      await this.httpRequest(
        'POST',
        `/consumer-groups/${encodeURIComponent(request.groupId)}/commit`,
        {
          memberId: request.memberId ?? 'kafka-client',
          offsets,
        }
      )

      // All partitions succeeded
      for (const topic of request.topics) {
        responseTopics.push({
          name: topic.name,
          partitions: topic.partitions.map((p) => ({
            partitionIndex: p.partitionIndex,
            errorCode: KafkaErrorCode.None,
          })),
        })
      }
    } catch (error) {
      // Map error to all partitions
      const errorCode = mapKafkaLakeErrorToKafka(error)
      for (const topic of request.topics) {
        responseTopics.push({
          name: topic.name,
          partitions: topic.partitions.map((p) => ({
            partitionIndex: p.partitionIndex,
            errorCode,
          })),
        })
      }
    }

    return {
      throttleTimeMs: 0,
      topics: responseTopics,
    }
  }

  // ---------------------------------------------------------------------------
  // LeaveGroup (API Key 13)
  // ---------------------------------------------------------------------------

  /**
   * Handle LeaveGroup request
   *
   * Translates to KafkaLake consumer group leave endpoint.
   */
  async handleLeaveGroup(
    request: LeaveGroupRequest
  ): Promise<LeaveGroupResponse> {
    const url = `/consumer-groups/${encodeURIComponent(request.groupId)}/leave`

    // Handle both single-member (v0-v2) and multi-member (v3+) formats
    const members = request.members ?? (request.memberId ? [{ memberId: request.memberId }] : [])

    try {
      const response = await this.fetchFn(`${this.config.endpoint}${url}`, {
        method: 'POST',
        headers: this.createHeaders(),
        body: JSON.stringify({ members }),
      })

      if (!response.ok) {
        return {
          throttleTimeMs: 0,
          errorCode: mapHttpToKafkaError(response.status),
        }
      }

      // Return success with member-level responses for v3+ format
      if (request.members && request.members.length > 0) {
        return {
          throttleTimeMs: 0,
          errorCode: KafkaErrorCode.None,
          members: request.members.map((m) => ({
            memberId: m.memberId,
            groupInstanceId: m.groupInstanceId,
            errorCode: KafkaErrorCode.None,
          })),
        }
      }

      return {
        throttleTimeMs: 0,
        errorCode: KafkaErrorCode.None,
      }
    } catch (error) {
      return {
        throttleTimeMs: 0,
        errorCode: mapKafkaLakeErrorToKafka(error),
      }
    }
  }

  // ---------------------------------------------------------------------------
  // Heartbeat (API Key 12)
  // ---------------------------------------------------------------------------

  /**
   * Handle Heartbeat request
   *
   * Translates to KafkaLake consumer group heartbeat endpoint.
   */
  async handleHeartbeat(
    request: HeartbeatRequest
  ): Promise<HeartbeatResponse> {
    const url = `/consumer-groups/${encodeURIComponent(request.groupId)}/heartbeat`

    try {
      const response = await this.fetchFn(`${this.config.endpoint}${url}`, {
        method: 'POST',
        headers: this.createHeaders(),
        body: JSON.stringify({
          memberId: request.memberId,
          generationId: request.generationId,
        }),
      })

      if (!response.ok) {
        // Map HTTP errors to Kafka error codes
        return { throttleTimeMs: 0, errorCode: mapHttpToKafkaError(response.status) }
      }

      return { throttleTimeMs: 0, errorCode: KafkaErrorCode.None }
    } catch (error) {
      return {
        throttleTimeMs: 0,
        errorCode: mapKafkaLakeErrorToKafka(error),
      }
    }
  }

  // ---------------------------------------------------------------------------
  // JoinGroup (API Key 11)
  // ---------------------------------------------------------------------------

  /**
   * Extract topic names from Kafka consumer protocol metadata
   *
   * The consumer subscription metadata format is:
   * - Version (2 bytes)
   * - Topic count (4 bytes)
   * - For each topic: topic name length (2 bytes) + topic name (UTF-8)
   * - User data length (4 bytes)
   * - User data (bytes)
   */
  private extractTopicsFromProtocols(protocols: JoinGroupProtocol[]): string[] {
    const topics = new Set<string>()

    for (const protocol of protocols) {
      try {
        const metadata = protocol.metadata
        if (metadata.length < 6) continue

        // Read version (2 bytes, big-endian)
        const view = new DataView(metadata.buffer, metadata.byteOffset, metadata.byteLength)
        let offset = 2 // Skip version

        // Read topic count (4 bytes, big-endian)
        const topicCount = view.getInt32(offset, false)
        offset += 4

        // Read each topic name
        for (let i = 0; i < topicCount && offset < metadata.length; i++) {
          // Read topic name length (2 bytes, big-endian)
          const topicNameLength = view.getInt16(offset, false)
          offset += 2

          if (topicNameLength > 0 && offset + topicNameLength <= metadata.length) {
            const topicNameBytes = metadata.slice(offset, offset + topicNameLength)
            const topicName = new TextDecoder().decode(topicNameBytes)
            topics.add(topicName)
            offset += topicNameLength
          }
        }
      } catch {
        // Ignore malformed metadata
      }
    }

    return Array.from(topics)
  }

  /**
   * Handle JoinGroup request
   *
   * Translates to KafkaLake consumer group join endpoint.
   */
  async handleJoinGroup(
    request: JoinGroupRequest
  ): Promise<JoinGroupResponse> {
    const url = `${this.config.endpoint}/consumer-groups/${encodeURIComponent(request.groupId)}/join`

    // Extract topics from protocol metadata (consumer subscription format)
    const topics = this.extractTopicsFromProtocols(request.protocols)

    try {
      const response = await this.fetchFn(url, {
        method: 'POST',
        headers: this.createHeaders(),
        body: JSON.stringify({
          memberId: request.memberId || undefined,
          sessionTimeoutMs: request.sessionTimeoutMs,
          rebalanceTimeoutMs: request.rebalanceTimeoutMs,
          topics,
          protocolType: request.protocolType,
        }),
      })

      if (!response.ok) {
        return {
          throttleTimeMs: 0,
          errorCode: mapHttpToKafkaError(response.status),
          generationId: -1,
          leader: '',
          memberId: request.memberId,
          members: [],
        }
      }

      const result = await response.json() as {
        generationId: number
        leaderId: string
        memberId: string
        isLeader?: boolean
        members?: Array<{ memberId: string; groupInstanceId?: string }>
      }

      return {
        throttleTimeMs: 0,
        errorCode: KafkaErrorCode.None,
        generationId: result.generationId,
        protocolType: request.protocolType,
        protocolName: request.protocols[0]?.name ?? 'range',
        leader: result.leaderId,
        memberId: result.memberId,
        members: result.isLeader
          ? (result.members ?? []).map((m) => ({
              memberId: m.memberId,
              groupInstanceId: m.groupInstanceId,
              metadata: new Uint8Array(0), // Simplified - real impl would need protocol metadata
            }))
          : [],
      }
    } catch (error) {
      return {
        throttleTimeMs: 0,
        errorCode: mapKafkaLakeErrorToKafka(error),
        generationId: -1,
        leader: '',
        memberId: request.memberId,
        members: [],
      }
    }
  }

  // ---------------------------------------------------------------------------
  // SyncGroup (API Key 14)
  // ---------------------------------------------------------------------------

  /**
   * Parse ConsumerProtocolAssignment binary format from leader's assignments
   *
   * The ConsumerProtocolAssignment format is:
   * - Version (2 bytes, big-endian)
   * - Topic count (4 bytes, big-endian)
   * - For each topic:
   *   - Topic name length (2 bytes, big-endian) + topic name (UTF-8)
   *   - Partition count (4 bytes, big-endian)
   *   - For each partition: partition ID (4 bytes, big-endian)
   * - User data length (4 bytes, big-endian)
   * - User data (bytes)
   *
   * @param assignments - Array of member assignments from the leader
   * @returns Map of memberId to their topic-partition assignments
   */
  private parseAssignments(
    assignments: SyncGroupAssignment[]
  ): Record<string, Record<string, number[]>> | undefined {
    if (assignments.length === 0) {
      return undefined
    }

    const result: Record<string, Record<string, number[]>> = {}

    for (const assignment of assignments) {
      const data = assignment.assignment
      if (data.length === 0) continue

      const topicPartitions: Record<string, number[]> = {}

      try {
        const view = new DataView(data.buffer, data.byteOffset, data.byteLength)
        let offset = 2 // Skip version

        // Read topic count
        const topicCount = view.getInt32(offset, false)
        offset += 4

        // Read each topic
        for (let i = 0; i < topicCount && offset < data.length; i++) {
          // Read topic name length
          const topicNameLength = view.getInt16(offset, false)
          offset += 2

          // Read topic name
          const topicNameBytes = data.slice(offset, offset + topicNameLength)
          const topicName = new TextDecoder().decode(topicNameBytes)
          offset += topicNameLength

          // Read partition count
          const partitionCount = view.getInt32(offset, false)
          offset += 4

          // Read partitions
          const partitions: number[] = []
          for (let j = 0; j < partitionCount && offset + 4 <= data.length; j++) {
            const partition = view.getInt32(offset, false)
            partitions.push(partition)
            offset += 4
          }

          topicPartitions[topicName] = partitions
        }
      } catch {
        // Ignore malformed assignment data
      }

      if (Object.keys(topicPartitions).length > 0) {
        result[assignment.memberId] = topicPartitions
      }
    }

    return Object.keys(result).length > 0 ? result : undefined
  }

  /**
   * Encode assignments into ConsumerProtocolAssignment binary format
   *
   * @param assignments - Map of topic to partition IDs
   * @returns Uint8Array containing the encoded assignment
   */
  private encodeAssignment(assignments: Record<string, number[]>): Uint8Array {
    // Calculate size
    let size = 2 + 4 // version + topic count
    const topics = Object.entries(assignments)

    for (const [topicName, partitions] of topics) {
      const topicNameBytes = new TextEncoder().encode(topicName)
      size += 2 + topicNameBytes.length // topic name length + topic name
      size += 4 // partition count
      size += partitions.length * 4 // partition IDs
    }
    size += 4 // user data length (0)

    const buffer = new ArrayBuffer(size)
    const view = new DataView(buffer)
    const uint8 = new Uint8Array(buffer)
    let offset = 0

    // Version (0)
    view.setInt16(offset, 0, false)
    offset += 2

    // Topic count
    view.setInt32(offset, topics.length, false)
    offset += 4

    // Write each topic
    for (const [topicName, partitions] of topics) {
      const topicNameBytes = new TextEncoder().encode(topicName)

      // Topic name length + name
      view.setInt16(offset, topicNameBytes.length, false)
      offset += 2
      uint8.set(topicNameBytes, offset)
      offset += topicNameBytes.length

      // Partition count
      view.setInt32(offset, partitions.length, false)
      offset += 4

      // Partition IDs
      for (const partition of partitions) {
        view.setInt32(offset, partition, false)
        offset += 4
      }
    }

    // User data length (0 = empty)
    view.setInt32(offset, 0, false)

    return uint8
  }

  /**
   * Handle SyncGroup request
   *
   * Translates to KafkaLake consumer group /sync-assignments endpoint.
   * The leader sends partition assignments for all members; followers send empty
   * and receive their assignments from the server.
   */
  async handleSyncGroup(
    request: SyncGroupRequest
  ): Promise<SyncGroupResponse> {
    const url = `${this.config.endpoint}/consumer-groups/${encodeURIComponent(request.groupId)}/sync-assignments`

    // Leader sends assignments, followers send empty
    const isLeader = request.assignments.length > 0

    // Parse assignments if leader (decode ConsumerProtocolAssignment format)
    const assignmentMap = isLeader
      ? this.parseAssignments(request.assignments)
      : undefined

    try {
      const response = await this.fetchFn(url, {
        method: 'POST',
        headers: this.createHeaders(),
        body: JSON.stringify({
          memberId: request.memberId,
          generationId: request.generationId,
          assignments: assignmentMap,
        }),
      })

      if (!response.ok) {
        return {
          throttleTimeMs: 0,
          errorCode: mapHttpToKafkaError(response.status),
          protocolType: request.protocolType,
          protocolName: request.protocolName,
          assignment: new Uint8Array(0),
        }
      }

      const result = await response.json() as {
        assignments: Record<string, number[]>
        generation: number
      }

      // Encode the assignment for this member
      const assignment = this.encodeAssignment(result.assignments)

      return {
        throttleTimeMs: 0,
        errorCode: KafkaErrorCode.None,
        protocolType: request.protocolType,
        protocolName: request.protocolName,
        assignment,
      }
    } catch (error) {
      return {
        throttleTimeMs: 0,
        errorCode: mapKafkaLakeErrorToKafka(error),
        protocolType: request.protocolType,
        protocolName: request.protocolName,
        assignment: new Uint8Array(0),
      }
    }
  }

  // ---------------------------------------------------------------------------
  // SaslHandshake (API Key 17)
  // ---------------------------------------------------------------------------

  /**
   * Handle SaslHandshake request
   *
   * Returns supported SASL mechanisms and validates the requested mechanism.
   *
   * @param request - The handshake request
   * @param authState - The connection's authentication state
   * @returns Response with supported mechanisms
   */
  handleSaslHandshake(
    request: SaslHandshakeRequest,
    authState: AuthenticationState
  ): SaslHandshakeResponse {
    if (!this.saslHandler) {
      // SASL not configured - return error
      return {
        errorCode: KafkaErrorCode.IllegalSaslState,
        mechanisms: [],
      }
    }

    return this.saslHandler.handleHandshake(request, authState)
  }

  // ---------------------------------------------------------------------------
  // SaslAuthenticate (API Key 36)
  // ---------------------------------------------------------------------------

  /**
   * Handle SaslAuthenticate request
   *
   * Validates authentication credentials based on the selected mechanism.
   *
   * @param request - The authenticate request with credentials
   * @param authState - The connection's authentication state
   * @returns Response indicating success/failure
   */
  handleSaslAuthenticate(
    request: SaslAuthenticateRequest,
    authState: AuthenticationState
  ): SaslAuthenticateResponse {
    if (!this.saslHandler) {
      // SASL not configured - return error
      return {
        errorCode: KafkaErrorCode.IllegalSaslState,
        errorMessage: 'SASL authentication not configured',
        authBytes: new Uint8Array(0),
        sessionLifetimeMs: 0n,
      }
    }

    return this.saslHandler.handleAuthenticate(request, authState)
  }

  // ---------------------------------------------------------------------------
  // Request Dispatcher
  // ---------------------------------------------------------------------------

  /**
   * Dispatch a Kafka request to the appropriate handler
   *
   * @param header - Request header with API key and version
   * @param request - Request payload (already decoded)
   * @param authState - Optional authentication state for SASL requests
   * @returns Response payload (to be encoded)
   */
  async dispatch(
    header: KafkaRequestHeader,
    request: unknown,
    authState?: AuthenticationState
  ): Promise<unknown> {
    switch (header.apiKey) {
      case KafkaApiKey.ApiVersions:
        return this.handleApiVersions(request as ApiVersionsRequest)

      case KafkaApiKey.Metadata:
        return this.handleMetadata(request as MetadataRequest)

      case KafkaApiKey.Produce:
        return this.handleProduce(request as ProduceKafkaRequest)

      case KafkaApiKey.Fetch:
        return this.handleFetch(request as FetchKafkaRequest)

      case KafkaApiKey.FindCoordinator:
        return this.handleFindCoordinator(request as FindCoordinatorRequest)

      case KafkaApiKey.OffsetFetch:
        return this.handleOffsetFetch(request as OffsetFetchRequest)

      case KafkaApiKey.OffsetCommit:
        return this.handleOffsetCommit(request as OffsetCommitRequest)

      case KafkaApiKey.LeaveGroup:
        return this.handleLeaveGroup(request as LeaveGroupRequest)

      case KafkaApiKey.Heartbeat:
        return this.handleHeartbeat(request as HeartbeatRequest)

      case KafkaApiKey.JoinGroup:
        return this.handleJoinGroup(request as JoinGroupRequest)

      case KafkaApiKey.SyncGroup:
        return this.handleSyncGroup(request as SyncGroupRequest)

      case KafkaApiKey.SaslHandshake:
        if (!authState) {
          throw Object.assign(
            new Error('Authentication state required for SASL handshake'),
            { apiKey: header.apiKey, errorCode: KafkaErrorCode.IllegalSaslState }
          )
        }
        return this.handleSaslHandshake(request as SaslHandshakeRequest, authState)

      case KafkaApiKey.SaslAuthenticate:
        if (!authState) {
          throw Object.assign(
            new Error('Authentication state required for SASL authenticate'),
            { apiKey: header.apiKey, errorCode: KafkaErrorCode.IllegalSaslState }
          )
        }
        return this.handleSaslAuthenticate(request as SaslAuthenticateRequest, authState)

      default:
        throw Object.assign(
          new Error(`Unsupported API key: ${header.apiKey}`),
          { apiKey: header.apiKey, errorCode: KafkaErrorCode.UnsupportedVersion }
        )
    }
  }
}

// =============================================================================
// Factory Functions
// =============================================================================

/**
 * Create a new Kafka protocol translator
 *
 * @param config - Translator configuration
 * @returns Configured translator instance
 *
 * @example
 * ```typescript
 * const translator = createTranslator({
 *   endpoint: 'https://kafkalake.example.com',
 *   brokerHost: 'localhost',
 *   brokerPort: 9092,
 *   apiKey: 'your-api-key',
 * })
 * ```
 */
export function createTranslator(config: TranslatorConfig): KafkaProtocolTranslator {
  return new KafkaProtocolTranslator(config)
}

/**
 * Check if an API key is supported by this translator
 */
export function isApiSupported(apiKey: KafkaApiKey): boolean {
  return SUPPORTED_API_VERSIONS.some((v) => v.apiKey === apiKey)
}

/**
 * Get the supported version range for an API key
 */
export function getApiVersionRange(apiKey: KafkaApiKey): ApiVersionRange | undefined {
  return SUPPORTED_API_VERSIONS.find((v) => v.apiKey === apiKey)
}
