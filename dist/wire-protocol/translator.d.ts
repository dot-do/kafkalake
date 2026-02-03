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
/**
 * Kafka protocol API keys
 * @see https://kafka.apache.org/protocol#protocol_api_keys
 */
export declare enum KafkaApiKey {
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
    SaslAuthenticate = 36
}
/**
 * Kafka protocol error codes
 * @see https://kafka.apache.org/protocol#protocol_error_codes
 */
export declare enum KafkaErrorCode {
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
    UnstableOffsetCommit = 88
}
/**
 * Supported API version range for each API key
 */
export interface ApiVersionRange {
    apiKey: KafkaApiKey;
    minVersion: number;
    maxVersion: number;
}
/**
 * API versions supported by this translator
 */
export declare const SUPPORTED_API_VERSIONS: ApiVersionRange[];
/**
 * Kafka request header
 */
export interface KafkaRequestHeader {
    apiKey: KafkaApiKey;
    apiVersion: number;
    correlationId: number;
    clientId?: string;
}
/**
 * Kafka response header
 */
export interface KafkaResponseHeader {
    correlationId: number;
}
export interface ApiVersionsRequest {
    clientSoftwareName?: string;
    clientSoftwareVersion?: string;
}
export interface ApiVersionsResponse {
    errorCode: KafkaErrorCode;
    apiVersions: ApiVersionRange[];
    throttleTimeMs?: number;
}
export interface MetadataRequest {
    topics: string[] | null;
    allowAutoTopicCreation?: boolean;
    includeClusterAuthorizedOperations?: boolean;
    includeTopicAuthorizedOperations?: boolean;
}
export interface BrokerMetadata {
    nodeId: number;
    host: string;
    port: number;
    rack?: string;
}
export interface PartitionMetadata {
    errorCode: KafkaErrorCode;
    partitionIndex: number;
    leaderId: number;
    leaderEpoch?: number;
    replicaNodes: number[];
    isrNodes: number[];
    offlineReplicas?: number[];
}
export interface TopicMetadata {
    errorCode: KafkaErrorCode;
    name: string;
    isInternal: boolean;
    partitions: PartitionMetadata[];
    topicAuthorizedOperations?: number;
}
export interface MetadataKafkaResponse {
    throttleTimeMs?: number;
    brokers: BrokerMetadata[];
    clusterId?: string;
    controllerId: number;
    topics: TopicMetadata[];
    clusterAuthorizedOperations?: number;
}
export interface ProduceRequestPartition {
    index: number;
    records: ProduceRequestRecord[];
}
export interface ProduceRequestRecord {
    key?: Uint8Array;
    value: Uint8Array;
    headers?: Array<{
        key: string;
        value: Uint8Array;
    }>;
    timestamp?: bigint;
}
export interface ProduceRequestTopic {
    name: string;
    partitions: ProduceRequestPartition[];
}
export interface ProduceKafkaRequest {
    transactionalId?: string;
    acks: number;
    timeoutMs: number;
    topics: ProduceRequestTopic[];
}
export interface ProduceResponsePartition {
    index: number;
    errorCode: KafkaErrorCode;
    baseOffset: bigint;
    logAppendTimeMs?: bigint;
    logStartOffset?: bigint;
    recordErrors?: Array<{
        batchIndex: number;
        batchIndexErrorMessage?: string;
    }>;
    errorMessage?: string;
}
export interface ProduceResponseTopic {
    name: string;
    partitions: ProduceResponsePartition[];
}
export interface ProduceKafkaResponse {
    topics: ProduceResponseTopic[];
    throttleTimeMs?: number;
}
export interface FetchRequestPartition {
    partition: number;
    currentLeaderEpoch?: number;
    fetchOffset: bigint;
    lastFetchedEpoch?: number;
    logStartOffset?: bigint;
    partitionMaxBytes: number;
}
export interface FetchRequestTopic {
    topic: string;
    partitions: FetchRequestPartition[];
}
export interface FetchKafkaRequest {
    replicaId?: number;
    maxWaitMs: number;
    minBytes: number;
    maxBytes?: number;
    isolationLevel?: number;
    sessionId?: number;
    sessionEpoch?: number;
    topics: FetchRequestTopic[];
    forgottenTopicsData?: Array<{
        topic: string;
        partitions: number[];
    }>;
    rackId?: string;
}
export interface FetchResponseRecord {
    offset: bigint;
    timestamp: bigint;
    key?: Uint8Array;
    value: Uint8Array;
    headers?: Array<{
        key: string;
        value: Uint8Array;
    }>;
}
export interface FetchResponsePartition {
    partitionIndex: number;
    errorCode: KafkaErrorCode;
    highWatermark: bigint;
    lastStableOffset?: bigint;
    logStartOffset?: bigint;
    abortedTransactions?: Array<{
        producerId: bigint;
        firstOffset: bigint;
    }>;
    preferredReadReplica?: number;
    records: FetchResponseRecord[];
}
export interface FetchResponseTopic {
    topic: string;
    partitions: FetchResponsePartition[];
}
export interface FetchKafkaResponse {
    throttleTimeMs?: number;
    errorCode?: KafkaErrorCode;
    sessionId?: number;
    topics: FetchResponseTopic[];
}
export interface FindCoordinatorRequest {
    key: string;
    keyType: number;
    coordinatorKeys?: string[];
}
export interface Coordinator {
    key: string;
    nodeId: number;
    host: string;
    port: number;
    errorCode: KafkaErrorCode;
    errorMessage?: string;
}
export interface FindCoordinatorResponse {
    throttleTimeMs?: number;
    errorCode?: KafkaErrorCode;
    errorMessage?: string;
    nodeId?: number;
    host?: string;
    port?: number;
    coordinators?: Coordinator[];
}
export interface OffsetFetchRequestTopic {
    name: string;
    partitionIndexes: number[];
}
export interface OffsetFetchRequestGroup {
    groupId: string;
    topics?: OffsetFetchRequestTopic[] | null;
}
export interface OffsetFetchRequest {
    groupId?: string;
    topics?: OffsetFetchRequestTopic[] | null;
    groups?: OffsetFetchRequestGroup[];
    requireStable?: boolean;
}
export interface OffsetFetchResponsePartition {
    partitionIndex: number;
    committedOffset: bigint;
    committedLeaderEpoch?: number;
    metadata?: string;
    errorCode: KafkaErrorCode;
}
export interface OffsetFetchResponseTopic {
    name: string;
    partitions: OffsetFetchResponsePartition[];
}
export interface OffsetFetchResponseGroup {
    groupId: string;
    topics: OffsetFetchResponseTopic[];
    errorCode: KafkaErrorCode;
}
export interface OffsetFetchResponse {
    throttleTimeMs?: number;
    topics?: OffsetFetchResponseTopic[];
    errorCode?: KafkaErrorCode;
    groups?: OffsetFetchResponseGroup[];
}
export interface OffsetCommitRequestPartition {
    partitionIndex: number;
    committedOffset: bigint;
    committedLeaderEpoch?: number;
    commitTimestamp?: bigint;
    committedMetadata?: string;
}
export interface OffsetCommitRequestTopic {
    name: string;
    partitions: OffsetCommitRequestPartition[];
}
export interface OffsetCommitRequest {
    groupId: string;
    generationId?: number;
    memberId?: string;
    groupInstanceId?: string;
    retentionTimeMs?: bigint;
    topics: OffsetCommitRequestTopic[];
}
export interface OffsetCommitResponsePartition {
    partitionIndex: number;
    errorCode: KafkaErrorCode;
}
export interface OffsetCommitResponseTopic {
    name: string;
    partitions: OffsetCommitResponsePartition[];
}
export interface OffsetCommitResponse {
    throttleTimeMs?: number;
    topics: OffsetCommitResponseTopic[];
}
/**
 * Map KafkaLake error codes/messages to Kafka error codes
 */
export declare function mapKafkaLakeErrorToKafka(error: unknown, context?: {
    topic?: string;
    partition?: number;
}): KafkaErrorCode;
/**
 * Map Kafka error code to HTTP status code
 */
export declare function mapKafkaErrorToHttpStatus(errorCode: KafkaErrorCode): number;
/**
 * Configuration for the KafkaLake protocol translator
 */
export interface TranslatorConfig {
    /** KafkaLake HTTP endpoint base URL */
    endpoint: string;
    /** Optional API key for authentication */
    apiKey?: string;
    /** Broker ID to advertise (default: 1) */
    brokerId?: number;
    /** Broker host to advertise */
    brokerHost: string;
    /** Broker port to advertise */
    brokerPort: number;
    /** Cluster ID to advertise */
    clusterId?: string;
    /** Custom fetch function (for service bindings) */
    customFetch?: typeof fetch;
    /** Default partition count for new topics */
    defaultPartitionCount?: number;
}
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
export declare class KafkaProtocolTranslator {
    private readonly config;
    private readonly fetchFn;
    constructor(config: TranslatorConfig);
    /**
     * Create standard headers for KafkaLake API requests
     */
    private createHeaders;
    /**
     * Make an HTTP request to KafkaLake
     */
    private httpRequest;
    /**
     * Handle ApiVersions request
     *
     * Returns the list of Kafka APIs supported by this translator
     * and their version ranges.
     */
    handleApiVersions(_request: ApiVersionsRequest): Promise<ApiVersionsResponse>;
    /**
     * Handle Metadata request
     *
     * Translates to KafkaLake metadata endpoints to discover topics and partitions.
     */
    handleMetadata(request: MetadataRequest): Promise<MetadataKafkaResponse>;
    /**
     * Handle Produce request
     *
     * Translates Kafka produce requests to KafkaLake POST /produce calls.
     */
    handleProduce(request: ProduceKafkaRequest): Promise<ProduceKafkaResponse>;
    /**
     * Handle Fetch request
     *
     * Translates Kafka fetch requests to KafkaLake GET /read or POST /find calls.
     */
    handleFetch(request: FetchKafkaRequest): Promise<FetchKafkaResponse>;
    /**
     * Handle FindCoordinator request
     *
     * Returns this proxy as the coordinator for all consumer groups.
     */
    handleFindCoordinator(request: FindCoordinatorRequest): Promise<FindCoordinatorResponse>;
    /**
     * Handle OffsetFetch request
     *
     * Translates to KafkaLake consumer group offset tracking.
     */
    handleOffsetFetch(request: OffsetFetchRequest): Promise<OffsetFetchResponse>;
    /**
     * Handle OffsetCommit request
     *
     * Translates to KafkaLake consumer group offset commit.
     */
    handleOffsetCommit(request: OffsetCommitRequest): Promise<OffsetCommitResponse>;
    /**
     * Dispatch a Kafka request to the appropriate handler
     *
     * @param header - Request header with API key and version
     * @param request - Request payload (already decoded)
     * @returns Response payload (to be encoded)
     */
    dispatch(header: KafkaRequestHeader, request: unknown): Promise<unknown>;
}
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
export declare function createTranslator(config: TranslatorConfig): KafkaProtocolTranslator;
/**
 * Check if an API key is supported by this translator
 */
export declare function isApiSupported(apiKey: KafkaApiKey): boolean;
/**
 * Get the supported version range for an API key
 */
export declare function getApiVersionRange(apiKey: KafkaApiKey): ApiVersionRange | undefined;
//# sourceMappingURL=translator.d.ts.map