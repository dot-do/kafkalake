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
import { VERSION_HEADER, API_VERSION, } from '../api/index.js';
// =============================================================================
// Kafka API Keys
// =============================================================================
/**
 * Kafka protocol API keys
 * @see https://kafka.apache.org/protocol#protocol_api_keys
 */
export var KafkaApiKey;
(function (KafkaApiKey) {
    KafkaApiKey[KafkaApiKey["Produce"] = 0] = "Produce";
    KafkaApiKey[KafkaApiKey["Fetch"] = 1] = "Fetch";
    KafkaApiKey[KafkaApiKey["ListOffsets"] = 2] = "ListOffsets";
    KafkaApiKey[KafkaApiKey["Metadata"] = 3] = "Metadata";
    KafkaApiKey[KafkaApiKey["OffsetCommit"] = 8] = "OffsetCommit";
    KafkaApiKey[KafkaApiKey["OffsetFetch"] = 9] = "OffsetFetch";
    KafkaApiKey[KafkaApiKey["FindCoordinator"] = 10] = "FindCoordinator";
    KafkaApiKey[KafkaApiKey["JoinGroup"] = 11] = "JoinGroup";
    KafkaApiKey[KafkaApiKey["Heartbeat"] = 12] = "Heartbeat";
    KafkaApiKey[KafkaApiKey["LeaveGroup"] = 13] = "LeaveGroup";
    KafkaApiKey[KafkaApiKey["SyncGroup"] = 14] = "SyncGroup";
    KafkaApiKey[KafkaApiKey["DescribeGroups"] = 15] = "DescribeGroups";
    KafkaApiKey[KafkaApiKey["ListGroups"] = 16] = "ListGroups";
    KafkaApiKey[KafkaApiKey["SaslHandshake"] = 17] = "SaslHandshake";
    KafkaApiKey[KafkaApiKey["ApiVersions"] = 18] = "ApiVersions";
    KafkaApiKey[KafkaApiKey["CreateTopics"] = 19] = "CreateTopics";
    KafkaApiKey[KafkaApiKey["DeleteTopics"] = 20] = "DeleteTopics";
    KafkaApiKey[KafkaApiKey["InitProducerId"] = 22] = "InitProducerId";
    KafkaApiKey[KafkaApiKey["EndTxn"] = 26] = "EndTxn";
    KafkaApiKey[KafkaApiKey["SaslAuthenticate"] = 36] = "SaslAuthenticate";
})(KafkaApiKey || (KafkaApiKey = {}));
// =============================================================================
// Kafka Error Codes
// =============================================================================
/**
 * Kafka protocol error codes
 * @see https://kafka.apache.org/protocol#protocol_error_codes
 */
export var KafkaErrorCode;
(function (KafkaErrorCode) {
    KafkaErrorCode[KafkaErrorCode["None"] = 0] = "None";
    KafkaErrorCode[KafkaErrorCode["Unknown"] = -1] = "Unknown";
    KafkaErrorCode[KafkaErrorCode["OffsetOutOfRange"] = 1] = "OffsetOutOfRange";
    KafkaErrorCode[KafkaErrorCode["CorruptMessage"] = 2] = "CorruptMessage";
    KafkaErrorCode[KafkaErrorCode["UnknownTopicOrPartition"] = 3] = "UnknownTopicOrPartition";
    KafkaErrorCode[KafkaErrorCode["InvalidFetchSize"] = 4] = "InvalidFetchSize";
    KafkaErrorCode[KafkaErrorCode["LeaderNotAvailable"] = 5] = "LeaderNotAvailable";
    KafkaErrorCode[KafkaErrorCode["NotLeaderOrFollower"] = 6] = "NotLeaderOrFollower";
    KafkaErrorCode[KafkaErrorCode["RequestTimedOut"] = 7] = "RequestTimedOut";
    KafkaErrorCode[KafkaErrorCode["BrokerNotAvailable"] = 8] = "BrokerNotAvailable";
    KafkaErrorCode[KafkaErrorCode["ReplicaNotAvailable"] = 9] = "ReplicaNotAvailable";
    KafkaErrorCode[KafkaErrorCode["MessageTooLarge"] = 10] = "MessageTooLarge";
    KafkaErrorCode[KafkaErrorCode["StaleControllerEpoch"] = 11] = "StaleControllerEpoch";
    KafkaErrorCode[KafkaErrorCode["OffsetMetadataTooLarge"] = 12] = "OffsetMetadataTooLarge";
    KafkaErrorCode[KafkaErrorCode["NetworkException"] = 13] = "NetworkException";
    KafkaErrorCode[KafkaErrorCode["CoordinatorLoadInProgress"] = 14] = "CoordinatorLoadInProgress";
    KafkaErrorCode[KafkaErrorCode["CoordinatorNotAvailable"] = 15] = "CoordinatorNotAvailable";
    KafkaErrorCode[KafkaErrorCode["NotCoordinator"] = 16] = "NotCoordinator";
    KafkaErrorCode[KafkaErrorCode["InvalidTopicException"] = 17] = "InvalidTopicException";
    KafkaErrorCode[KafkaErrorCode["RecordListTooLarge"] = 18] = "RecordListTooLarge";
    KafkaErrorCode[KafkaErrorCode["NotEnoughReplicas"] = 19] = "NotEnoughReplicas";
    KafkaErrorCode[KafkaErrorCode["NotEnoughReplicasAfterAppend"] = 20] = "NotEnoughReplicasAfterAppend";
    KafkaErrorCode[KafkaErrorCode["InvalidRequiredAcks"] = 21] = "InvalidRequiredAcks";
    KafkaErrorCode[KafkaErrorCode["IllegalGeneration"] = 22] = "IllegalGeneration";
    KafkaErrorCode[KafkaErrorCode["InconsistentGroupProtocol"] = 23] = "InconsistentGroupProtocol";
    KafkaErrorCode[KafkaErrorCode["InvalidGroupId"] = 24] = "InvalidGroupId";
    KafkaErrorCode[KafkaErrorCode["UnknownMemberId"] = 25] = "UnknownMemberId";
    KafkaErrorCode[KafkaErrorCode["InvalidSessionTimeout"] = 26] = "InvalidSessionTimeout";
    KafkaErrorCode[KafkaErrorCode["RebalanceInProgress"] = 27] = "RebalanceInProgress";
    KafkaErrorCode[KafkaErrorCode["InvalidCommitOffsetSize"] = 28] = "InvalidCommitOffsetSize";
    KafkaErrorCode[KafkaErrorCode["TopicAuthorizationFailed"] = 29] = "TopicAuthorizationFailed";
    KafkaErrorCode[KafkaErrorCode["GroupAuthorizationFailed"] = 30] = "GroupAuthorizationFailed";
    KafkaErrorCode[KafkaErrorCode["ClusterAuthorizationFailed"] = 31] = "ClusterAuthorizationFailed";
    KafkaErrorCode[KafkaErrorCode["InvalidTimestamp"] = 32] = "InvalidTimestamp";
    KafkaErrorCode[KafkaErrorCode["UnsupportedSaslMechanism"] = 33] = "UnsupportedSaslMechanism";
    KafkaErrorCode[KafkaErrorCode["IllegalSaslState"] = 34] = "IllegalSaslState";
    KafkaErrorCode[KafkaErrorCode["UnsupportedVersion"] = 35] = "UnsupportedVersion";
    KafkaErrorCode[KafkaErrorCode["TopicAlreadyExists"] = 36] = "TopicAlreadyExists";
    KafkaErrorCode[KafkaErrorCode["InvalidPartitions"] = 37] = "InvalidPartitions";
    KafkaErrorCode[KafkaErrorCode["InvalidReplicationFactor"] = 38] = "InvalidReplicationFactor";
    KafkaErrorCode[KafkaErrorCode["InvalidReplicaAssignment"] = 39] = "InvalidReplicaAssignment";
    KafkaErrorCode[KafkaErrorCode["InvalidConfig"] = 40] = "InvalidConfig";
    KafkaErrorCode[KafkaErrorCode["NotController"] = 41] = "NotController";
    KafkaErrorCode[KafkaErrorCode["InvalidRequest"] = 42] = "InvalidRequest";
    KafkaErrorCode[KafkaErrorCode["UnsupportedForMessageFormat"] = 43] = "UnsupportedForMessageFormat";
    KafkaErrorCode[KafkaErrorCode["PolicyViolation"] = 44] = "PolicyViolation";
    KafkaErrorCode[KafkaErrorCode["OutOfOrderSequenceNumber"] = 45] = "OutOfOrderSequenceNumber";
    KafkaErrorCode[KafkaErrorCode["DuplicateSequenceNumber"] = 46] = "DuplicateSequenceNumber";
    KafkaErrorCode[KafkaErrorCode["InvalidProducerEpoch"] = 47] = "InvalidProducerEpoch";
    KafkaErrorCode[KafkaErrorCode["InvalidTxnState"] = 48] = "InvalidTxnState";
    KafkaErrorCode[KafkaErrorCode["InvalidProducerIdMapping"] = 49] = "InvalidProducerIdMapping";
    KafkaErrorCode[KafkaErrorCode["InvalidTransactionTimeout"] = 50] = "InvalidTransactionTimeout";
    KafkaErrorCode[KafkaErrorCode["ConcurrentTransactions"] = 51] = "ConcurrentTransactions";
    KafkaErrorCode[KafkaErrorCode["TransactionCoordinatorFenced"] = 52] = "TransactionCoordinatorFenced";
    KafkaErrorCode[KafkaErrorCode["TransactionalIdAuthorizationFailed"] = 53] = "TransactionalIdAuthorizationFailed";
    KafkaErrorCode[KafkaErrorCode["SecurityDisabled"] = 54] = "SecurityDisabled";
    KafkaErrorCode[KafkaErrorCode["OperationNotAttempted"] = 55] = "OperationNotAttempted";
    KafkaErrorCode[KafkaErrorCode["KafkaStorageError"] = 56] = "KafkaStorageError";
    KafkaErrorCode[KafkaErrorCode["LogDirNotFound"] = 57] = "LogDirNotFound";
    KafkaErrorCode[KafkaErrorCode["SaslAuthenticationFailed"] = 58] = "SaslAuthenticationFailed";
    KafkaErrorCode[KafkaErrorCode["UnknownProducerId"] = 59] = "UnknownProducerId";
    KafkaErrorCode[KafkaErrorCode["ReassignmentInProgress"] = 60] = "ReassignmentInProgress";
    KafkaErrorCode[KafkaErrorCode["DelegationTokenAuthDisabled"] = 61] = "DelegationTokenAuthDisabled";
    KafkaErrorCode[KafkaErrorCode["DelegationTokenNotFound"] = 62] = "DelegationTokenNotFound";
    KafkaErrorCode[KafkaErrorCode["DelegationTokenOwnerMismatch"] = 63] = "DelegationTokenOwnerMismatch";
    KafkaErrorCode[KafkaErrorCode["DelegationTokenRequestNotAllowed"] = 64] = "DelegationTokenRequestNotAllowed";
    KafkaErrorCode[KafkaErrorCode["DelegationTokenAuthorizationFailed"] = 65] = "DelegationTokenAuthorizationFailed";
    KafkaErrorCode[KafkaErrorCode["DelegationTokenExpired"] = 66] = "DelegationTokenExpired";
    KafkaErrorCode[KafkaErrorCode["InvalidPrincipalType"] = 67] = "InvalidPrincipalType";
    KafkaErrorCode[KafkaErrorCode["NonEmptyGroup"] = 68] = "NonEmptyGroup";
    KafkaErrorCode[KafkaErrorCode["GroupIdNotFound"] = 69] = "GroupIdNotFound";
    KafkaErrorCode[KafkaErrorCode["FetchSessionIdNotFound"] = 70] = "FetchSessionIdNotFound";
    KafkaErrorCode[KafkaErrorCode["InvalidFetchSessionEpoch"] = 71] = "InvalidFetchSessionEpoch";
    KafkaErrorCode[KafkaErrorCode["ListenerNotFound"] = 72] = "ListenerNotFound";
    KafkaErrorCode[KafkaErrorCode["TopicDeletionDisabled"] = 73] = "TopicDeletionDisabled";
    KafkaErrorCode[KafkaErrorCode["FencedLeaderEpoch"] = 74] = "FencedLeaderEpoch";
    KafkaErrorCode[KafkaErrorCode["UnknownLeaderEpoch"] = 75] = "UnknownLeaderEpoch";
    KafkaErrorCode[KafkaErrorCode["UnsupportedCompressionType"] = 76] = "UnsupportedCompressionType";
    KafkaErrorCode[KafkaErrorCode["StaleBrokerEpoch"] = 77] = "StaleBrokerEpoch";
    KafkaErrorCode[KafkaErrorCode["OffsetNotAvailable"] = 78] = "OffsetNotAvailable";
    KafkaErrorCode[KafkaErrorCode["MemberIdRequired"] = 79] = "MemberIdRequired";
    KafkaErrorCode[KafkaErrorCode["PreferredLeaderNotAvailable"] = 80] = "PreferredLeaderNotAvailable";
    KafkaErrorCode[KafkaErrorCode["GroupMaxSizeReached"] = 81] = "GroupMaxSizeReached";
    KafkaErrorCode[KafkaErrorCode["FencedInstanceId"] = 82] = "FencedInstanceId";
    KafkaErrorCode[KafkaErrorCode["EligibleLeadersNotAvailable"] = 83] = "EligibleLeadersNotAvailable";
    KafkaErrorCode[KafkaErrorCode["ElectionNotNeeded"] = 84] = "ElectionNotNeeded";
    KafkaErrorCode[KafkaErrorCode["NoReassignmentInProgress"] = 85] = "NoReassignmentInProgress";
    KafkaErrorCode[KafkaErrorCode["GroupSubscribedToTopic"] = 86] = "GroupSubscribedToTopic";
    KafkaErrorCode[KafkaErrorCode["InvalidRecord"] = 87] = "InvalidRecord";
    KafkaErrorCode[KafkaErrorCode["UnstableOffsetCommit"] = 88] = "UnstableOffsetCommit";
})(KafkaErrorCode || (KafkaErrorCode = {}));
/**
 * API versions supported by this translator
 */
export const SUPPORTED_API_VERSIONS = [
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
];
// =============================================================================
// Error Mapping
// =============================================================================
/**
 * Map KafkaLake error codes/messages to Kafka error codes
 */
export function mapKafkaLakeErrorToKafka(error, context = {}) {
    if (error instanceof Error) {
        const message = error.message.toLowerCase();
        // Topic/partition errors
        if (message.includes('topic not found') || message.includes('unknown topic')) {
            return KafkaErrorCode.UnknownTopicOrPartition;
        }
        if (message.includes('partition not found')) {
            return KafkaErrorCode.UnknownTopicOrPartition;
        }
        // Offset errors
        if (message.includes('offset out of range') || message.includes('invalid offset')) {
            return KafkaErrorCode.OffsetOutOfRange;
        }
        // Consumer group errors
        if (message.includes('member not found')) {
            return KafkaErrorCode.UnknownMemberId;
        }
        if (message.includes('rebalance in progress')) {
            return KafkaErrorCode.RebalanceInProgress;
        }
        if (message.includes('generation mismatch') || message.includes('illegal generation')) {
            return KafkaErrorCode.IllegalGeneration;
        }
        if (message.includes('coordinator not available')) {
            return KafkaErrorCode.CoordinatorNotAvailable;
        }
        // Validation errors
        if (message.includes('validation') || message.includes('invalid')) {
            return KafkaErrorCode.InvalidRequest;
        }
        // Message size errors
        if (message.includes('too large') || message.includes('exceeds')) {
            return KafkaErrorCode.MessageTooLarge;
        }
        // Timeout errors
        if (message.includes('timeout')) {
            return KafkaErrorCode.RequestTimedOut;
        }
        // Network errors
        if (message.includes('network') || message.includes('connection')) {
            return KafkaErrorCode.NetworkException;
        }
        // Authorization errors
        if (message.includes('unauthorized') || message.includes('forbidden')) {
            return KafkaErrorCode.TopicAuthorizationFailed;
        }
    }
    // Handle HTTP status codes from response errors
    if (typeof error === 'object' && error !== null) {
        const errorObj = error;
        const statusCode = errorObj.statusCode ?? errorObj.status;
        if (statusCode === 404) {
            return KafkaErrorCode.UnknownTopicOrPartition;
        }
        if (statusCode === 401 || statusCode === 403) {
            return KafkaErrorCode.TopicAuthorizationFailed;
        }
        if (statusCode === 408 || statusCode === 504) {
            return KafkaErrorCode.RequestTimedOut;
        }
        if (statusCode === 429) {
            return KafkaErrorCode.RequestTimedOut;
        }
        if (statusCode === 503) {
            return KafkaErrorCode.CoordinatorNotAvailable;
        }
    }
    return KafkaErrorCode.Unknown;
}
/**
 * Map Kafka error code to HTTP status code
 */
export function mapKafkaErrorToHttpStatus(errorCode) {
    switch (errorCode) {
        case KafkaErrorCode.None:
            return 200;
        case KafkaErrorCode.UnknownTopicOrPartition:
            return 404;
        case KafkaErrorCode.TopicAuthorizationFailed:
        case KafkaErrorCode.GroupAuthorizationFailed:
        case KafkaErrorCode.ClusterAuthorizationFailed:
            return 403;
        case KafkaErrorCode.InvalidRequest:
        case KafkaErrorCode.InvalidTopicException:
        case KafkaErrorCode.MessageTooLarge:
        case KafkaErrorCode.OffsetOutOfRange:
            return 400;
        case KafkaErrorCode.RequestTimedOut:
            return 504;
        case KafkaErrorCode.CoordinatorNotAvailable:
        case KafkaErrorCode.LeaderNotAvailable:
        case KafkaErrorCode.BrokerNotAvailable:
            return 503;
        default:
            return 500;
    }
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
    config;
    fetchFn;
    constructor(config) {
        this.config = {
            brokerId: 1,
            clusterId: 'kafkalake-cluster',
            defaultPartitionCount: 1,
            apiKey: undefined,
            customFetch: undefined,
            ...config,
        };
        this.fetchFn = config.customFetch ?? fetch;
    }
    // ---------------------------------------------------------------------------
    // HTTP Request Helpers
    // ---------------------------------------------------------------------------
    /**
     * Create standard headers for KafkaLake API requests
     */
    createHeaders() {
        const headers = {
            'Content-Type': 'application/json',
            [VERSION_HEADER]: API_VERSION,
        };
        if (this.config.apiKey) {
            headers['Authorization'] = `Bearer ${this.config.apiKey}`;
        }
        return headers;
    }
    /**
     * Make an HTTP request to KafkaLake
     */
    async httpRequest(method, path, body) {
        const url = `${this.config.endpoint}${path}`;
        const options = {
            method,
            headers: this.createHeaders(),
        };
        if (body !== undefined) {
            options.body = JSON.stringify(body);
        }
        const response = await this.fetchFn(url, options);
        if (!response.ok) {
            const errorBody = await response.text();
            throw Object.assign(new Error(`KafkaLake request failed: ${response.status} ${response.statusText}: ${errorBody}`), { statusCode: response.status });
        }
        return await response.json();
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
    async handleApiVersions(_request) {
        return {
            errorCode: KafkaErrorCode.None,
            apiVersions: SUPPORTED_API_VERSIONS,
            throttleTimeMs: 0,
        };
    }
    // ---------------------------------------------------------------------------
    // Metadata (API Key 3)
    // ---------------------------------------------------------------------------
    /**
     * Handle Metadata request
     *
     * Translates to KafkaLake metadata endpoints to discover topics and partitions.
     */
    async handleMetadata(request) {
        const brokers = [
            {
                nodeId: this.config.brokerId,
                host: this.config.brokerHost,
                port: this.config.brokerPort,
            },
        ];
        const topics = [];
        try {
            // Get topic list
            let topicNames;
            if (request.topics === null) {
                // Fetch all topics
                const response = await this.httpRequest('GET', '/topics');
                topicNames = response.topics ?? [];
            }
            else {
                topicNames = request.topics;
            }
            // Fetch metadata for each topic
            for (const topicName of topicNames) {
                try {
                    const encodedTopic = encodeURIComponent(topicName);
                    // Try to get topic metadata - for partition 0 to check if topic exists
                    const metadata = await this.httpRequest('GET', `/topics/${encodedTopic}/0/metadata`);
                    // Get partition count if available (default to 1)
                    let partitionCount = 1;
                    try {
                        const topicMeta = await this.httpRequest('GET', `/topics/${encodedTopic}/metadata`);
                        partitionCount = topicMeta.partitionCount ?? 1;
                    }
                    catch {
                        // Ignore - use default partition count
                    }
                    const partitions = [];
                    for (let i = 0; i < partitionCount; i++) {
                        partitions.push({
                            errorCode: KafkaErrorCode.None,
                            partitionIndex: i,
                            leaderId: this.config.brokerId,
                            leaderEpoch: 0,
                            replicaNodes: [this.config.brokerId],
                            isrNodes: [this.config.brokerId],
                            offlineReplicas: [],
                        });
                    }
                    topics.push({
                        errorCode: KafkaErrorCode.None,
                        name: topicName,
                        isInternal: false,
                        partitions,
                    });
                }
                catch (error) {
                    // Topic doesn't exist
                    if (request.allowAutoTopicCreation) {
                        // Create topic with default partition count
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
                        });
                    }
                    else {
                        topics.push({
                            errorCode: KafkaErrorCode.UnknownTopicOrPartition,
                            name: topicName,
                            isInternal: false,
                            partitions: [],
                        });
                    }
                }
            }
        }
        catch (error) {
            // Return error for all topics
            if (request.topics) {
                for (const topicName of request.topics) {
                    topics.push({
                        errorCode: mapKafkaLakeErrorToKafka(error),
                        name: topicName,
                        isInternal: false,
                        partitions: [],
                    });
                }
            }
        }
        return {
            throttleTimeMs: 0,
            brokers,
            clusterId: this.config.clusterId,
            controllerId: this.config.brokerId,
            topics,
        };
    }
    // ---------------------------------------------------------------------------
    // Produce (API Key 0)
    // ---------------------------------------------------------------------------
    /**
     * Handle Produce request
     *
     * Translates Kafka produce requests to KafkaLake POST /produce calls.
     */
    async handleProduce(request) {
        const responseTopics = [];
        for (const topic of request.topics) {
            const responsePartitions = [];
            for (const partition of topic.partitions) {
                try {
                    // Convert Kafka records to KafkaLake produce messages
                    const messages = partition.records.map((record) => {
                        // Decode value - try JSON first, fall back to string
                        let value;
                        try {
                            const valueStr = new TextDecoder().decode(record.value);
                            value = JSON.parse(valueStr);
                        }
                        catch {
                            value = new TextDecoder().decode(record.value);
                        }
                        // Decode key if present
                        let key;
                        if (record.key && record.key.length > 0) {
                            key = new TextDecoder().decode(record.key);
                        }
                        // Convert headers
                        let headers;
                        if (record.headers && record.headers.length > 0) {
                            headers = {};
                            for (const header of record.headers) {
                                headers[header.key] = new TextDecoder().decode(header.value);
                            }
                        }
                        return { key, value, headers };
                    });
                    // Make produce request to KafkaLake
                    const encodedTopic = encodeURIComponent(topic.name);
                    const response = await this.httpRequest('POST', `/topics/${encodedTopic}/${partition.index}/produce`, {
                        topic: topic.name,
                        partition: partition.index,
                        messages,
                    });
                    // Get the base offset (first offset in the batch)
                    const offsets = response.offsets ?? [];
                    const baseOffset = offsets.length > 0 ? BigInt(offsets[0]) : 0n;
                    responsePartitions.push({
                        index: partition.index,
                        errorCode: KafkaErrorCode.None,
                        baseOffset,
                        logAppendTimeMs: BigInt(Date.now()),
                    });
                }
                catch (error) {
                    responsePartitions.push({
                        index: partition.index,
                        errorCode: mapKafkaLakeErrorToKafka(error, { topic: topic.name, partition: partition.index }),
                        baseOffset: -1n,
                        errorMessage: error instanceof Error ? error.message : 'Unknown error',
                    });
                }
            }
            responseTopics.push({
                name: topic.name,
                partitions: responsePartitions,
            });
        }
        return {
            topics: responseTopics,
            throttleTimeMs: 0,
        };
    }
    // ---------------------------------------------------------------------------
    // Fetch (API Key 1)
    // ---------------------------------------------------------------------------
    /**
     * Handle Fetch request
     *
     * Translates Kafka fetch requests to KafkaLake GET /read or POST /find calls.
     */
    async handleFetch(request) {
        const responseTopics = [];
        for (const topic of request.topics) {
            const responsePartitions = [];
            for (const partition of topic.partitions) {
                try {
                    // Calculate max messages from max bytes (rough estimate: 1KB per message)
                    const maxMessages = Math.max(1, Math.floor(partition.partitionMaxBytes / 1024));
                    // Fetch messages from KafkaLake
                    const encodedTopic = encodeURIComponent(topic.topic);
                    const response = await this.httpRequest('GET', `/topics/${encodedTopic}/${partition.partition}/read?startOffset=${partition.fetchOffset}&maxMessages=${maxMessages}`);
                    // Get high watermark from metadata
                    let highWatermark = partition.fetchOffset;
                    try {
                        const metadata = await this.httpRequest('GET', `/topics/${encodedTopic}/${partition.partition}/metadata`);
                        highWatermark = BigInt(metadata.highWatermark);
                    }
                    catch {
                        // Use offset + message count as fallback
                        highWatermark = partition.fetchOffset + BigInt(response.messages?.length ?? 0);
                    }
                    // Convert messages to Kafka format
                    const records = (response.messages ?? []).map((msg) => {
                        // Encode value to bytes
                        let valueBytes;
                        if (typeof msg._value === 'string') {
                            valueBytes = new TextEncoder().encode(msg._value);
                        }
                        else {
                            valueBytes = new TextEncoder().encode(JSON.stringify(msg._value));
                        }
                        // Encode key if present
                        let keyBytes;
                        if (msg._key !== undefined) {
                            if (msg._key instanceof Uint8Array) {
                                keyBytes = msg._key;
                            }
                            else {
                                keyBytes = new TextEncoder().encode(String(msg._key));
                            }
                        }
                        // Convert headers (if present in the message)
                        // Note: MessageResponseV1 doesn't include headers, but we check for them
                        // in case of extended message types
                        let headers;
                        const msgWithHeaders = msg;
                        if (msgWithHeaders._headers) {
                            headers = Object.entries(msgWithHeaders._headers).map(([key, value]) => ({
                                key,
                                value: new TextEncoder().encode(String(value)),
                            }));
                        }
                        return {
                            offset: BigInt(msg._offset),
                            timestamp: BigInt(msg._ts) / 1000000n, // Convert ns to ms
                            key: keyBytes,
                            value: valueBytes,
                            headers,
                        };
                    });
                    responsePartitions.push({
                        partitionIndex: partition.partition,
                        errorCode: KafkaErrorCode.None,
                        highWatermark,
                        lastStableOffset: highWatermark,
                        logStartOffset: 0n,
                        records,
                    });
                }
                catch (error) {
                    responsePartitions.push({
                        partitionIndex: partition.partition,
                        errorCode: mapKafkaLakeErrorToKafka(error, { topic: topic.topic, partition: partition.partition }),
                        highWatermark: 0n,
                        records: [],
                    });
                }
            }
            responseTopics.push({
                topic: topic.topic,
                partitions: responsePartitions,
            });
        }
        return {
            throttleTimeMs: 0,
            topics: responseTopics,
        };
    }
    // ---------------------------------------------------------------------------
    // FindCoordinator (API Key 10)
    // ---------------------------------------------------------------------------
    /**
     * Handle FindCoordinator request
     *
     * Returns this proxy as the coordinator for all consumer groups.
     */
    async handleFindCoordinator(request) {
        // If using new format with coordinatorKeys
        if (request.coordinatorKeys && request.coordinatorKeys.length > 0) {
            const coordinators = request.coordinatorKeys.map((key) => ({
                key,
                nodeId: this.config.brokerId,
                host: this.config.brokerHost,
                port: this.config.brokerPort,
                errorCode: KafkaErrorCode.None,
            }));
            return {
                throttleTimeMs: 0,
                coordinators,
            };
        }
        // Old format - return single coordinator
        return {
            throttleTimeMs: 0,
            errorCode: KafkaErrorCode.None,
            nodeId: this.config.brokerId,
            host: this.config.brokerHost,
            port: this.config.brokerPort,
        };
    }
    // ---------------------------------------------------------------------------
    // OffsetFetch (API Key 9)
    // ---------------------------------------------------------------------------
    /**
     * Handle OffsetFetch request
     *
     * Translates to KafkaLake consumer group offset tracking.
     */
    async handleOffsetFetch(request) {
        // Handle new multi-group format
        if (request.groups && request.groups.length > 0) {
            const groups = [];
            for (const group of request.groups) {
                const topics = [];
                if (group.topics) {
                    for (const topic of group.topics) {
                        const partitions = [];
                        for (const partitionIndex of topic.partitionIndexes) {
                            try {
                                // Fetch offset from KafkaLake consumer group
                                const response = await this.httpRequest('GET', `/consumer-groups/${encodeURIComponent(group.groupId)}/offsets?topics=${encodeURIComponent(topic.name)}`);
                                const topicOffsets = response[topic.name];
                                const offset = topicOffsets?.[partitionIndex];
                                partitions.push({
                                    partitionIndex,
                                    committedOffset: offset !== undefined ? BigInt(offset) : -1n,
                                    errorCode: KafkaErrorCode.None,
                                });
                            }
                            catch (error) {
                                partitions.push({
                                    partitionIndex,
                                    committedOffset: -1n,
                                    errorCode: mapKafkaLakeErrorToKafka(error),
                                });
                            }
                        }
                        topics.push({ name: topic.name, partitions });
                    }
                }
                groups.push({
                    groupId: group.groupId,
                    topics,
                    errorCode: KafkaErrorCode.None,
                });
            }
            return {
                throttleTimeMs: 0,
                groups,
            };
        }
        // Handle old single-group format
        const groupId = request.groupId ?? '';
        const topics = [];
        if (request.topics) {
            for (const topic of request.topics) {
                const partitions = [];
                for (const partitionIndex of topic.partitionIndexes) {
                    try {
                        const response = await this.httpRequest('GET', `/consumer-groups/${encodeURIComponent(groupId)}/offsets?topics=${encodeURIComponent(topic.name)}`);
                        const topicOffsets = response[topic.name];
                        const offset = topicOffsets?.[partitionIndex];
                        partitions.push({
                            partitionIndex,
                            committedOffset: offset !== undefined ? BigInt(offset) : -1n,
                            errorCode: KafkaErrorCode.None,
                        });
                    }
                    catch (error) {
                        partitions.push({
                            partitionIndex,
                            committedOffset: -1n,
                            errorCode: mapKafkaLakeErrorToKafka(error),
                        });
                    }
                }
                topics.push({ name: topic.name, partitions });
            }
        }
        return {
            throttleTimeMs: 0,
            topics,
            errorCode: KafkaErrorCode.None,
        };
    }
    // ---------------------------------------------------------------------------
    // OffsetCommit (API Key 8)
    // ---------------------------------------------------------------------------
    /**
     * Handle OffsetCommit request
     *
     * Translates to KafkaLake consumer group offset commit.
     */
    async handleOffsetCommit(request) {
        const responseTopics = [];
        // Build offsets map for KafkaLake
        const offsets = {};
        for (const topic of request.topics) {
            offsets[topic.name] = {};
            for (const partition of topic.partitions) {
                offsets[topic.name][partition.partitionIndex] = partition.committedOffset.toString();
            }
        }
        try {
            // Commit offsets to KafkaLake
            await this.httpRequest('POST', `/consumer-groups/${encodeURIComponent(request.groupId)}/commit`, {
                memberId: request.memberId ?? 'kafka-client',
                offsets,
            });
            // All partitions succeeded
            for (const topic of request.topics) {
                responseTopics.push({
                    name: topic.name,
                    partitions: topic.partitions.map((p) => ({
                        partitionIndex: p.partitionIndex,
                        errorCode: KafkaErrorCode.None,
                    })),
                });
            }
        }
        catch (error) {
            // Map error to all partitions
            const errorCode = mapKafkaLakeErrorToKafka(error);
            for (const topic of request.topics) {
                responseTopics.push({
                    name: topic.name,
                    partitions: topic.partitions.map((p) => ({
                        partitionIndex: p.partitionIndex,
                        errorCode,
                    })),
                });
            }
        }
        return {
            throttleTimeMs: 0,
            topics: responseTopics,
        };
    }
    // ---------------------------------------------------------------------------
    // Request Dispatcher
    // ---------------------------------------------------------------------------
    /**
     * Dispatch a Kafka request to the appropriate handler
     *
     * @param header - Request header with API key and version
     * @param request - Request payload (already decoded)
     * @returns Response payload (to be encoded)
     */
    async dispatch(header, request) {
        switch (header.apiKey) {
            case KafkaApiKey.ApiVersions:
                return this.handleApiVersions(request);
            case KafkaApiKey.Metadata:
                return this.handleMetadata(request);
            case KafkaApiKey.Produce:
                return this.handleProduce(request);
            case KafkaApiKey.Fetch:
                return this.handleFetch(request);
            case KafkaApiKey.FindCoordinator:
                return this.handleFindCoordinator(request);
            case KafkaApiKey.OffsetFetch:
                return this.handleOffsetFetch(request);
            case KafkaApiKey.OffsetCommit:
                return this.handleOffsetCommit(request);
            default:
                throw Object.assign(new Error(`Unsupported API key: ${header.apiKey}`), { apiKey: header.apiKey, errorCode: KafkaErrorCode.UnsupportedVersion });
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
export function createTranslator(config) {
    return new KafkaProtocolTranslator(config);
}
/**
 * Check if an API key is supported by this translator
 */
export function isApiSupported(apiKey) {
    return SUPPORTED_API_VERSIONS.some((v) => v.apiKey === apiKey);
}
/**
 * Get the supported version range for an API key
 */
export function getApiVersionRange(apiKey) {
    return SUPPORTED_API_VERSIONS.find((v) => v.apiKey === apiKey);
}
//# sourceMappingURL=translator.js.map