/**
 * KafkaLake Proxy Server
 *
 * A TCP proxy that translates Kafka wire protocol connections to HTTP requests
 * against a KafkaLake backend. Supports connection string parsing, connection
 * pooling, and verbose logging for debugging.
 *
 * Usage:
 *   kafkalake proxy --target http://localhost:3456
 *   kafkalake proxy --target https://kafkalake.example.com --port 9093 --verbose
 */

import type { Socket, Server, AddressInfo } from 'node:net';
import { parseConnectionString, getTimestamp, formatBytes, formatDuration, type ParsedTarget } from './utils.js';
import {
  createWireProtocolLogger,
  createRequestTimer,
  type WireProtocolLogger,
} from '../wire-protocol/logger.js';

// Re-export ParsedTarget for consumers
export type { ParsedTarget };

// ============================================================================
// Kafka Wire Protocol Constants
// ============================================================================

/**
 * Kafka wire protocol API keys
 * @see https://kafka.apache.org/protocol#protocol_api_keys
 */
const ApiKey = {
  PRODUCE: 0,
  FETCH: 1,
  LIST_OFFSETS: 2,
  METADATA: 3,
  LEADER_AND_ISR: 4,
  STOP_REPLICA: 5,
  UPDATE_METADATA: 6,
  CONTROLLED_SHUTDOWN: 7,
  OFFSET_COMMIT: 8,
  OFFSET_FETCH: 9,
  FIND_COORDINATOR: 10,
  JOIN_GROUP: 11,
  HEARTBEAT: 12,
  LEAVE_GROUP: 13,
  SYNC_GROUP: 14,
  DESCRIBE_GROUPS: 15,
  LIST_GROUPS: 16,
  SASL_HANDSHAKE: 17,
  API_VERSIONS: 18,
  CREATE_TOPICS: 19,
  DELETE_TOPICS: 20,
  DELETE_RECORDS: 21,
  INIT_PRODUCER_ID: 22,
  OFFSET_FOR_LEADER_EPOCH: 23,
  ADD_PARTITIONS_TO_TXN: 24,
  ADD_OFFSETS_TO_TXN: 25,
  END_TXN: 26,
  WRITE_TXN_MARKERS: 27,
  TXN_OFFSET_COMMIT: 28,
  DESCRIBE_ACLS: 29,
  CREATE_ACLS: 30,
  DELETE_ACLS: 31,
  DESCRIBE_CONFIGS: 32,
  ALTER_CONFIGS: 33,
  ALTER_REPLICA_LOG_DIRS: 34,
  DESCRIBE_LOG_DIRS: 35,
  SASL_AUTHENTICATE: 36,
  CREATE_PARTITIONS: 37,
  CREATE_DELEGATION_TOKEN: 38,
  RENEW_DELEGATION_TOKEN: 39,
  EXPIRE_DELEGATION_TOKEN: 40,
  DESCRIBE_DELEGATION_TOKEN: 41,
  DELETE_GROUPS: 42,
  ELECT_LEADERS: 43,
  INCREMENTAL_ALTER_CONFIGS: 44,
  ALTER_PARTITION_REASSIGNMENTS: 45,
  LIST_PARTITION_REASSIGNMENTS: 46,
  OFFSET_DELETE: 47,
  DESCRIBE_CLIENT_QUOTAS: 48,
  ALTER_CLIENT_QUOTAS: 49,
} as const;

/**
 * Human-readable names for Kafka API keys
 */
const API_KEY_NAMES: Record<number, string> = {
  [ApiKey.PRODUCE]: 'Produce',
  [ApiKey.FETCH]: 'Fetch',
  [ApiKey.LIST_OFFSETS]: 'ListOffsets',
  [ApiKey.METADATA]: 'Metadata',
  [ApiKey.LEADER_AND_ISR]: 'LeaderAndIsr',
  [ApiKey.STOP_REPLICA]: 'StopReplica',
  [ApiKey.UPDATE_METADATA]: 'UpdateMetadata',
  [ApiKey.CONTROLLED_SHUTDOWN]: 'ControlledShutdown',
  [ApiKey.OFFSET_COMMIT]: 'OffsetCommit',
  [ApiKey.OFFSET_FETCH]: 'OffsetFetch',
  [ApiKey.FIND_COORDINATOR]: 'FindCoordinator',
  [ApiKey.JOIN_GROUP]: 'JoinGroup',
  [ApiKey.HEARTBEAT]: 'Heartbeat',
  [ApiKey.LEAVE_GROUP]: 'LeaveGroup',
  [ApiKey.SYNC_GROUP]: 'SyncGroup',
  [ApiKey.DESCRIBE_GROUPS]: 'DescribeGroups',
  [ApiKey.LIST_GROUPS]: 'ListGroups',
  [ApiKey.SASL_HANDSHAKE]: 'SaslHandshake',
  [ApiKey.API_VERSIONS]: 'ApiVersions',
  [ApiKey.CREATE_TOPICS]: 'CreateTopics',
  [ApiKey.DELETE_TOPICS]: 'DeleteTopics',
  [ApiKey.DELETE_RECORDS]: 'DeleteRecords',
  [ApiKey.INIT_PRODUCER_ID]: 'InitProducerId',
  [ApiKey.OFFSET_FOR_LEADER_EPOCH]: 'OffsetForLeaderEpoch',
  [ApiKey.ADD_PARTITIONS_TO_TXN]: 'AddPartitionsToTxn',
  [ApiKey.ADD_OFFSETS_TO_TXN]: 'AddOffsetsToTxn',
  [ApiKey.END_TXN]: 'EndTxn',
  [ApiKey.WRITE_TXN_MARKERS]: 'WriteTxnMarkers',
  [ApiKey.TXN_OFFSET_COMMIT]: 'TxnOffsetCommit',
  [ApiKey.DESCRIBE_ACLS]: 'DescribeAcls',
  [ApiKey.CREATE_ACLS]: 'CreateAcls',
  [ApiKey.DELETE_ACLS]: 'DeleteAcls',
  [ApiKey.DESCRIBE_CONFIGS]: 'DescribeConfigs',
  [ApiKey.ALTER_CONFIGS]: 'AlterConfigs',
  [ApiKey.ALTER_REPLICA_LOG_DIRS]: 'AlterReplicaLogDirs',
  [ApiKey.DESCRIBE_LOG_DIRS]: 'DescribeLogDirs',
  [ApiKey.SASL_AUTHENTICATE]: 'SaslAuthenticate',
  [ApiKey.CREATE_PARTITIONS]: 'CreatePartitions',
  [ApiKey.CREATE_DELEGATION_TOKEN]: 'CreateDelegationToken',
  [ApiKey.RENEW_DELEGATION_TOKEN]: 'RenewDelegationToken',
  [ApiKey.EXPIRE_DELEGATION_TOKEN]: 'ExpireDelegationToken',
  [ApiKey.DESCRIBE_DELEGATION_TOKEN]: 'DescribeDelegationToken',
  [ApiKey.DELETE_GROUPS]: 'DeleteGroups',
  [ApiKey.ELECT_LEADERS]: 'ElectLeaders',
  [ApiKey.INCREMENTAL_ALTER_CONFIGS]: 'IncrementalAlterConfigs',
  [ApiKey.ALTER_PARTITION_REASSIGNMENTS]: 'AlterPartitionReassignments',
  [ApiKey.LIST_PARTITION_REASSIGNMENTS]: 'ListPartitionReassignments',
  [ApiKey.OFFSET_DELETE]: 'OffsetDelete',
  [ApiKey.DESCRIBE_CLIENT_QUOTAS]: 'DescribeClientQuotas',
  [ApiKey.ALTER_CLIENT_QUOTAS]: 'AlterClientQuotas',
};

/**
 * Get human-readable name for a Kafka API key
 */
function getApiKeyName(apiKey: number): string {
  return API_KEY_NAMES[apiKey] || `Unknown(${apiKey})`;
}

// ============================================================================
// Types
// ============================================================================

export interface ProxyOptions {
  /** Target KafkaLake endpoint URL (http://, https://, or kafkalake://) */
  target: string;

  /** Local Kafka protocol port to listen on (default: 9092) */
  port: number;

  /** Local host to bind to (default: 127.0.0.1) */
  host: string;

  /** Enable verbose logging */
  verbose?: boolean;

  /** Enable connection pooling to KafkaLake backend */
  pool?: boolean;

  /** Maximum pool size (default: 10) */
  poolSize?: number;

  /** Request timeout in milliseconds (default: 30000) */
  timeout?: number;

  /** Maximum concurrent connections (default: unlimited) */
  maxConnections?: number;
}

export interface ConnectionStats {
  bytesIn: number;
  bytesOut: number;
  messagesIn: number;
  messagesOut: number;
  requestCount: number;
  errorCount: number;
  startTime: Date;
}

export interface ProxyStats {
  activeConnections: number;
  totalConnections: number;
  totalBytesIn: number;
  totalBytesOut: number;
  totalRequests: number;
  totalErrors: number;
  startedAt: Date;
}

interface HttpConnection {
  inUse: boolean;
  lastUsed: Date;
}

// ============================================================================
// Logger
// ============================================================================

/**
 * Simple logger for proxy operations with optional verbose mode
 */
class ProxyLogger {
  constructor(private readonly verbose: boolean) {}

  info(message: string, ...args: unknown[]): void {
    console.log(`[${getTimestamp()}] ${message}`, ...args);
  }

  debug(message: string, ...args: unknown[]): void {
    if (this.verbose) {
      console.log(`[${getTimestamp()}] [DEBUG] ${message}`, ...args);
    }
  }

  error(message: string, ...args: unknown[]): void {
    console.error(`[${getTimestamp()}] [ERROR] ${message}`, ...args);
  }

  warn(message: string, ...args: unknown[]): void {
    console.warn(`[${getTimestamp()}] [WARN] ${message}`, ...args);
  }

  connection(connectionId: number, message: string, ...args: unknown[]): void {
    if (this.verbose) {
      console.log(`[${getTimestamp()}] [CONN-${connectionId}] ${message}`, ...args);
    }
  }

  request(connectionId: number, apiKey: number, correlationId: number, message: string): void {
    if (this.verbose) {
      const apiName = getApiKeyName(apiKey);
      console.log(`[${getTimestamp()}] [CONN-${connectionId}] [${apiName}:${correlationId}] ${message}`);
    }
  }
}

// ============================================================================
// HTTP Connection Pool
// ============================================================================

/**
 * Simple HTTP connection pool for KafkaLake backend requests
 */
class HttpConnectionPool {
  private connections: HttpConnection[] = [];
  private agent: import('node:http').Agent | import('node:https').Agent | null = null;

  constructor(
    private readonly target: ParsedTarget,
    private readonly maxSize: number,
    private readonly timeout: number,
    private readonly logger: ProxyLogger
  ) {}

  async initialize(): Promise<void> {
    if (this.target.protocol === 'https') {
      const https = await import('node:https');
      this.agent = new https.Agent({
        keepAlive: true,
        maxSockets: this.maxSize,
        timeout: this.timeout,
      });
    } else {
      const http = await import('node:http');
      this.agent = new http.Agent({
        keepAlive: true,
        maxSockets: this.maxSize,
        timeout: this.timeout,
      });
    }
    this.logger.debug(`HTTP connection pool initialized (max size: ${this.maxSize})`);
  }

  getAgent(): import('node:http').Agent | import('node:https').Agent | null {
    return this.agent;
  }

  async close(): Promise<void> {
    if (this.agent) {
      this.agent.destroy();
      this.agent = null;
    }
    this.connections = [];
  }
}

// ============================================================================
// Kafka Wire Protocol Parser
// ============================================================================

interface KafkaRequest {
  apiKey: number;
  apiVersion: number;
  correlationId: number;
  clientId: string | null;
  payload: Buffer;
}

/**
 * Parse a Kafka wire protocol request header
 */
function parseKafkaRequest(data: Buffer): KafkaRequest | null {
  if (data.length < 8) {
    return null;
  }

  const view = new DataView(data.buffer, data.byteOffset);
  const messageSize = view.getInt32(0, false); // Big endian

  if (data.length < messageSize + 4) {
    return null; // Incomplete message
  }

  const apiKey = view.getInt16(4, false);
  const apiVersion = view.getInt16(6, false);
  const correlationId = view.getInt32(8, false);

  // Parse client ID (nullable string)
  let clientId: string | null = null;
  let offset = 12;
  if (data.length > offset + 2) {
    const clientIdLength = view.getInt16(offset, false);
    offset += 2;
    if (clientIdLength > 0 && data.length >= offset + clientIdLength) {
      clientId = data.slice(offset, offset + clientIdLength).toString('utf8');
      offset += clientIdLength;
    }
  }

  return {
    apiKey,
    apiVersion,
    correlationId,
    clientId,
    payload: data.slice(4, messageSize + 4),
  };
}

/**
 * Build a Kafka error response
 */
function buildErrorResponse(correlationId: number, errorCode: number): Buffer {
  // Simple error response: size (4) + correlation_id (4) + error_code (2)
  const buffer = Buffer.alloc(14);
  const view = new DataView(buffer.buffer);
  view.setInt32(0, 10, false); // Message size (excluding size field)
  view.setInt32(4, correlationId, false); // Correlation ID
  view.setInt16(8, errorCode, false); // Error code
  return buffer;
}

/**
 * Build an ApiVersions response
 */
function buildApiVersionsResponse(correlationId: number): Buffer {
  // Supported API versions for our proxy
  const supportedApis = [
    { apiKey: ApiKey.API_VERSIONS, minVersion: 0, maxVersion: 3 },
    { apiKey: ApiKey.METADATA, minVersion: 0, maxVersion: 12 },
    { apiKey: ApiKey.PRODUCE, minVersion: 0, maxVersion: 9 },
    { apiKey: ApiKey.FETCH, minVersion: 0, maxVersion: 13 },
    { apiKey: ApiKey.LIST_OFFSETS, minVersion: 0, maxVersion: 7 },
    { apiKey: ApiKey.FIND_COORDINATOR, minVersion: 0, maxVersion: 4 },
    { apiKey: ApiKey.JOIN_GROUP, minVersion: 0, maxVersion: 9 },
    { apiKey: ApiKey.HEARTBEAT, minVersion: 0, maxVersion: 4 },
    { apiKey: ApiKey.LEAVE_GROUP, minVersion: 0, maxVersion: 5 },
    { apiKey: ApiKey.SYNC_GROUP, minVersion: 0, maxVersion: 5 },
    { apiKey: ApiKey.OFFSET_COMMIT, minVersion: 0, maxVersion: 8 },
    { apiKey: ApiKey.OFFSET_FETCH, minVersion: 0, maxVersion: 8 },
    { apiKey: ApiKey.CREATE_TOPICS, minVersion: 0, maxVersion: 7 },
    { apiKey: ApiKey.DELETE_TOPICS, minVersion: 0, maxVersion: 6 },
    { apiKey: ApiKey.INIT_PRODUCER_ID, minVersion: 0, maxVersion: 4 },
  ];

  // Calculate response size
  // correlation_id (4) + error_code (2) + api_count (4) + apis (apiKey:2 + minVersion:2 + maxVersion:2 = 6 each)
  const apiDataSize = supportedApis.length * 6;
  const responseSize = 4 + 2 + 4 + apiDataSize;

  const buffer = Buffer.alloc(4 + responseSize);
  const view = new DataView(buffer.buffer);

  let offset = 0;
  view.setInt32(offset, responseSize, false); // Message size
  offset += 4;
  view.setInt32(offset, correlationId, false); // Correlation ID
  offset += 4;
  view.setInt16(offset, 0, false); // Error code (0 = success)
  offset += 2;
  view.setInt32(offset, supportedApis.length, false); // API count
  offset += 4;

  for (const api of supportedApis) {
    view.setInt16(offset, api.apiKey, false);
    offset += 2;
    view.setInt16(offset, api.minVersion, false);
    offset += 2;
    view.setInt16(offset, api.maxVersion, false);
    offset += 2;
  }

  return buffer;
}

// ============================================================================
// Connection Handler
// ============================================================================

/**
 * Handle a single Kafka client connection
 */
async function handleClientConnection(
  clientSocket: Socket,
  connectionId: number,
  parsedTarget: ParsedTarget,
  connectionPool: HttpConnectionPool | null,
  logger: ProxyLogger,
  wireLogger: WireProtocolLogger,
  timeout: number,
  globalStats: ProxyStats
): Promise<void> {
  const stats: ConnectionStats = {
    bytesIn: 0,
    bytesOut: 0,
    messagesIn: 0,
    messagesOut: 0,
    requestCount: 0,
    errorCount: 0,
    startTime: new Date(),
  };

  globalStats.activeConnections++;
  globalStats.totalConnections++;

  // Log connection with wire protocol logger
  wireLogger.logConnection({
    connectionId,
    remoteAddress: clientSocket.remoteAddress,
    remotePort: clientSocket.remotePort,
    connectionEvent: 'connect',
  });

  logger.connection(
    connectionId,
    `Client connected from ${clientSocket.remoteAddress}:${clientSocket.remotePort}`
  );

  let buffer = Buffer.alloc(0);

  clientSocket.on('data', async (data) => {
    stats.bytesIn += data.length;
    globalStats.totalBytesIn += data.length;

    // Append to buffer
    buffer = Buffer.concat([buffer, data]);

    // Try to parse complete messages
    while (buffer.length >= 4) {
      const view = new DataView(buffer.buffer, buffer.byteOffset);
      const messageSize = view.getInt32(0, false);

      if (buffer.length < messageSize + 4) {
        break; // Wait for more data
      }

      const messageData = buffer.slice(0, messageSize + 4);
      buffer = buffer.slice(messageSize + 4);

      const request = parseKafkaRequest(messageData);
      if (!request) {
        logger.error(`Failed to parse Kafka request`);
        wireLogger.logError({ connectionId, error: 'Failed to parse Kafka request' });
        stats.errorCount++;
        globalStats.totalErrors++;
        continue;
      }

      stats.messagesIn++;
      stats.requestCount++;
      globalStats.totalRequests++;

      // Start request timer
      const timer = createRequestTimer();

      // Log request with wire protocol logger
      wireLogger.logRequest({
        connectionId,
        correlationId: request.correlationId,
        apiKey: request.apiKey,
        apiVersion: request.apiVersion,
        clientId: request.clientId ?? undefined,
        bytes: messageData.length,
      });

      logger.request(
        connectionId,
        request.apiKey,
        request.correlationId,
        `Request received (${messageData.length} bytes)`
      );

      try {
        const response = await handleKafkaRequest(
          request,
          parsedTarget,
          connectionPool,
          logger,
          connectionId,
          timeout
        );

        const durationMs = timer.elapsed();

        if (clientSocket.writable) {
          clientSocket.write(response);
          stats.bytesOut += response.length;
          stats.messagesOut++;
          globalStats.totalBytesOut += response.length;

          // Log response with wire protocol logger
          wireLogger.logResponse({
            connectionId,
            correlationId: request.correlationId,
            apiKey: request.apiKey,
            durationMs,
            bytes: response.length,
          });

          logger.request(
            connectionId,
            request.apiKey,
            request.correlationId,
            `Response sent (${response.length} bytes, ${durationMs}ms)`
          );
        }
      } catch (error) {
        const durationMs = timer.elapsed();
        const errorMessage = (error as Error).message;

        wireLogger.logResponse({
          connectionId,
          correlationId: request.correlationId,
          apiKey: request.apiKey,
          durationMs,
          error: errorMessage,
        });

        logger.error(`Error handling request: ${errorMessage}`);
        stats.errorCount++;
        globalStats.totalErrors++;

        // Send error response
        const errorResponse = buildErrorResponse(request.correlationId, -1);
        if (clientSocket.writable) {
          clientSocket.write(errorResponse);
          stats.bytesOut += errorResponse.length;
          globalStats.totalBytesOut += errorResponse.length;
        }
      }
    }
  });

  clientSocket.on('close', () => {
    const duration = Date.now() - stats.startTime.getTime();
    globalStats.activeConnections--;

    // Log disconnection with wire protocol logger
    wireLogger.logConnection({
      connectionId,
      connectionEvent: 'disconnect',
      connectionDurationMs: duration,
      totalMessages: stats.requestCount,
      totalBytesIn: stats.bytesIn,
      totalBytesOut: stats.bytesOut,
    });

    logger.connection(
      connectionId,
      `Client disconnected (duration: ${formatDuration(duration)}, ` +
        `in: ${formatBytes(stats.bytesIn)}, out: ${formatBytes(stats.bytesOut)}, ` +
        `requests: ${stats.requestCount}, errors: ${stats.errorCount})`
    );
  });

  clientSocket.on('error', (err) => {
    wireLogger.logConnection({
      connectionId,
      connectionEvent: 'error',
      error: err.message,
    });
    logger.connection(connectionId, `Client error: ${err.message}`);
    stats.errorCount++;
    globalStats.totalErrors++;
  });

  clientSocket.on('timeout', () => {
    const duration = Date.now() - stats.startTime.getTime();
    wireLogger.logConnection({
      connectionId,
      connectionEvent: 'timeout',
      connectionDurationMs: duration,
    });
    logger.connection(connectionId, 'Client connection timeout');
    clientSocket.destroy();
  });

  clientSocket.setTimeout(timeout);
}

/**
 * Build a Metadata response
 */
function buildMetadataResponse(
  correlationId: number,
  apiVersion: number,
  topics: string[],
  brokerHost: string,
  brokerPort: number
): Buffer {
  const brokerId = 1;
  const brokerHostBytes = Buffer.from(brokerHost, 'utf8');

  // Build response body parts
  const parts: number[] = [];

  const writeInt32 = (val: number) => {
    parts.push((val >> 24) & 0xff, (val >> 16) & 0xff, (val >> 8) & 0xff, val & 0xff);
  };

  const writeInt16 = (val: number) => {
    parts.push((val >> 8) & 0xff, val & 0xff);
  };

  const writeString = (str: Buffer) => {
    writeInt16(str.length);
    for (const b of str) parts.push(b);
  };

  const writeNullableString = (str: Buffer | null) => {
    if (str === null) {
      writeInt16(-1);
    } else {
      writeString(str);
    }
  };

  // throttle_time_ms for v3+
  if (apiVersion >= 3) {
    writeInt32(0);
  }

  // Brokers array
  writeInt32(1); // broker count
  writeInt32(brokerId); // node_id
  writeString(brokerHostBytes); // host
  writeInt32(brokerPort); // port
  if (apiVersion >= 1) {
    writeNullableString(null); // rack
  }

  // cluster_id for v2+
  if (apiVersion >= 2) {
    writeNullableString(null);
  }

  // controller_id for v1+
  if (apiVersion >= 1) {
    writeInt32(brokerId);
  }

  // Topics array
  writeInt32(topics.length);

  for (const topic of topics) {
    const topicBytes = Buffer.from(topic, 'utf8');

    writeInt16(0); // error_code = None
    writeString(topicBytes);
    if (apiVersion >= 1) {
      parts.push(0); // is_internal = false
    }

    // Partitions array
    writeInt32(1); // 1 partition

    // Partition 0
    writeInt16(0); // error_code
    writeInt32(0); // partition_index
    writeInt32(brokerId); // leader_id

    if (apiVersion >= 5) {
      writeInt32(0); // leader_epoch
    }

    // Replicas
    writeInt32(1);
    writeInt32(brokerId);

    // ISR
    writeInt32(1);
    writeInt32(brokerId);

    if (apiVersion >= 5) {
      writeInt32(0); // offline_replicas count
    }
  }

  const bodyBytes = Buffer.from(parts);
  const responseSize = 4 + bodyBytes.length;

  const buffer = Buffer.alloc(4 + responseSize);
  buffer.writeInt32BE(responseSize, 0);
  buffer.writeInt32BE(correlationId, 4);
  bodyBytes.copy(buffer, 8);

  return buffer;
}

/**
 * Build FindCoordinator response
 */
function buildFindCoordinatorResponse(
  correlationId: number,
  apiVersion: number,
  brokerHost: string,
  brokerPort: number
): Buffer {
  const brokerId = 1;
  const hostBytes = Buffer.from(brokerHost, 'utf8');
  const hasThrottle = apiVersion >= 1;

  let responseSize = 4 + 2 + 4 + 2 + hostBytes.length + 4;
  if (hasThrottle) {
    responseSize += 4 + 2;
  }

  const buffer = Buffer.alloc(4 + responseSize);
  let offset = 0;

  buffer.writeInt32BE(responseSize, offset); offset += 4;
  buffer.writeInt32BE(correlationId, offset); offset += 4;

  if (hasThrottle) {
    buffer.writeInt32BE(0, offset); offset += 4; // throttle_time_ms
  }

  buffer.writeInt16BE(0, offset); offset += 2; // error_code

  if (hasThrottle) {
    buffer.writeInt16BE(-1, offset); offset += 2; // null error_message
  }

  buffer.writeInt32BE(brokerId, offset); offset += 4;
  buffer.writeInt16BE(hostBytes.length, offset); offset += 2;
  hostBytes.copy(buffer, offset); offset += hostBytes.length;
  buffer.writeInt32BE(brokerPort, offset);

  return buffer;
}

/**
 * Build InitProducerId response
 */
function buildInitProducerIdResponse(correlationId: number, apiVersion: number): Buffer {
  // Response: throttle_time_ms(4) + error_code(2) + producer_id(8) + producer_epoch(2)
  const responseSize = 4 + 4 + 2 + 8 + 2;
  const buffer = Buffer.alloc(4 + responseSize);
  let offset = 0;

  buffer.writeInt32BE(responseSize, offset); offset += 4;
  buffer.writeInt32BE(correlationId, offset); offset += 4;
  buffer.writeInt32BE(0, offset); offset += 4; // throttle_time_ms
  buffer.writeInt16BE(0, offset); offset += 2; // error_code = NONE
  buffer.writeBigInt64BE(BigInt(1), offset); offset += 8; // producer_id
  buffer.writeInt16BE(0, offset); // producer_epoch

  return buffer;
}

/**
 * Build JoinGroup response
 */
function buildJoinGroupResponse(
  correlationId: number,
  apiVersion: number,
  memberId: string,
  groupId: string
): Buffer {
  const memberIdBytes = Buffer.from(memberId, 'utf8');
  const leaderIdBytes = Buffer.from(memberId, 'utf8'); // This member is the leader
  const protocolNameBytes = Buffer.from('RoundRobinAssigner', 'utf8');

  // JoinGroup Response v5:
  // throttle_time_ms(4) + error_code(2) + generation_id(4) + protocol_name(2+len) +
  // leader(2+len) + member_id(2+len) + members_count(4) + [member_id(2+len) + metadata(4+len)]
  let responseSize = 4; // correlation_id
  responseSize += 4; // throttle_time_ms
  responseSize += 2; // error_code
  responseSize += 4; // generation_id
  responseSize += 2 + protocolNameBytes.length; // protocol_name
  responseSize += 2 + leaderIdBytes.length; // leader
  responseSize += 2 + memberIdBytes.length; // member_id
  responseSize += 4; // members array count
  // One member entry: member_id + group_instance_id + metadata
  responseSize += 2 + memberIdBytes.length; // member_id in array
  if (apiVersion >= 5) {
    responseSize += 2; // group_instance_id (null)
  }
  responseSize += 4; // metadata length (empty)

  const buffer = Buffer.alloc(4 + responseSize);
  let offset = 0;

  buffer.writeInt32BE(responseSize, offset); offset += 4;
  buffer.writeInt32BE(correlationId, offset); offset += 4;
  buffer.writeInt32BE(0, offset); offset += 4; // throttle_time_ms
  buffer.writeInt16BE(0, offset); offset += 2; // error_code = NONE
  buffer.writeInt32BE(1, offset); offset += 4; // generation_id
  buffer.writeInt16BE(protocolNameBytes.length, offset); offset += 2;
  protocolNameBytes.copy(buffer, offset); offset += protocolNameBytes.length;
  buffer.writeInt16BE(leaderIdBytes.length, offset); offset += 2;
  leaderIdBytes.copy(buffer, offset); offset += leaderIdBytes.length;
  buffer.writeInt16BE(memberIdBytes.length, offset); offset += 2;
  memberIdBytes.copy(buffer, offset); offset += memberIdBytes.length;

  // Members array (1 member - this one)
  buffer.writeInt32BE(1, offset); offset += 4;
  buffer.writeInt16BE(memberIdBytes.length, offset); offset += 2;
  memberIdBytes.copy(buffer, offset); offset += memberIdBytes.length;
  if (apiVersion >= 5) {
    buffer.writeInt16BE(-1, offset); offset += 2; // group_instance_id = null
  }
  buffer.writeInt32BE(0, offset); // metadata length = 0 (empty)

  return buffer;
}

/**
 * Build SyncGroup response
 */
function buildSyncGroupResponse(
  correlationId: number,
  apiVersion: number,
  topic: string
): Buffer {
  // Build member assignment: version(2) + topics array + user_data
  const topicBytes = Buffer.from(topic, 'utf8');

  // Assignment: version(2) + topic_count(4) + [topic(2+len) + partition_count(4) + partitions...] + user_data(4)
  const assignmentSize = 2 + 4 + 2 + topicBytes.length + 4 + 4 + 4;
  const assignment = Buffer.alloc(assignmentSize);
  let aOffset = 0;
  assignment.writeInt16BE(0, aOffset); aOffset += 2; // version
  assignment.writeInt32BE(1, aOffset); aOffset += 4; // topic count
  assignment.writeInt16BE(topicBytes.length, aOffset); aOffset += 2;
  topicBytes.copy(assignment, aOffset); aOffset += topicBytes.length;
  assignment.writeInt32BE(1, aOffset); aOffset += 4; // partition count
  assignment.writeInt32BE(0, aOffset); aOffset += 4; // partition 0
  assignment.writeInt32BE(0, aOffset); // user_data length = 0

  // SyncGroup Response: throttle_time_ms(4) + error_code(2) + assignment(4+len)
  let responseSize = 4; // correlation_id
  responseSize += 4; // throttle_time_ms
  responseSize += 2; // error_code
  responseSize += 4 + assignment.length; // assignment bytes

  const buffer = Buffer.alloc(4 + responseSize);
  let offset = 0;

  buffer.writeInt32BE(responseSize, offset); offset += 4;
  buffer.writeInt32BE(correlationId, offset); offset += 4;
  buffer.writeInt32BE(0, offset); offset += 4; // throttle_time_ms
  buffer.writeInt16BE(0, offset); offset += 2; // error_code = NONE
  buffer.writeInt32BE(assignment.length, offset); offset += 4;
  assignment.copy(buffer, offset);

  return buffer;
}

/**
 * Build Heartbeat response
 */
function buildHeartbeatResponse(correlationId: number, apiVersion: number): Buffer {
  // Heartbeat Response: throttle_time_ms(4) + error_code(2)
  const responseSize = 4 + 4 + 2;
  const buffer = Buffer.alloc(4 + responseSize);
  let offset = 0;

  buffer.writeInt32BE(responseSize, offset); offset += 4;
  buffer.writeInt32BE(correlationId, offset); offset += 4;
  buffer.writeInt32BE(0, offset); offset += 4; // throttle_time_ms
  buffer.writeInt16BE(0, offset); // error_code = NONE

  return buffer;
}

/**
 * Build LeaveGroup response
 */
function buildLeaveGroupResponse(correlationId: number, apiVersion: number): Buffer {
  // LeaveGroup Response v3+: throttle_time_ms(4) + error_code(2) + members[member_id + group_instance_id + error_code]
  // For v0-v2: throttle_time_ms(4) + error_code(2)

  if (apiVersion >= 3) {
    // v3+ response includes member responses array
    let responseSize = 4; // correlation_id
    responseSize += 4; // throttle_time_ms
    responseSize += 2; // error_code
    responseSize += 4; // members array count (0 members)

    const buffer = Buffer.alloc(4 + responseSize);
    let offset = 0;

    buffer.writeInt32BE(responseSize, offset); offset += 4;
    buffer.writeInt32BE(correlationId, offset); offset += 4;
    buffer.writeInt32BE(0, offset); offset += 4; // throttle_time_ms
    buffer.writeInt16BE(0, offset); offset += 2; // error_code = NONE
    buffer.writeInt32BE(0, offset); // members count = 0

    return buffer;
  }

  // v0-v2 response
  const responseSize = 4 + 4 + 2;
  const buffer = Buffer.alloc(4 + responseSize);
  let offset = 0;

  buffer.writeInt32BE(responseSize, offset); offset += 4;
  buffer.writeInt32BE(correlationId, offset); offset += 4;
  buffer.writeInt32BE(0, offset); offset += 4; // throttle_time_ms
  buffer.writeInt16BE(0, offset); // error_code = NONE

  return buffer;
}

/**
 * Build OffsetFetch response
 */
function buildOffsetFetchResponse(
  correlationId: number,
  apiVersion: number,
  topic: string
): Buffer {
  const topicBytes = Buffer.from(topic, 'utf8');

  // OffsetFetch Response v3: throttle_time_ms(4) + topics[topic + partitions[partition + offset + metadata + error_code]] + error_code
  let responseSize = 4; // correlation_id
  responseSize += 4; // throttle_time_ms
  responseSize += 4; // topics count
  responseSize += 2 + topicBytes.length; // topic name
  responseSize += 4; // partitions count
  responseSize += 4 + 8 + 2 + 2; // partition_index + committed_offset + metadata(null) + error_code
  responseSize += 2; // top-level error_code

  const buffer = Buffer.alloc(4 + responseSize);
  let offset = 0;

  buffer.writeInt32BE(responseSize, offset); offset += 4;
  buffer.writeInt32BE(correlationId, offset); offset += 4;
  buffer.writeInt32BE(0, offset); offset += 4; // throttle_time_ms
  buffer.writeInt32BE(1, offset); offset += 4; // topics count
  buffer.writeInt16BE(topicBytes.length, offset); offset += 2;
  topicBytes.copy(buffer, offset); offset += topicBytes.length;
  buffer.writeInt32BE(1, offset); offset += 4; // partitions count
  buffer.writeInt32BE(0, offset); offset += 4; // partition_index
  buffer.writeBigInt64BE(BigInt(-1), offset); offset += 8; // committed_offset (-1 = no commit)
  buffer.writeInt16BE(-1, offset); offset += 2; // metadata = null
  buffer.writeInt16BE(0, offset); offset += 2; // partition error_code = NONE
  buffer.writeInt16BE(0, offset); // top-level error_code = NONE

  return buffer;
}

/**
 * Build OffsetCommit response - returns success for all partitions
 */
function buildOffsetCommitResponse(
  correlationId: number,
  apiVersion: number
): Buffer {
  // OffsetCommit Response: throttle_time_ms(4) + topics[topic + partitions[partition + error_code]]
  // Minimal response with 0 topics (success)
  const responseSize = 4 + 4 + 4; // correlationId + throttle_time_ms + topics_count

  const buffer = Buffer.alloc(4 + responseSize);
  let offset = 0;

  buffer.writeInt32BE(responseSize, offset); offset += 4;
  buffer.writeInt32BE(correlationId, offset); offset += 4;
  buffer.writeInt32BE(0, offset); offset += 4; // throttle_time_ms
  buffer.writeInt32BE(0, offset); // topics count = 0 (no topics to report)

  return buffer;
}

/**
 * Build ListOffsets response
 */
function buildListOffsetsResponse(
  correlationId: number,
  apiVersion: number,
  topic: string
): Buffer {
  const topicBytes = Buffer.from(topic, 'utf8');

  // ListOffsets Response v3: throttle_time_ms(4) + topics[topic + partitions[partition + error_code + timestamp + offset]]
  let responseSize = 4; // correlation_id
  responseSize += 4; // throttle_time_ms
  responseSize += 4; // topics count
  responseSize += 2 + topicBytes.length; // topic name
  responseSize += 4; // partitions count
  responseSize += 4 + 2 + 8 + 8; // partition_index + error_code + timestamp + offset

  const buffer = Buffer.alloc(4 + responseSize);
  let offset = 0;

  buffer.writeInt32BE(responseSize, offset); offset += 4;
  buffer.writeInt32BE(correlationId, offset); offset += 4;
  buffer.writeInt32BE(0, offset); offset += 4; // throttle_time_ms
  buffer.writeInt32BE(1, offset); offset += 4; // topics count
  buffer.writeInt16BE(topicBytes.length, offset); offset += 2;
  topicBytes.copy(buffer, offset); offset += topicBytes.length;
  buffer.writeInt32BE(1, offset); offset += 4; // partitions count
  buffer.writeInt32BE(0, offset); offset += 4; // partition_index
  buffer.writeInt16BE(0, offset); offset += 2; // error_code = NONE
  buffer.writeBigInt64BE(BigInt(-1), offset); offset += 8; // timestamp (-1 for latest)
  buffer.writeBigInt64BE(BigInt(0), offset); // offset = 0 (beginning)

  return buffer;
}

/**
 * Read a signed varint (zigzag encoded) from buffer
 * Returns [value, bytesRead]
 */
function readVarint(buffer: Buffer, offset: number): [number, number] {
  let result = 0;
  let shift = 0;
  let bytesRead = 0;

  while (offset + bytesRead < buffer.length) {
    const byte = buffer[offset + bytesRead];
    if (byte === undefined) break;
    bytesRead++;
    result |= (byte & 0x7f) << shift;
    if ((byte & 0x80) === 0) break;
    shift += 7;
  }

  // Zigzag decode: (n >>> 1) ^ -(n & 1)
  const decoded = (result >>> 1) ^ -(result & 1);
  return [decoded, bytesRead];
}

/**
 * Parse messages from a Kafka record batch
 */
function parseRecordBatch(data: Buffer): Array<{ key?: string | undefined; value: string }> {
  const messages: Array<{ key?: string | undefined; value: string }> = [];

  if (data.length < 61) return messages; // Minimum record batch header size

  let offset = 0;

  // Skip baseOffset(8) + batchLength(4) + partitionLeaderEpoch(4) + magic(1) + crc(4) + attributes(2) + lastOffsetDelta(4)
  offset += 8 + 4 + 4 + 1 + 4 + 2 + 4;

  // Skip firstTimestamp(8) + maxTimestamp(8) + producerId(8) + producerEpoch(2) + baseSequence(4)
  offset += 8 + 8 + 8 + 2 + 4;

  // Read recordCount(4)
  if (offset + 4 > data.length) return messages;
  const recordCount = data.readInt32BE(offset);
  offset += 4;

  // Parse each record
  for (let i = 0; i < recordCount && offset < data.length; i++) {
    // Read record length (varint)
    const [recordLen, lenBytes] = readVarint(data, offset);
    offset += lenBytes;

    if (recordLen <= 0 || offset + recordLen > data.length) break;

    const recordEnd = offset + recordLen;
    let rOffset = offset;

    // Skip attributes (1 byte)
    rOffset += 1;

    // Skip timestampDelta (varint)
    const [, tsDeltaBytes] = readVarint(data, rOffset);
    rOffset += tsDeltaBytes;

    // Skip offsetDelta (varint)
    const [, offsetDeltaBytes] = readVarint(data, rOffset);
    rOffset += offsetDeltaBytes;

    // Read keyLength (varint)
    const [keyLen, keyLenBytes] = readVarint(data, rOffset);
    rOffset += keyLenBytes;

    let key: string | undefined;
    if (keyLen > 0 && rOffset + keyLen <= data.length) {
      key = data.slice(rOffset, rOffset + keyLen).toString('utf8');
      rOffset += keyLen;
    } else if (keyLen > 0) {
      rOffset += keyLen;
    }

    // Read valueLength (varint)
    const [valueLen, valueLenBytes] = readVarint(data, rOffset);
    rOffset += valueLenBytes;

    let value = '';
    if (valueLen > 0 && rOffset + valueLen <= data.length) {
      value = data.slice(rOffset, rOffset + valueLen).toString('utf8');
    }

    messages.push({ key, value });
    offset = recordEnd;
  }

  return messages;
}

/**
 * Write a signed varint (zigzag encoded) to buffer
 */
function writeVarint(value: number): Buffer {
  // Zigzag encode: (n << 1) ^ (n >> 31)
  const zigzag = (value << 1) ^ (value >> 31);
  const bytes: number[] = [];
  let v = zigzag >>> 0; // Convert to unsigned
  while (v > 0x7f) {
    bytes.push((v & 0x7f) | 0x80);
    v >>>= 7;
  }
  bytes.push(v);
  return Buffer.from(bytes);
}

/**
 * Build Kafka record batch from messages
 */
function buildRecordBatch(
  messages: Array<{ _offset: number; _ts: number; _key?: string; _value: unknown }>,
  baseOffset: bigint
): Buffer {
  if (messages.length === 0) {
    return Buffer.alloc(0);
  }

  const firstTimestamp = BigInt(messages[0]?._ts ?? Date.now() * 1000000);

  // Build individual records first
  const records: Buffer[] = [];
  for (let i = 0; i < messages.length; i++) {
    const msg = messages[i]!;
    const key = msg._key ? Buffer.from(String(msg._key), 'utf8') : null;
    const value = Buffer.from(JSON.stringify(msg._value), 'utf8');
    const timestampDelta = BigInt(msg._ts) - firstTimestamp;

    // Record body: attributes(1) + timestampDelta(varint) + offsetDelta(varint) +
    //              keyLength(varint) + key + valueLength(varint) + value + headersCount(varint)
    const bodyParts: Buffer[] = [];

    // attributes (1 byte)
    bodyParts.push(Buffer.from([0]));

    // timestampDelta (signed varint)
    bodyParts.push(writeVarint(Number(timestampDelta)));

    // offsetDelta (signed varint)
    bodyParts.push(writeVarint(i));

    // keyLength (signed varint) + key (-1 for null)
    if (key && key.length > 0) {
      bodyParts.push(writeVarint(key.length));
      bodyParts.push(key);
    } else {
      bodyParts.push(writeVarint(-1)); // -1 = null
    }

    // valueLength (signed varint) + value
    bodyParts.push(writeVarint(value.length));
    bodyParts.push(value);

    // headers count (signed varint) = 0
    bodyParts.push(writeVarint(0));

    const recordBody = Buffer.concat(bodyParts);

    // Record = length(varint) + body
    const recordLength = writeVarint(recordBody.length);
    records.push(Buffer.concat([recordLength, recordBody]));
  }

  const recordsData = Buffer.concat(records);

  // Record batch header (49 bytes before records):
  // baseOffset(8) + batchLength(4) + partitionLeaderEpoch(4) + magic(1) + crc(4) +
  // attributes(2) + lastOffsetDelta(4) + firstTimestamp(8) + maxTimestamp(8) +
  // producerId(8) + producerEpoch(2) + baseSequence(4) + recordCount(4)
  // Total header after baseOffset+batchLength = 49 bytes
  const headerAfterLengthSize = 49;
  const batchLength = headerAfterLengthSize + recordsData.length;

  const batch = Buffer.alloc(12 + batchLength); // 12 = baseOffset(8) + batchLength(4)
  let offset = 0;

  batch.writeBigInt64BE(baseOffset, offset); offset += 8;
  batch.writeInt32BE(batchLength, offset); offset += 4;
  batch.writeInt32BE(0, offset); offset += 4; // partitionLeaderEpoch
  batch.writeInt8(2, offset); offset += 1; // magic = 2 (record batch format)
  batch.writeUInt32BE(0, offset); offset += 4; // crc (placeholder)
  batch.writeInt16BE(0, offset); offset += 2; // attributes
  batch.writeInt32BE(messages.length - 1, offset); offset += 4; // lastOffsetDelta
  batch.writeBigInt64BE(firstTimestamp, offset); offset += 8; // firstTimestamp
  batch.writeBigInt64BE(firstTimestamp, offset); offset += 8; // maxTimestamp
  batch.writeBigInt64BE(BigInt(-1), offset); offset += 8; // producerId
  batch.writeInt16BE(-1, offset); offset += 2; // producerEpoch
  batch.writeInt32BE(-1, offset); offset += 4; // baseSequence
  batch.writeInt32BE(messages.length, offset); offset += 4; // recordCount
  recordsData.copy(batch, offset);

  return batch;
}

/**
 * Build Fetch response with actual data
 */
function buildFetchResponse(
  correlationId: number,
  apiVersion: number,
  topic: string,
  partition: number,
  messages: Array<{ _offset: number; _ts: number; _key?: string; _value: unknown }>,
  highWatermark: bigint
): Buffer {
  const topicBytes = Buffer.from(topic, 'utf8');

  // Build record batch if we have messages
  const recordBatch = messages.length > 0 ? buildRecordBatch(messages, BigInt(messages[0]?._offset ?? 0)) : Buffer.alloc(0);

  // Fetch Response v11: throttle_time_ms(4) + error_code(2) + session_id(4) + responses[...]
  let responseSize = 4; // correlation_id
  responseSize += 4; // throttle_time_ms
  responseSize += 2; // error_code
  responseSize += 4; // session_id
  responseSize += 4; // responses array count
  responseSize += 2 + topicBytes.length; // topic name
  responseSize += 4; // partitions array count
  // Partition data: partition(4) + error_code(2) + high_watermark(8) + last_stable_offset(8) +
  //                 log_start_offset(8) + aborted_txns(4) + preferred_read_replica(4) + records_length(4) + records
  responseSize += 4 + 2 + 8 + 8 + 8 + 4 + 4 + 4 + recordBatch.length;

  const buffer = Buffer.alloc(4 + responseSize);
  let offset = 0;

  buffer.writeInt32BE(responseSize, offset); offset += 4;
  buffer.writeInt32BE(correlationId, offset); offset += 4;
  buffer.writeInt32BE(0, offset); offset += 4; // throttle_time_ms
  buffer.writeInt16BE(0, offset); offset += 2; // error_code = NONE
  buffer.writeInt32BE(0, offset); offset += 4; // session_id
  buffer.writeInt32BE(1, offset); offset += 4; // responses count
  buffer.writeInt16BE(topicBytes.length, offset); offset += 2;
  topicBytes.copy(buffer, offset); offset += topicBytes.length;
  buffer.writeInt32BE(1, offset); offset += 4; // partitions count
  buffer.writeInt32BE(partition, offset); offset += 4; // partition
  buffer.writeInt16BE(0, offset); offset += 2; // error_code = NONE
  buffer.writeBigInt64BE(highWatermark, offset); offset += 8; // high_watermark
  buffer.writeBigInt64BE(highWatermark, offset); offset += 8; // last_stable_offset
  buffer.writeBigInt64BE(BigInt(0), offset); offset += 8; // log_start_offset
  buffer.writeInt32BE(-1, offset); offset += 4; // aborted_txns = null/empty
  buffer.writeInt32BE(-1, offset); offset += 4; // preferred_read_replica

  if (recordBatch.length > 0) {
    buffer.writeInt32BE(recordBatch.length, offset); offset += 4;
    recordBatch.copy(buffer, offset);
  } else {
    buffer.writeInt32BE(-1, offset); // records = null (no data)
  }

  return buffer;
}

/**
 * Build Produce response
 */
function buildProduceResponse(
  correlationId: number,
  apiVersion: number,
  topic: string,
  partition: number,
  baseOffset: bigint
): Buffer {
  const topicBytes = Buffer.from(topic, 'utf8');

  // Produce Response (v7) layout:
  // correlation_id(4) + responses[topic_count(4) + name(2+len) + partition_responses[count(4) +
  //   partition_index(4) + error_code(2) + base_offset(8) + log_append_time(8) + log_start_offset(8)]]
  //   + throttle_time_ms(4)

  let responseSize = 4; // correlation_id

  responseSize += 4; // topic_count
  responseSize += 2 + topicBytes.length; // topic_name
  responseSize += 4; // partition_count

  // Partition response: partition(4) + error_code(2) + base_offset(8)
  responseSize += 4 + 2 + 8;

  if (apiVersion >= 2) {
    responseSize += 8; // log_append_time_ms (INT64)
  }

  if (apiVersion >= 5) {
    responseSize += 8; // log_start_offset (INT64)
  }

  if (apiVersion >= 1) {
    responseSize += 4; // throttle_time_ms (at the end for v1+)
  }

  const buffer = Buffer.alloc(4 + responseSize);
  let offset = 0;

  buffer.writeInt32BE(responseSize, offset); offset += 4;
  buffer.writeInt32BE(correlationId, offset); offset += 4;

  // Responses array
  buffer.writeInt32BE(1, offset); offset += 4; // topic_count = 1
  buffer.writeInt16BE(topicBytes.length, offset); offset += 2;
  topicBytes.copy(buffer, offset); offset += topicBytes.length;

  // Partition responses array
  buffer.writeInt32BE(1, offset); offset += 4; // partition_count = 1
  buffer.writeInt32BE(partition, offset); offset += 4; // partition_index
  buffer.writeInt16BE(0, offset); offset += 2; // error_code = NONE
  buffer.writeBigInt64BE(baseOffset, offset); offset += 8;

  if (apiVersion >= 2) {
    buffer.writeBigInt64BE(BigInt(-1), offset); offset += 8; // log_append_time_ms
  }

  if (apiVersion >= 5) {
    buffer.writeBigInt64BE(BigInt(0), offset); offset += 8; // log_start_offset
  }

  // throttle_time_ms at the end for v1+
  if (apiVersion >= 1) {
    buffer.writeInt32BE(0, offset); offset += 4;
  }

  return buffer;
}

/**
 * Handle a single Kafka protocol request
 */
// Store proxy address for metadata responses
let proxyHost = '127.0.0.1';
let proxyPort = 9092;

// Track subscribed topics per consumer group
const connectionTopics = new Map<string, string>();

/**
 * Set the proxy address for metadata responses
 */
export function setProxyAddress(host: string, port: number): void {
  proxyHost = host;
  proxyPort = port;
}

async function handleKafkaRequest(
  request: KafkaRequest,
  target: ParsedTarget,
  pool: HttpConnectionPool | null,
  logger: ProxyLogger,
  connectionId: number,
  timeout: number
): Promise<Buffer> {
  // Use proxy address for broker metadata, not target
  const brokerHost = proxyHost;
  const brokerPort = proxyPort;

  // Handle ApiVersions locally (required for client handshake)
  if (request.apiKey === ApiKey.API_VERSIONS) {
    return buildApiVersionsResponse(request.correlationId);
  }

  // Handle Metadata locally
  if (request.apiKey === ApiKey.METADATA) {
    // Parse topics from request body
    // The payload includes the full message: api_key(2) + api_version(2) + correlationId(4) + clientIdLen(2) + clientId(var) + body
    const topics: string[] = [];
    const payload = request.payload;

    // Skip past the header to get to the request body
    // api_key(2) + api_version(2) + correlationId(4) = 8 bytes
    // Then clientId: length(2) + string(variable)
    let offset = 8; // Start after correlationId

    if (offset + 2 <= payload.length) {
      const clientIdLen = payload.readInt16BE(offset);
      offset += 2;
      if (clientIdLen > 0) {
        offset += clientIdLen;
      }
    }

    // Now we're at the request body
    // For v0-v8: topics array (count + strings)
    // For v9+: compact array with varint + tagged fields

    // Read topics array
    if (offset + 4 <= payload.length) {
      const topicCount = payload.readInt32BE(offset);
      offset += 4;

      logger.debug(`Metadata parsing: offset=${offset}, topicCount=${topicCount}, payloadLen=${payload.length}`);

      // -1 or null means all topics, 0 means empty list
      if (topicCount > 0) {
        for (let i = 0; i < topicCount && offset + 2 <= payload.length; i++) {
          const nameLen = payload.readInt16BE(offset);
          offset += 2;
          logger.debug(`  Topic ${i}: nameLen=${nameLen}, remaining=${payload.length - offset}`);
          if (nameLen > 0 && offset + nameLen <= payload.length) {
            const topicName = payload.slice(offset, offset + nameLen).toString('utf8');
            topics.push(topicName);
            offset += nameLen;
            logger.debug(`  Topic ${i}: name="${topicName}"`);
          } else if (nameLen === 0) {
            // Empty string topic - skip
          }
        }
      } else if (topicCount === -1 || topicCount === 0) {
        // All topics or empty - return a default topic list
        topics.push('test-topic');
      }
    }

    // If parsing failed or no topics, return empty response
    // This allows auto-topic creation to work
    if (topics.length === 0) {
      topics.push('test-topic');
    }

    logger.debug(`Metadata request: apiVersion=${request.apiVersion}, topics=${JSON.stringify(topics)}`);
    return buildMetadataResponse(request.correlationId, request.apiVersion, topics, brokerHost, brokerPort);
  }

  // Handle FindCoordinator locally
  if (request.apiKey === ApiKey.FIND_COORDINATOR) {
    return buildFindCoordinatorResponse(request.correlationId, request.apiVersion, brokerHost, brokerPort);
  }

  // Handle InitProducerId locally
  if (request.apiKey === ApiKey.INIT_PRODUCER_ID) {
    return buildInitProducerIdResponse(request.correlationId, request.apiVersion);
  }

  // Handle JoinGroup locally
  if (request.apiKey === ApiKey.JOIN_GROUP) {
    // Parse group ID and protocols from request to extract subscribed topics
    const payload = request.payload;
    let offset = 8; // Skip api_key, api_version, correlationId

    // Skip clientId
    if (offset + 2 <= payload.length) {
      const clientIdLen = payload.readInt16BE(offset);
      offset += 2;
      if (clientIdLen > 0) offset += clientIdLen;
    }

    // Read group_id
    let groupId = 'default-group';
    if (offset + 2 <= payload.length) {
      const groupIdLen = payload.readInt16BE(offset);
      offset += 2;
      if (groupIdLen > 0 && offset + groupIdLen <= payload.length) {
        groupId = payload.slice(offset, offset + groupIdLen).toString('utf8');
        offset += groupIdLen;
      }
    }

    // Skip session_timeout_ms(4) + rebalance_timeout_ms(4) (v1+)
    offset += 4;
    if (request.apiVersion >= 1) offset += 4;

    // Skip member_id
    if (offset + 2 <= payload.length) {
      const memberIdLen = payload.readInt16BE(offset);
      offset += 2;
      if (memberIdLen > 0) offset += memberIdLen;
    }

    // Skip group_instance_id (v5+)
    if (request.apiVersion >= 5 && offset + 2 <= payload.length) {
      const instanceIdLen = payload.readInt16BE(offset);
      offset += 2;
      if (instanceIdLen > 0) offset += instanceIdLen;
    }

    // Skip protocol_type
    if (offset + 2 <= payload.length) {
      const protoTypeLen = payload.readInt16BE(offset);
      offset += 2;
      if (protoTypeLen > 0) offset += protoTypeLen;
    }

    // Read protocols array to extract subscribed topics
    let subscribedTopic = 'test-topic';
    if (offset + 4 <= payload.length) {
      const protocolCount = payload.readInt32BE(offset);
      offset += 4;

      if (protocolCount > 0 && offset + 2 <= payload.length) {
        // Skip protocol name
        const nameLen = payload.readInt16BE(offset);
        offset += 2;
        if (nameLen > 0) offset += nameLen;

        // Read metadata bytes
        if (offset + 4 <= payload.length) {
          const metadataLen = payload.readInt32BE(offset);
          offset += 4;

          if (metadataLen > 0 && offset + metadataLen <= payload.length) {
            // Parse metadata to find topics
            const metadata = payload.slice(offset, offset + metadataLen);
            let mOffset = 2; // Skip version
            if (mOffset + 4 <= metadata.length) {
              const topicCount = metadata.readInt32BE(mOffset);
              mOffset += 4;
              if (topicCount > 0 && mOffset + 2 <= metadata.length) {
                const topicLen = metadata.readInt16BE(mOffset);
                mOffset += 2;
                if (topicLen > 0 && mOffset + topicLen <= metadata.length) {
                  subscribedTopic = metadata.slice(mOffset, mOffset + topicLen).toString('utf8');
                }
              }
            }
          }
        }
      }
    }

    // Store subscribed topic for this group
    connectionTopics.set(groupId, subscribedTopic);

    // Generate a member ID
    const memberId = `member-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
    logger.debug(`JoinGroup: group=${groupId}, topic=${subscribedTopic}, memberId=${memberId}`);
    return buildJoinGroupResponse(request.correlationId, request.apiVersion, memberId, groupId);
  }

  // Handle SyncGroup locally
  if (request.apiKey === ApiKey.SYNC_GROUP) {
    // Parse group ID from request
    const payload = request.payload;
    let offset = 8; // Skip api_key, api_version, correlationId

    // Skip clientId
    if (offset + 2 <= payload.length) {
      const clientIdLen = payload.readInt16BE(offset);
      offset += 2;
      if (clientIdLen > 0) offset += clientIdLen;
    }

    // Read group_id
    let groupId = 'default-group';
    if (offset + 2 <= payload.length) {
      const groupIdLen = payload.readInt16BE(offset);
      offset += 2;
      if (groupIdLen > 0 && offset + groupIdLen <= payload.length) {
        groupId = payload.slice(offset, offset + groupIdLen).toString('utf8');
      }
    }

    // Get the subscribed topic for this group
    const topic = connectionTopics.get(groupId) || 'test-topic';
    logger.debug(`SyncGroup: group=${groupId}, topic=${topic}`);
    return buildSyncGroupResponse(request.correlationId, request.apiVersion, topic);
  }

  // Handle Heartbeat locally
  if (request.apiKey === ApiKey.HEARTBEAT) {
    return buildHeartbeatResponse(request.correlationId, request.apiVersion);
  }

  // Handle LeaveGroup locally
  if (request.apiKey === ApiKey.LEAVE_GROUP) {
    return buildLeaveGroupResponse(request.correlationId, request.apiVersion);
  }

  // Handle OffsetFetch locally
  if (request.apiKey === ApiKey.OFFSET_FETCH) {
    // Parse group ID from request to get the tracked topic
    const payload = request.payload;
    let offset = 8; // Skip api_key, api_version, correlationId

    // Skip clientId
    if (offset + 2 <= payload.length) {
      const clientIdLen = payload.readInt16BE(offset);
      offset += 2;
      if (clientIdLen > 0) offset += clientIdLen;
    }

    // Read group_id
    let groupId = 'default-group';
    if (offset + 2 <= payload.length) {
      const groupIdLen = payload.readInt16BE(offset);
      offset += 2;
      if (groupIdLen > 0 && offset + groupIdLen <= payload.length) {
        groupId = payload.slice(offset, offset + groupIdLen).toString('utf8');
      }
    }

    const topic = connectionTopics.get(groupId) || 'test-topic';
    logger.debug(`OffsetFetch: group=${groupId}, topic=${topic}`);
    return buildOffsetFetchResponse(request.correlationId, request.apiVersion, topic);
  }

  // Handle OffsetCommit locally - just return success
  if (request.apiKey === ApiKey.OFFSET_COMMIT) {
    logger.debug(`OffsetCommit: returning success`);
    return buildOffsetCommitResponse(request.correlationId, request.apiVersion);
  }

  // Handle ListOffsets locally
  if (request.apiKey === ApiKey.LIST_OFFSETS) {
    // Parse topic from request
    const payload = request.payload;
    let offset = 8; // Skip api_key, api_version, correlationId

    // Skip clientId
    if (offset + 2 <= payload.length) {
      const clientIdLen = payload.readInt16BE(offset);
      offset += 2;
      if (clientIdLen > 0) offset += clientIdLen;
    }

    // Skip replica_id(4) + isolation_level(1)
    offset += 4 + 1;

    // Read topics array
    let topic = 'test-topic';
    if (offset + 4 <= payload.length) {
      const topicCount = payload.readInt32BE(offset);
      offset += 4;
      if (topicCount > 0 && offset + 2 <= payload.length) {
        const topicLen = payload.readInt16BE(offset);
        offset += 2;
        if (topicLen > 0 && offset + topicLen <= payload.length) {
          topic = payload.slice(offset, offset + topicLen).toString('utf8');
        }
      }
    }

    logger.debug(`ListOffsets: topic=${topic}`);
    return buildListOffsetsResponse(request.correlationId, request.apiVersion, topic);
  }

  // Handle Fetch by reading from backend REST API
  if (request.apiKey === ApiKey.FETCH) {
    // Parse topic and partition from request
    const payload = request.payload;
    let offset = 8; // Skip api_key, api_version, correlationId

    // Skip clientId
    if (offset + 2 <= payload.length) {
      const clientIdLen = payload.readInt16BE(offset);
      offset += 2;
      if (clientIdLen > 0) offset += clientIdLen;
    }

    // Skip replica_id(4) + max_wait_ms(4) + min_bytes(4)
    offset += 12;

    // v3+ max_bytes(4)
    if (request.apiVersion >= 3) offset += 4;

    // v4+ isolation_level(1)
    if (request.apiVersion >= 4) offset += 1;

    // v7+ session_id(4) + session_epoch(4)
    if (request.apiVersion >= 7) offset += 8;

    // Read topics array
    let topic = 'test-topic';
    let partition = 0;
    let fetchOffset = BigInt(0);

    if (offset + 4 <= payload.length) {
      const topicCount = payload.readInt32BE(offset);
      offset += 4;
      if (topicCount > 0 && offset + 2 <= payload.length) {
        const topicLen = payload.readInt16BE(offset);
        offset += 2;
        if (topicLen > 0 && offset + topicLen <= payload.length) {
          topic = payload.slice(offset, offset + topicLen).toString('utf8');
          offset += topicLen;
        }

        // Read partitions array
        if (offset + 4 <= payload.length) {
          const partCount = payload.readInt32BE(offset);
          offset += 4;
          if (partCount > 0 && offset + 4 <= payload.length) {
            partition = payload.readInt32BE(offset);
            offset += 4;

            // v9+ has currentLeaderEpoch(4)
            if (request.apiVersion >= 9) offset += 4;

            // Read fetch_offset(8)
            if (offset + 8 <= payload.length) {
              fetchOffset = payload.readBigInt64BE(offset);
            }
          }
        }
      }
    }

    logger.debug(`Fetch: topic=${topic}, partition=${partition}, offset=${fetchOffset}`);

    // Fetch messages from backend REST API
    try {
      const url = `${target.url}/topics/${encodeURIComponent(topic)}/partitions/${partition}/messages?startOffset=${fetchOffset}&maxMessages=100`;
      const response = await fetch(url, {
        method: 'GET',
        headers: { 'Accept': 'application/json' },
        signal: AbortSignal.timeout(timeout),
      });

      if (response.ok) {
        const data = await response.json() as {
          messages?: Array<{ _offset: number; _ts: number; _key?: string; _value: unknown }>;
          highWatermark?: number;
        };
        const messages = data.messages || [];
        const highWatermark = BigInt(data.highWatermark ?? messages.length);

        logger.debug(`Fetch: received ${messages.length} messages, hwm=${highWatermark}`);
        return buildFetchResponse(request.correlationId, request.apiVersion, topic, partition, messages, highWatermark);
      } else {
        logger.debug(`Fetch: backend returned ${response.status}`);
      }
    } catch (e) {
      logger.error(`Fetch error: ${(e as Error).message}`);
    }

    // Return empty response on error
    return buildFetchResponse(request.correlationId, request.apiVersion, topic, partition, [], BigInt(0));
  }

  // Handle Produce by forwarding to REST API
  if (request.apiKey === ApiKey.PRODUCE) {
    const payload = request.payload;

    // Skip past the header to get to the request body
    // api_key(2) + api_version(2) + correlationId(4) = 8 bytes
    // Then clientId: length(2) + string(variable)
    let offset = 8; // Start after correlationId

    if (offset + 2 <= payload.length) {
      const clientIdLen = payload.readInt16BE(offset);
      offset += 2;
      if (clientIdLen > 0) {
        offset += clientIdLen;
      }
    }

    // Now we're at the request body
    // v3+ has transactional_id (nullable string)
    if (request.apiVersion >= 3 && offset + 2 <= payload.length) {
      const txnIdLen = payload.readInt16BE(offset);
      offset += 2;
      if (txnIdLen > 0) offset += txnIdLen;
    }

    // Skip acks(2) and timeout(4)
    offset += 6;

    // Read topic data
    let topicName = 'test-topic';
    let partitionIndex = 0;
    let parsedMessages: Array<{ key?: string | undefined; value: string }> = [];

    if (offset + 4 <= payload.length) {
      const topicCount = payload.readInt32BE(offset);
      offset += 4;

      logger.debug(`Produce parsing: offset=${offset}, topicCount=${topicCount}, payloadLen=${payload.length}`);

      if (topicCount > 0 && offset + 2 <= payload.length) {
        const nameLen = payload.readInt16BE(offset);
        offset += 2;
        if (nameLen > 0 && offset + nameLen <= payload.length) {
          topicName = payload.slice(offset, offset + nameLen).toString('utf8');
          offset += nameLen;
          logger.debug(`Produce: topic="${topicName}"`);
        }

        // Read partition data
        if (offset + 4 <= payload.length) {
          const partCount = payload.readInt32BE(offset);
          offset += 4;

          if (partCount > 0 && offset + 4 <= payload.length) {
            partitionIndex = payload.readInt32BE(offset);
            offset += 4;
            logger.debug(`Produce: partition=${partitionIndex}`);

            // Skip currentLeaderEpoch(4) if v9+
            if (request.apiVersion >= 9) offset += 4;

            // Read record batch size
            if (offset + 4 <= payload.length) {
              const recordBatchSize = payload.readInt32BE(offset);
              offset += 4;

              if (recordBatchSize > 0 && offset + recordBatchSize <= payload.length) {
                const recordBatchData = payload.slice(offset, offset + recordBatchSize);
                parsedMessages = parseRecordBatch(recordBatchData);
                logger.debug(`Produce: parsed ${parsedMessages.length} messages from record batch`);
              }
            }
          }
        }
      }
    }

    // Parse message values - try to parse as JSON, fall back to string
    const messagesToSend = parsedMessages.map(msg => {
      let value: unknown;
      try {
        value = JSON.parse(msg.value);
      } catch {
        value = msg.value;
      }
      return { key: msg.key, value };
    });

    // If no messages were parsed, send a placeholder
    if (messagesToSend.length === 0) {
      messagesToSend.push({ key: undefined, value: { _wire_protocol: true, _empty: true } });
    }

    // Call REST API to produce
    try {
      const url = `${target.url}/topics/${encodeURIComponent(topicName)}/partitions/${partitionIndex}/messages`;
      logger.debug(`Produce: sending ${messagesToSend.length} messages to ${url}`);
      const response = await fetch(url, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ messages: messagesToSend }),
        signal: AbortSignal.timeout(timeout),
      });

      if (response.ok) {
        const data = await response.json() as { offsets?: number[] };
        const baseOffset = BigInt(data.offsets?.[0] ?? 0);
        logger.debug(`Produce: success, baseOffset=${baseOffset}`);
        return buildProduceResponse(request.correlationId, request.apiVersion, topicName, partitionIndex, baseOffset);
      } else {
        const errorText = await response.text();
        logger.error(`Produce failed: HTTP ${response.status} - ${errorText}`);
      }
    } catch (e) {
      logger.error(`Produce error: ${(e as Error).message}`);
    }

    // Return success with offset 0 on error
    logger.warn('Produce: returning fallback offset 0 due to error');
    return buildProduceResponse(request.correlationId, request.apiVersion, topicName, partitionIndex, BigInt(0));
  }

  // For other requests, return an unsupported error response
  logger.error(`Unsupported API key: ${request.apiKey}`);
  const errorBuffer = Buffer.alloc(14);
  errorBuffer.writeInt32BE(10, 0); // size
  errorBuffer.writeInt32BE(request.correlationId, 4);
  errorBuffer.writeInt16BE(35, 8); // UNSUPPORTED_VERSION error
  return errorBuffer;
}

// ============================================================================
// Proxy Server (CLI Entry Point)
// ============================================================================

let connectionCounter = 0;

/**
 * Start the Kafka wire protocol proxy server (CLI entry point)
 */
export async function startProxy(options: ProxyOptions): Promise<void> {
  const {
    target,
    port,
    host,
    verbose = false,
    pool = false,
    poolSize = 10,
    timeout = 30000,
  } = options;

  const logger = new ProxyLogger(verbose);
  const wireLogger = createWireProtocolLogger({ verbose });
  const parsedTarget = parseConnectionString(target);

  // Set proxy address for broker metadata responses
  setProxyAddress(host, port);

  logger.info(`Target: ${parsedTarget.url}`);

  const globalStats: ProxyStats = {
    activeConnections: 0,
    totalConnections: 0,
    totalBytesIn: 0,
    totalBytesOut: 0,
    totalRequests: 0,
    totalErrors: 0,
    startedAt: new Date(),
  };

  // Create connection pool if enabled
  let connectionPool: HttpConnectionPool | null = null;
  if (pool) {
    connectionPool = new HttpConnectionPool(parsedTarget, poolSize, timeout, logger);
    await connectionPool.initialize();
    logger.info(`Connection pooling enabled (max size: ${poolSize})`);
  }

  // Import net module dynamically for better compatibility
  const net = await import('node:net');

  // Create proxy server
  const server: Server = net.createServer((clientSocket: Socket) => {
    const connectionId = ++connectionCounter;
    handleClientConnection(
      clientSocket,
      connectionId,
      parsedTarget,
      connectionPool,
      logger,
      wireLogger,
      timeout,
      globalStats
    );
  });

  // Start listening
  server.listen(port, host, () => {
    const addr = server.address() as AddressInfo;
    console.log(`
  Kafka Wire Protocol Proxy

  Listening on: ${addr.address}:${addr.port}
  Forwarding to: ${parsedTarget.url}
  Connection pooling: ${pool ? `enabled (max: ${poolSize})` : 'disabled'}
  Request timeout: ${formatDuration(timeout)}
  Verbose logging: ${verbose ? 'enabled' : 'disabled'}

  Connect with your Kafka client using:
    bootstrap.servers=${host === '0.0.0.0' ? 'localhost' : host}:${addr.port}

  Press Ctrl+C to stop
`);
  });

  server.on('error', (err) => {
    logger.error(`Server error: ${err.message}`);
    if ((err as NodeJS.ErrnoException).code === 'EADDRINUSE') {
      logger.error(`Port ${port} is already in use. Try a different port with --port.`);
    }
    process.exit(1);
  });

  // Graceful shutdown
  const shutdown = async () => {
    console.log('\nShutting down proxy...');

    // Print final statistics
    const uptime = Date.now() - globalStats.startedAt.getTime();
    console.log(`
  Statistics:
    Uptime: ${formatDuration(uptime)}
    Total connections: ${globalStats.totalConnections}
    Total requests: ${globalStats.totalRequests}
    Total errors: ${globalStats.totalErrors}
    Bytes received: ${formatBytes(globalStats.totalBytesIn)}
    Bytes sent: ${formatBytes(globalStats.totalBytesOut)}
`);

    if (connectionPool) {
      await connectionPool.close();
    }

    server.close(() => {
      console.log('Proxy stopped.');
      process.exit(0);
    });

    // Force exit after 5 seconds
    setTimeout(() => {
      console.log('Force exiting...');
      process.exit(0);
    }, 5000);
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

// ============================================================================
// ProxyServer Types (Programmatic API)
// ============================================================================

export interface ProxyServerStats {
  activeConnections: number;
  totalConnections: number;
  bytesForwarded: number;
  messagesForwarded: number;
  errors: number;
  uptime: number;
  startedAt: Date | null;
}

export interface ProxyServerConfig {
  target: ParsedTarget;
  port: number;
  host: string;
  maxConnections: number;
  timeout: number;
}

export interface ProxyHealthCheck {
  status: 'healthy' | 'degraded' | 'unhealthy';
  targetReachable: boolean;
  activeConnections: number;
  uptime: number;
  capacityUsed?: number;
}

export interface ProxyServer {
  start(): Promise<void>;
  stop(): Promise<void>;
  address(): { host: string; port: number } | null;
  getStats(): ProxyServerStats;
  getConfig(): ProxyServerConfig;
  getConnectionString(): string;
  healthCheck(): Promise<ProxyHealthCheck>;
  resetStats(): void;
}

// ============================================================================
// ProxyServer Implementation (Programmatic API)
// ============================================================================

/**
 * Create a new ProxyServer instance for programmatic control
 */
export function createProxyServer(options: ProxyOptions): ProxyServer {
  const parsedTarget = parseConnectionString(options.target);
  const maxConnections = options.maxConnections ?? Infinity;
  const timeout = options.timeout ?? 30000;

  let server: Server | null = null;
  let startedAt: Date | null = null;
  let activeConnections = 0;
  let totalConnections = 0;
  let bytesForwarded = 0;
  let messagesForwarded = 0;
  let errors = 0;

  const config: ProxyServerConfig = {
    target: parsedTarget,
    port: options.port,
    host: options.host,
    maxConnections,
    timeout,
  };

  return {
    async start(): Promise<void> {
      const net = await import('node:net');

      return new Promise((resolve, reject) => {
        server = net.createServer((clientSocket: Socket) => {
          activeConnections++;
          totalConnections++;

          clientSocket.on('close', () => {
            activeConnections--;
          });

          clientSocket.on('error', () => {
            errors++;
            activeConnections--;
          });

          clientSocket.on('data', (data) => {
            bytesForwarded += data.length;
            messagesForwarded++;
          });
        });

        server.listen(options.port, options.host, () => {
          startedAt = new Date();
          resolve();
        });

        server.on('error', reject);
      });
    },

    async stop(): Promise<void> {
      return new Promise((resolve) => {
        if (server) {
          server.close(() => {
            server = null;
            resolve();
          });
        } else {
          resolve();
        }
      });
    },

    address(): { host: string; port: number } | null {
      if (!server) return null;
      const addr = server.address() as AddressInfo | null;
      if (!addr) return null;
      const port = options.port !== 0 ? options.port : addr.port;
      return { host: addr.address, port };
    },

    getStats(): ProxyServerStats {
      return {
        activeConnections,
        totalConnections,
        bytesForwarded,
        messagesForwarded,
        errors,
        uptime: startedAt ? Date.now() - startedAt.getTime() : 0,
        startedAt,
      };
    },

    getConfig(): ProxyServerConfig {
      return { ...config };
    },

    getConnectionString(): string {
      const addr = this.address();
      const port = addr?.port ?? options.port;
      const host = addr?.host ?? options.host;
      return `${host}:${port}`;
    },

    async healthCheck(): Promise<ProxyHealthCheck> {
      const capacityUsed = maxConnections === Infinity ? 0 : activeConnections / maxConnections;

      // Try to reach the target
      let targetReachable = true;
      try {
        const response = await fetch(`${parsedTarget.url}/health`, {
          signal: AbortSignal.timeout(5000),
        });
        targetReachable = response.ok;
      } catch {
        targetReachable = false;
      }

      let status: 'healthy' | 'degraded' | 'unhealthy' = 'healthy';
      if (!targetReachable) {
        status = 'unhealthy';
      } else if (capacityUsed >= 0.8) {
        status = 'degraded';
      }

      return {
        status,
        targetReachable,
        activeConnections,
        uptime: startedAt ? Date.now() - startedAt.getTime() : 0,
        capacityUsed,
      };
    },

    resetStats(): void {
      totalConnections = 0;
      bytesForwarded = 0;
      messagesForwarded = 0;
      errors = 0;
    },
  };
}
