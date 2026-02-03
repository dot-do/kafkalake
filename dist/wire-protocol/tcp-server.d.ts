/**
 * Kafka Wire Protocol TCP Server
 *
 * Implements a TCP server that accepts Kafka wire protocol connections
 * and routes them to the KafkaLake storage layer.
 *
 * Features:
 * - Per-connection state management with SocketStateManager
 * - Buffer management for streaming message extraction
 * - Backpressure handling with high/low water marks
 * - Configurable timeout management
 * - Connection statistics tracking
 * - Graceful shutdown with drain support
 * - TLS/SSL support
 *
 * Kafka Wire Protocol Message Format:
 * - 4-byte big-endian length prefix (excluding the length field itself)
 * - Followed by the message payload
 *
 * Usage:
 *   import { createServer } from '@dotdo/kafkalake/wire-protocol';
 *   const server = createServer({ port: 9092 });
 *   await server.start();
 */
import type { Socket } from 'node:net';
import type { TLSSocket } from 'node:tls';
/**
 * TLS configuration options for secure connections
 */
export interface TlsOptions {
    /** Enable TLS (default: false) */
    enabled: boolean;
    /** Path to certificate file or certificate content */
    cert?: string;
    /** Path to private key file or key content */
    key?: string;
    /** Path to CA certificate file or CA content */
    ca?: string;
    /** Passphrase for the private key */
    passphrase?: string;
    /** Require client certificates (mTLS) */
    requestCert?: boolean;
    /** Reject unauthorized certificates */
    rejectUnauthorized?: boolean;
}
/**
 * Backpressure handling configuration
 */
export interface BackpressureConfig {
    /** High water mark - pause reading when buffer exceeds this (default: 16KB) */
    highWaterMark?: number;
    /** Low water mark - resume reading when buffer drops below this (default: 8KB) */
    lowWaterMark?: number;
    /** Maximum time to wait for drain in ms (default: 30000) */
    drainTimeout?: number;
}
/**
 * Buffer pool configuration for memory efficiency
 */
export interface BufferPoolConfig {
    /** Initial buffer size (default: 4KB) */
    initialSize?: number;
    /** Maximum buffer size before allocation (default: 1MB) */
    maxSize?: number;
    /** Number of buffers to pre-allocate (default: 10) */
    poolSize?: number;
}
/**
 * Graceful shutdown configuration
 */
export interface ShutdownConfig {
    /** Maximum time to wait for connections to drain in ms (default: 30000) */
    drainTimeout?: number;
    /** Send goaway/closing notice to clients */
    notifyClients?: boolean;
    /** Force close after drain timeout */
    forceClose?: boolean;
}
/**
 * Connection statistics for monitoring
 */
export interface ConnectionStats {
    /** Connection identifier */
    id: number;
    /** Bytes received from client */
    bytesIn: number;
    /** Bytes sent to client */
    bytesOut: number;
    /** Number of complete messages processed */
    messageCount: number;
    /** Connection start timestamp */
    connectedAt: number;
    /** Duration in milliseconds */
    durationMs: number;
    /** Remote client address */
    remoteAddress?: string;
    /** Remote client port */
    remotePort?: number;
}
/**
 * TCP server configuration options
 */
export interface TcpServerOptions {
    /** Port to listen on (default: 9092) */
    port?: number;
    /** Host to bind to (default: '127.0.0.1') */
    host?: string;
    /** Enable debug logging */
    debug?: boolean;
    /** Connection idle timeout in ms (default: 30000) */
    idleTimeout?: number;
    /** Maximum concurrent connections (default: 1000) */
    maxConnections?: number;
    /** TLS/SSL configuration */
    tls?: TlsOptions;
    /** Backpressure handling configuration */
    backpressure?: BackpressureConfig;
    /** Buffer pool configuration */
    bufferPool?: BufferPoolConfig;
    /** Graceful shutdown configuration */
    shutdown?: ShutdownConfig;
    /** Message handler callback */
    onMessage?: MessageHandler;
}
/**
 * Message handler function type
 * Called when a complete Kafka protocol message is received
 */
export type MessageHandler = (message: Uint8Array, connectionId: number, respond: (response: Uint8Array) => Promise<boolean>) => Promise<void>;
/**
 * Buffer pool statistics
 */
export interface BufferPoolStats {
    /** Number of buffers currently in pool */
    available: number;
    /** Total buffers created */
    totalCreated: number;
    /** Number of times a buffer was acquired */
    acquireCount: number;
    /** Number of times a buffer was released back */
    releaseCount: number;
    /** Current total memory allocated */
    totalMemory: number;
}
/**
 * TCP server interface
 */
export interface TcpServer {
    /** Start the server */
    start(): Promise<void>;
    /** Stop the server gracefully */
    stop(): Promise<void>;
    /** Get the server address */
    address(): {
        port: number;
        host: string;
    } | null;
    /** Check if TLS is enabled */
    isTlsEnabled(): boolean;
    /** Get buffer pool stats */
    getBufferPoolStats(): BufferPoolStats | null;
    /** Get connection count */
    getConnectionCount(): number;
    /** Get statistics for all active connections */
    getConnectionStats(): ConnectionStats[];
    /** Get statistics for a specific connection */
    getConnectionStatsById(connectionId: number): ConnectionStats | null;
}
/**
 * Buffer pool for efficient memory allocation
 * Reduces GC pressure by reusing buffers across connections
 */
declare class BufferPool {
    private readonly pool;
    private readonly initialSize;
    private readonly maxSize;
    private readonly poolSize;
    private stats;
    constructor(config?: BufferPoolConfig);
    private preallocate;
    /**
     * Acquire a buffer from the pool
     */
    acquire(minSize?: number): Uint8Array;
    /**
     * Release a buffer back to the pool
     */
    release(buffer: Uint8Array): void;
    /**
     * Get pool statistics
     */
    getStats(): BufferPoolStats;
    /**
     * Clear the pool
     */
    clear(): void;
}
/**
 * Manages state for a single socket connection
 * Handles buffering, backpressure, and Kafka message framing
 *
 * Kafka Wire Protocol uses a 4-byte big-endian length prefix:
 * - Bytes 0-3: Message length (excluding these 4 bytes)
 * - Bytes 4+: Message payload
 */
export declare class SocketStateManager {
    readonly connectionId: number;
    private buffer;
    private bufferOffset;
    private isPaused;
    private pendingWrites;
    private _bytesIn;
    private _bytesOut;
    private _messageCount;
    private readonly _connectedAt;
    private readonly socket;
    private readonly bufferPool;
    private readonly backpressureConfig;
    private readonly debug;
    constructor(connectionId: number, socket: Socket | TLSSocket, bufferPool: BufferPool, backpressureConfig?: BackpressureConfig, debug?: boolean);
    /**
     * Get connection statistics
     */
    getStats(): ConnectionStats;
    /**
     * Append incoming data to the buffer with backpressure handling
     */
    appendData(data: Buffer): void;
    /**
     * Check and apply backpressure if needed
     */
    private checkBackpressure;
    /**
     * Resume reading if buffer is below low water mark
     */
    private checkResume;
    /**
     * Check if a complete Kafka message is available
     *
     * Kafka wire protocol uses a 4-byte big-endian length prefix
     * that specifies the length of the message AFTER the length field
     */
    hasCompleteMessage(): boolean;
    /**
     * Extract a complete Kafka message from the buffer
     *
     * Returns the full message including the 4-byte length prefix
     */
    extractMessage(): Uint8Array | null;
    /**
     * Get current buffer content
     */
    getBuffer(): Uint8Array;
    /**
     * Get current buffer offset (amount of data in buffer)
     */
    getBufferOffset(): number;
    /**
     * Write data with backpressure awareness
     */
    write(data: Uint8Array): Promise<boolean>;
    /**
     * Wait for all pending writes to complete
     */
    drain(): Promise<void>;
    /**
     * Check if there are pending writes
     */
    hasPendingWrites(): boolean;
    /**
     * Check if reading is paused due to backpressure
     */
    isReadPaused(): boolean;
    /**
     * Clean up resources
     */
    cleanup(): void;
}
/**
 * Create a Kafka wire protocol TCP server
 * Supports TLS, backpressure handling, buffer pooling, and graceful shutdown
 */
export declare function createServer(options?: TcpServerOptions): TcpServer;
/**
 * Start the server from command line
 */
export declare function main(): Promise<void>;
export {};
//# sourceMappingURL=tcp-server.d.ts.map