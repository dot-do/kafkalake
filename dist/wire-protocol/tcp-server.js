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
/**
 * Buffer pool for efficient memory allocation
 * Reduces GC pressure by reusing buffers across connections
 */
class BufferPool {
    pool = [];
    initialSize;
    maxSize;
    poolSize;
    stats = {
        available: 0,
        totalCreated: 0,
        acquireCount: 0,
        releaseCount: 0,
        totalMemory: 0,
    };
    constructor(config = {}) {
        this.initialSize = config.initialSize ?? 4096; // 4KB
        this.maxSize = config.maxSize ?? 1048576; // 1MB
        this.poolSize = config.poolSize ?? 10;
        // Pre-allocate buffers
        this.preallocate();
    }
    preallocate() {
        for (let i = 0; i < this.poolSize; i++) {
            const buffer = new Uint8Array(this.initialSize);
            this.pool.push({
                buffer,
                size: this.initialSize,
                inUse: false,
            });
            this.stats.totalCreated++;
            this.stats.totalMemory += this.initialSize;
        }
        this.stats.available = this.pool.length;
    }
    /**
     * Acquire a buffer from the pool
     */
    acquire(minSize = 0) {
        this.stats.acquireCount++;
        // Find a suitable buffer in the pool
        for (const pooled of this.pool) {
            if (!pooled.inUse && pooled.size >= minSize) {
                pooled.inUse = true;
                this.stats.available--;
                return pooled.buffer;
            }
        }
        // No suitable buffer available, create a new one
        const size = Math.max(this.initialSize, minSize);
        if (size <= this.maxSize) {
            const buffer = new Uint8Array(size);
            const pooled = {
                buffer,
                size,
                inUse: true,
            };
            this.pool.push(pooled);
            this.stats.totalCreated++;
            this.stats.totalMemory += size;
            return buffer;
        }
        // Requested size exceeds max, allocate without pooling
        return new Uint8Array(size);
    }
    /**
     * Release a buffer back to the pool
     */
    release(buffer) {
        this.stats.releaseCount++;
        for (const pooled of this.pool) {
            if (pooled.buffer === buffer) {
                pooled.inUse = false;
                this.stats.available++;
                // Clear buffer for security
                buffer.fill(0);
                return;
            }
        }
        // Buffer not from pool, let GC handle it
    }
    /**
     * Get pool statistics
     */
    getStats() {
        return { ...this.stats };
    }
    /**
     * Clear the pool
     */
    clear() {
        this.pool.length = 0;
        this.stats = {
            available: 0,
            totalCreated: 0,
            acquireCount: 0,
            releaseCount: 0,
            totalMemory: 0,
        };
    }
}
// ============================================================================
// Socket State Manager
// ============================================================================
/**
 * Manages state for a single socket connection
 * Handles buffering, backpressure, and Kafka message framing
 *
 * Kafka Wire Protocol uses a 4-byte big-endian length prefix:
 * - Bytes 0-3: Message length (excluding these 4 bytes)
 * - Bytes 4+: Message payload
 */
export class SocketStateManager {
    connectionId;
    buffer;
    bufferOffset = 0;
    isPaused = false;
    pendingWrites = 0;
    // Connection statistics
    _bytesIn = 0;
    _bytesOut = 0;
    _messageCount = 0;
    _connectedAt;
    socket;
    bufferPool;
    backpressureConfig;
    debug;
    constructor(connectionId, socket, bufferPool, backpressureConfig = {}, debug = false) {
        this.connectionId = connectionId;
        this.socket = socket;
        this.bufferPool = bufferPool;
        this.debug = debug;
        this._connectedAt = Date.now();
        this.backpressureConfig = {
            highWaterMark: backpressureConfig.highWaterMark ?? 16384, // 16KB
            lowWaterMark: backpressureConfig.lowWaterMark ?? 8192, // 8KB
            drainTimeout: backpressureConfig.drainTimeout ?? 30000,
        };
        // Initialize buffer from pool
        this.buffer = bufferPool.acquire(4096);
    }
    /**
     * Get connection statistics
     */
    getStats() {
        return {
            id: this.connectionId,
            bytesIn: this._bytesIn,
            bytesOut: this._bytesOut,
            messageCount: this._messageCount,
            connectedAt: this._connectedAt,
            durationMs: Date.now() - this._connectedAt,
            remoteAddress: this.socket.remoteAddress,
            remotePort: this.socket.remotePort,
        };
    }
    /**
     * Append incoming data to the buffer with backpressure handling
     */
    appendData(data) {
        this._bytesIn += data.length;
        const requiredSize = this.bufferOffset + data.length;
        // Grow buffer if needed
        if (requiredSize > this.buffer.length) {
            const newSize = Math.max(this.buffer.length * 2, requiredSize);
            const newBuffer = this.bufferPool.acquire(newSize);
            newBuffer.set(this.buffer.subarray(0, this.bufferOffset));
            this.bufferPool.release(this.buffer);
            this.buffer = newBuffer;
        }
        // Copy data to buffer
        this.buffer.set(new Uint8Array(data), this.bufferOffset);
        this.bufferOffset += data.length;
        // Check backpressure
        this.checkBackpressure();
    }
    /**
     * Check and apply backpressure if needed
     */
    checkBackpressure() {
        if (this.bufferOffset >= this.backpressureConfig.highWaterMark && !this.isPaused) {
            this.isPaused = true;
            this.socket.pause();
            if (this.debug) {
                console.log(`[${this.connectionId}] Backpressure: paused reading (buffer: ${this.bufferOffset} bytes)`);
            }
        }
    }
    /**
     * Resume reading if buffer is below low water mark
     */
    checkResume() {
        if (this.bufferOffset <= this.backpressureConfig.lowWaterMark && this.isPaused) {
            this.isPaused = false;
            this.socket.resume();
            if (this.debug) {
                console.log(`[${this.connectionId}] Backpressure: resumed reading (buffer: ${this.bufferOffset} bytes)`);
            }
        }
    }
    /**
     * Check if a complete Kafka message is available
     *
     * Kafka wire protocol uses a 4-byte big-endian length prefix
     * that specifies the length of the message AFTER the length field
     */
    hasCompleteMessage() {
        // Need at least 4 bytes for the length prefix
        if (this.bufferOffset < 4) {
            return false;
        }
        // Read 4-byte big-endian length
        const view = new DataView(this.buffer.buffer, this.buffer.byteOffset);
        const messageLength = view.getInt32(0, false); // false = big-endian
        // Total message size = 4 bytes length + payload length
        const totalSize = 4 + messageLength;
        return this.bufferOffset >= totalSize;
    }
    /**
     * Extract a complete Kafka message from the buffer
     *
     * Returns the full message including the 4-byte length prefix
     */
    extractMessage() {
        // Need at least 4 bytes for the length prefix
        if (this.bufferOffset < 4) {
            return null;
        }
        // Read 4-byte big-endian length
        const view = new DataView(this.buffer.buffer, this.buffer.byteOffset);
        const messageLength = view.getInt32(0, false); // false = big-endian
        // Validate message length
        if (messageLength < 0) {
            if (this.debug) {
                console.error(`[${this.connectionId}] Invalid message length: ${messageLength}`);
            }
            return null;
        }
        // Total message size = 4 bytes length + payload length
        const totalSize = 4 + messageLength;
        if (this.bufferOffset < totalSize) {
            return null;
        }
        // Extract the complete message (including length prefix)
        const message = this.buffer.slice(0, totalSize);
        // Shift remaining data to the front
        if (this.bufferOffset > totalSize) {
            this.buffer.copyWithin(0, totalSize, this.bufferOffset);
        }
        this.bufferOffset -= totalSize;
        // Increment message count
        this._messageCount++;
        // Check if we can resume reading
        this.checkResume();
        return message;
    }
    /**
     * Get current buffer content
     */
    getBuffer() {
        return this.buffer.subarray(0, this.bufferOffset);
    }
    /**
     * Get current buffer offset (amount of data in buffer)
     */
    getBufferOffset() {
        return this.bufferOffset;
    }
    /**
     * Write data with backpressure awareness
     */
    async write(data) {
        if (!this.socket.writable) {
            return false;
        }
        this.pendingWrites++;
        this._bytesOut += data.length;
        return new Promise((resolve) => {
            const canContinue = this.socket.write(Buffer.from(data), (err) => {
                this.pendingWrites--;
                if (err) {
                    if (this.debug) {
                        console.error(`[${this.connectionId}] Write error:`, err);
                    }
                    resolve(false);
                }
                else {
                    resolve(true);
                }
            });
            // If socket buffer is full, wait for drain
            if (!canContinue) {
                this.socket.once('drain', () => {
                    if (this.debug) {
                        console.log(`[${this.connectionId}] Socket drained`);
                    }
                });
            }
        });
    }
    /**
     * Wait for all pending writes to complete
     */
    async drain() {
        const startTime = Date.now();
        while (this.pendingWrites > 0) {
            if (Date.now() - startTime > this.backpressureConfig.drainTimeout) {
                throw new Error(`Drain timeout after ${this.backpressureConfig.drainTimeout}ms`);
            }
            await new Promise((resolve) => setTimeout(resolve, 10));
        }
    }
    /**
     * Check if there are pending writes
     */
    hasPendingWrites() {
        return this.pendingWrites > 0;
    }
    /**
     * Check if reading is paused due to backpressure
     */
    isReadPaused() {
        return this.isPaused;
    }
    /**
     * Clean up resources
     */
    cleanup() {
        this.bufferPool.release(this.buffer);
        this.buffer = new Uint8Array(0);
        this.bufferOffset = 0;
    }
}
// ============================================================================
// Server Factory
// ============================================================================
/**
 * Create a Kafka wire protocol TCP server
 * Supports TLS, backpressure handling, buffer pooling, and graceful shutdown
 */
export function createServer(options = {}) {
    const port = options.port ?? 9092;
    const host = options.host ?? '127.0.0.1';
    const debug = options.debug ?? false;
    const idleTimeout = options.idleTimeout ?? 30000;
    const maxConnections = options.maxConnections ?? 1000;
    let server = null;
    let bufferPool = null;
    let isShuttingDown = false;
    let connectionIdCounter = 0;
    const socketStateManagers = new Map();
    const connectionSockets = new Map();
    const connectionTimeouts = new Map();
    // Configuration
    const tlsConfig = options.tls;
    const backpressureConfig = options.backpressure ?? {};
    const bufferPoolConfig = options.bufferPool ?? {};
    const shutdownConfig = {
        drainTimeout: options.shutdown?.drainTimeout ?? 30000,
        notifyClients: options.shutdown?.notifyClients ?? true,
        forceClose: options.shutdown?.forceClose ?? true,
    };
    const messageHandler = options.onMessage;
    /**
     * Reset idle timeout for a connection
     */
    function resetIdleTimeout(connectionId) {
        const existingTimeout = connectionTimeouts.get(connectionId);
        if (existingTimeout) {
            clearTimeout(existingTimeout);
        }
        const timeout = setTimeout(() => {
            if (debug) {
                console.log(`[${connectionId}] Connection idle timeout after ${idleTimeout}ms`);
            }
            closeConnection(connectionId, 'idle timeout');
        }, idleTimeout);
        connectionTimeouts.set(connectionId, timeout);
    }
    /**
     * Clear idle timeout for a connection
     */
    function clearIdleTimeout(connectionId) {
        const timeout = connectionTimeouts.get(connectionId);
        if (timeout) {
            clearTimeout(timeout);
            connectionTimeouts.delete(connectionId);
        }
    }
    /**
     * Close a connection and clean up resources
     */
    function closeConnection(connectionId, reason) {
        const socket = connectionSockets.get(connectionId);
        const stateManager = socketStateManagers.get(connectionId);
        if (debug) {
            console.log(`[${connectionId}] Closing connection: ${reason}`);
        }
        // Clear timeout
        clearIdleTimeout(connectionId);
        // Clean up state manager
        if (stateManager) {
            stateManager.cleanup();
            socketStateManagers.delete(connectionId);
        }
        // Close socket
        if (socket) {
            socket.destroy();
            connectionSockets.delete(connectionId);
        }
    }
    /**
     * Handle a new socket connection
     */
    function handleConnection(socket) {
        // Reject connections during shutdown
        if (isShuttingDown) {
            socket.end();
            return;
        }
        // Check connection limit
        if (connectionSockets.size >= maxConnections) {
            if (debug) {
                console.warn(`[Server] Rejecting connection - max connections (${maxConnections}) reached`);
            }
            socket.end();
            return;
        }
        const connectionId = ++connectionIdCounter;
        // Create socket state manager for this connection
        const stateManager = new SocketStateManager(connectionId, socket, bufferPool, backpressureConfig, debug);
        socketStateManagers.set(connectionId, stateManager);
        connectionSockets.set(connectionId, socket);
        // Set initial idle timeout
        resetIdleTimeout(connectionId);
        if (debug) {
            const protocol = tlsConfig?.enabled ? 'TLS' : 'TCP';
            console.log(`[${connectionId}] ${protocol} client connected from ${socket.remoteAddress}:${socket.remotePort}`);
        }
        socket.on('data', (data) => {
            // Reset idle timeout on activity
            resetIdleTimeout(connectionId);
            // Append data using state manager (handles backpressure)
            stateManager.appendData(data);
            // Process complete messages
            processMessages(stateManager).catch((error) => {
                if (debug) {
                    console.error(`[${connectionId}] Error processing messages:`, error);
                }
                closeConnection(connectionId, `error: ${error instanceof Error ? error.message : String(error)}`);
            });
        });
        socket.on('error', (error) => {
            if (debug) {
                console.error(`[${connectionId}] Socket error:`, error);
            }
            closeConnection(connectionId, `socket error: ${error.message}`);
        });
        socket.on('close', () => {
            if (debug) {
                const stats = stateManager.getStats();
                console.log(`[${connectionId}] Client disconnected (` +
                    `duration: ${stats.durationMs}ms, ` +
                    `bytesIn: ${stats.bytesIn}, ` +
                    `bytesOut: ${stats.bytesOut}, ` +
                    `messages: ${stats.messageCount})`);
            }
            closeConnection(connectionId, 'client disconnected');
        });
        socket.on('end', () => {
            if (debug) {
                console.log(`[${connectionId}] Client initiated graceful close`);
            }
            // Client initiated graceful close
            closeConnection(connectionId, 'client ended');
        });
    }
    /**
     * Process all complete messages in the state manager's buffer
     */
    async function processMessages(stateManager) {
        while (stateManager.hasCompleteMessage()) {
            const messageBuffer = stateManager.extractMessage();
            if (!messageBuffer)
                break;
            try {
                if (messageHandler) {
                    await messageHandler(messageBuffer, stateManager.connectionId, (response) => stateManager.write(response));
                }
                else if (debug) {
                    // No handler - just log
                    console.log(`[${stateManager.connectionId}] Received message: ${messageBuffer.length} bytes`);
                }
            }
            catch (error) {
                if (debug) {
                    console.error(`[${stateManager.connectionId}] Error in message handler:`, error);
                }
                throw error;
            }
        }
    }
    /**
     * Graceful shutdown with connection draining
     */
    async function gracefulShutdown() {
        if (debug) {
            console.log('[Server] Starting graceful shutdown...');
        }
        isShuttingDown = true;
        // Stop accepting new connections
        if (server) {
            server.close();
        }
        // Wait for existing connections to drain
        const drainPromises = [];
        const startTime = Date.now();
        for (const [id, stateManager] of socketStateManagers) {
            drainPromises.push((async () => {
                try {
                    await stateManager.drain();
                }
                catch (error) {
                    if (debug) {
                        console.warn(`[${id}] Drain failed:`, error);
                    }
                }
            })());
        }
        // Wait for drain with timeout
        await Promise.race([
            Promise.all(drainPromises),
            new Promise((resolve) => setTimeout(resolve, shutdownConfig.drainTimeout)),
        ]);
        if (debug) {
            const elapsed = Date.now() - startTime;
            console.log(`[Server] Drain completed in ${elapsed}ms`);
        }
        // Clear all timeouts
        for (const [id] of connectionTimeouts) {
            clearIdleTimeout(id);
        }
        // Force close remaining connections if configured
        if (shutdownConfig.forceClose) {
            for (const [id] of connectionSockets) {
                closeConnection(id, 'server shutdown');
            }
        }
        // Clean up buffer pool
        if (bufferPool) {
            bufferPool.clear();
            bufferPool = null;
        }
        // Clear maps
        socketStateManagers.clear();
        connectionSockets.clear();
        connectionTimeouts.clear();
        // Final server close
        if (server) {
            await new Promise((resolve) => {
                server.close(() => {
                    server = null;
                    resolve();
                });
            });
        }
        if (debug) {
            console.log('[Server] Shutdown complete');
        }
    }
    return {
        async start() {
            // Initialize buffer pool
            bufferPool = new BufferPool(bufferPoolConfig);
            // Create server (TLS or plain TCP)
            if (tlsConfig?.enabled) {
                const tls = await import('node:tls');
                // Build TLS options
                const tlsOptions = {};
                if (tlsConfig.cert) {
                    // Check if it's a path or content
                    if (tlsConfig.cert.includes('-----BEGIN')) {
                        tlsOptions.cert = tlsConfig.cert;
                    }
                    else {
                        const fs = await import('node:fs');
                        tlsOptions.cert = fs.readFileSync(tlsConfig.cert);
                    }
                }
                if (tlsConfig.key) {
                    if (tlsConfig.key.includes('-----BEGIN')) {
                        tlsOptions.key = tlsConfig.key;
                    }
                    else {
                        const fs = await import('node:fs');
                        tlsOptions.key = fs.readFileSync(tlsConfig.key);
                    }
                }
                if (tlsConfig.ca) {
                    if (tlsConfig.ca.includes('-----BEGIN')) {
                        tlsOptions.ca = tlsConfig.ca;
                    }
                    else {
                        const fs = await import('node:fs');
                        tlsOptions.ca = fs.readFileSync(tlsConfig.ca);
                    }
                }
                if (tlsConfig.passphrase) {
                    tlsOptions.passphrase = tlsConfig.passphrase;
                }
                if (tlsConfig.requestCert !== undefined) {
                    tlsOptions.requestCert = tlsConfig.requestCert;
                }
                if (tlsConfig.rejectUnauthorized !== undefined) {
                    tlsOptions.rejectUnauthorized = tlsConfig.rejectUnauthorized;
                }
                return new Promise((resolve, reject) => {
                    server = tls.createServer(tlsOptions, handleConnection);
                    server.on('error', reject);
                    server.on('tlsClientError', (error) => {
                        if (debug) {
                            console.error('[Server] TLS client error:', error);
                        }
                    });
                    server.listen(port, host, () => {
                        if (debug) {
                            console.log(`KafkaLake TLS server listening on ${host}:${port}`);
                            console.log(`Max connections: ${maxConnections}, Idle timeout: ${idleTimeout}ms`);
                        }
                        resolve();
                    });
                });
            }
            else {
                // Plain TCP server
                const net = await import('node:net');
                return new Promise((resolve, reject) => {
                    server = net.createServer(handleConnection);
                    server.on('error', reject);
                    server.listen(port, host, () => {
                        if (debug) {
                            console.log(`KafkaLake server listening on ${host}:${port}`);
                            console.log(`Max connections: ${maxConnections}, Idle timeout: ${idleTimeout}ms`);
                        }
                        resolve();
                    });
                });
            }
        },
        async stop() {
            await gracefulShutdown();
        },
        address() {
            if (server) {
                const addr = server.address();
                if (addr && typeof addr === 'object') {
                    return { port: addr.port, host: addr.address };
                }
            }
            return null;
        },
        isTlsEnabled() {
            return tlsConfig?.enabled ?? false;
        },
        getBufferPoolStats() {
            return bufferPool?.getStats() ?? null;
        },
        getConnectionCount() {
            return connectionSockets.size;
        },
        getConnectionStats() {
            const stats = [];
            for (const stateManager of socketStateManagers.values()) {
                stats.push(stateManager.getStats());
            }
            return stats;
        },
        getConnectionStatsById(connectionId) {
            const stateManager = socketStateManagers.get(connectionId);
            return stateManager?.getStats() ?? null;
        },
    };
}
// ============================================================================
// CLI Entry Point
// ============================================================================
/** Default timeout for graceful shutdown in milliseconds */
const DEFAULT_SHUTDOWN_TIMEOUT = 30000;
/**
 * Start the server from command line
 */
export async function main() {
    const port = parseInt(process.env.KAFKALAKE_PORT || '9092', 10);
    const host = process.env.KAFKALAKE_HOST || '127.0.0.1';
    const debug = process.env.KAFKALAKE_DEBUG === 'true';
    const shutdownTimeout = parseInt(process.env.KAFKALAKE_SHUTDOWN_TIMEOUT || String(DEFAULT_SHUTDOWN_TIMEOUT), 10);
    const server = createServer({
        port,
        host,
        debug,
        shutdown: {
            drainTimeout: shutdownTimeout,
            notifyClients: true,
            forceClose: true,
        },
        onMessage: async (message, connectionId, respond) => {
            // Echo server for testing - just echo back the message
            console.log(`[${connectionId}] Received ${message.length} bytes`);
            await respond(message);
        },
    });
    console.log(`Starting KafkaLake server...`);
    console.log(`  Port: ${port}`);
    console.log(`  Host: ${host}`);
    await server.start();
    console.log(`\nKafkaLake is ready!`);
    console.log(`Listening on ${host}:${port}`);
    // Track if shutdown is already in progress to prevent multiple shutdowns
    let isShuttingDown = false;
    /**
     * Perform graceful shutdown with timeout
     */
    async function handleShutdown(signal) {
        // Prevent multiple shutdown attempts
        if (isShuttingDown) {
            console.log(`Shutdown already in progress, ignoring ${signal}`);
            return;
        }
        isShuttingDown = true;
        console.log(`\nReceived ${signal}, initiating graceful shutdown...`);
        // Set up force exit timeout
        const forceExitTimer = setTimeout(() => {
            console.error(`Shutdown timeout (${shutdownTimeout}ms) exceeded, forcing exit...`);
            process.exit(1);
        }, shutdownTimeout);
        // Make sure the timer doesn't prevent the process from exiting naturally
        forceExitTimer.unref();
        try {
            await server.stop();
            clearTimeout(forceExitTimer);
            console.log('Graceful shutdown completed');
            process.exit(0);
        }
        catch (error) {
            clearTimeout(forceExitTimer);
            console.error('Error during shutdown:', error);
            process.exit(1);
        }
    }
    // Handle graceful shutdown signals
    process.on('SIGINT', () => {
        handleShutdown('SIGINT').catch((error) => {
            console.error('Unhandled error during SIGINT shutdown:', error);
            process.exit(1);
        });
    });
    process.on('SIGTERM', () => {
        handleShutdown('SIGTERM').catch((error) => {
            console.error('Unhandled error during SIGTERM shutdown:', error);
            process.exit(1);
        });
    });
}
// Run if executed directly
if (process.argv[1]?.endsWith('tcp-server.ts') || process.argv[1]?.endsWith('tcp-server.js')) {
    main().catch((error) => {
        console.error('Failed to start server:', error);
        process.exit(1);
    });
}
//# sourceMappingURL=tcp-server.js.map