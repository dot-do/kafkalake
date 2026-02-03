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
import { type ParsedTarget } from './utils.js';
export type { ParsedTarget };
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
/**
 * Set the proxy address for metadata responses
 */
export declare function setProxyAddress(host: string, port: number): void;
/**
 * Start the Kafka wire protocol proxy server (CLI entry point)
 */
export declare function startProxy(options: ProxyOptions): Promise<void>;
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
    address(): {
        host: string;
        port: number;
    } | null;
    getStats(): ProxyServerStats;
    getConfig(): ProxyServerConfig;
    getConnectionString(): string;
    healthCheck(): Promise<ProxyHealthCheck>;
    resetStats(): void;
}
/**
 * Create a new ProxyServer instance for programmatic control
 */
export declare function createProxyServer(options: ProxyOptions): ProxyServer;
//# sourceMappingURL=proxy.d.ts.map