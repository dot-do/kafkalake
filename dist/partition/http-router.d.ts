/**
 * HTTP Router for Partition Durable Object
 *
 * Handles HTTP request routing, validation, and response formatting.
 * Separates routing concerns from core partition business logic.
 *
 * @module partition/http-router
 */
import type { Logger } from '../types.js';
import type { ProduceMessage, QueryFilter, FindOptions, KafkaLakeMessage } from '../types.js';
/**
 * Serialize an object to JSON with BigInt support
 *
 * JavaScript's native JSON.stringify() throws on BigInt values. This function
 * uses a safe encoding strategy to serialize BigInt as raw numeric values
 * (not quoted strings) for proper numeric handling by consumers.
 *
 * @param obj - Object to serialize (may contain BigInt values)
 * @returns JSON string with BigInt values as unquoted numbers
 */
export declare function stringifyWithBigInt(obj: object): string;
/**
 * Create an HTTP Response with JSON body and BigInt support
 *
 * Convenience function for returning JSON responses from API endpoints
 * with proper Content-Type header and BigInt serialization.
 *
 * @param data - Object to serialize as JSON response body
 * @param init - Optional Response initialization options
 * @returns Response object with JSON body and application/json content type
 */
export declare function jsonResponse(data: object, init?: ResponseInit): Response;
/**
 * Handler for produce requests
 */
export interface ProduceHandler {
    initialize(topic: string, partition: number): Promise<void>;
    produce<T>(messages: ProduceMessage<T>[]): Promise<{
        offsets: bigint[];
    }>;
}
/**
 * Handler for read requests
 */
export interface ReadHandler {
    read(startOffset: bigint, maxMessages: number): Promise<KafkaLakeMessage[]>;
    find(filter?: QueryFilter, options?: FindOptions): Promise<KafkaLakeMessage[]>;
    getMetadata(): Promise<{
        topic: string;
        partition: number;
        highWatermark: bigint;
        lowWatermark: bigint;
        bufferSize: number;
    }>;
}
/**
 * Handler for flush/query requests
 */
export interface FlushHandler {
    flush(): Promise<void>;
    executeQuery(query: string): Promise<unknown[]>;
}
/**
 * Handler for internal/debug endpoints
 */
export interface InternalHandler {
    getSchemaInfo(): {
        columns: {
            name: string;
            type: string;
        }[];
    };
    getJournalMode(): string;
    getSyncMode(): string;
    getIndexes(): string[];
    getSqlCount(): number;
    getTableInfo(): {
        columns: {
            name: string;
            type: string;
            pk: boolean;
        }[];
    };
    getWalStatus(): {
        walPages: number;
        checkpointCount: number;
        rowCount: number;
    };
    getTransactionMode(): string;
    getQueryPlan(startOffset: string, maxMessages: string): string;
    getCompactionStats(): {
        compactionCount: number;
        lastCompactionOffset: bigint;
    };
    getWalConfig(): {
        checkpointThresholdPages: number;
        autocheckpoint: number;
    };
    getAlarmStatus(): Promise<{
        alarmScheduled: boolean;
        nextAlarmMs: number | null;
    }>;
    getState(): {
        lastFlushAt: number;
    };
    getTables(): string[];
    getStorageType(): string;
}
/**
 * Combined handlers interface for HTTP router
 */
export interface HttpRouterHandlers {
    produce: ProduceHandler;
    read: ReadHandler;
    flush: FlushHandler;
    internal: InternalHandler;
}
/**
 * HTTP Router for Partition DO
 *
 * Routes incoming HTTP requests to appropriate handlers based on
 * method and path. Handles request validation and error responses.
 */
export declare class HttpRouter {
    private handlers;
    private logger;
    private streamingHandler?;
    private webhookHandler?;
    constructor(handlers: HttpRouterHandlers, logger?: Logger);
    /**
     * Set the streaming handler for SSE and WebSocket endpoints
     */
    setStreamingHandler(handler: {
        handleSSEStream(request: Request, url: URL): Response;
        handleWebSocketUpgrade(request: Request, url: URL): Response;
    }): void;
    /**
     * Set the webhook handler for webhook endpoints
     */
    setWebhookHandler(handler: {
        handleWebhookRequest(request: Request, path: string, url: URL): Promise<Response | null>;
    }): void;
    /**
     * Route an incoming HTTP request
     *
     * @param request - HTTP request to route
     * @returns HTTP response
     */
    route(request: Request): Promise<Response>;
    private handleProduce;
    private handleRead;
    private handleMetadata;
    private handleFind;
    private handleFlush;
    private handleQuery;
    private handleInternal;
    private handleError;
}
//# sourceMappingURL=http-router.d.ts.map