/**
 * KafkaLake Streaming Client Module
 *
 * Handles stream(), tail(), SSE streaming, and related functionality.
 */
import type { KafkaLakeMessage, QueryFilter, StreamOptions, FindOptions } from '../types.js';
/**
 * Maximum size for SSE messages in bytes (1MB by default, matching MAX_MESSAGE_SIZE)
 * Messages larger than this will throw SSEMessageTooLargeError to prevent memory exhaustion
 */
export declare const MAX_SSE_MESSAGE_SIZE: number;
/**
 * Parse an SSE message data string into a KafkaLakeMessage
 *
 * Validates message size before parsing to prevent memory exhaustion attacks
 * from malicious servers sending huge JSON objects through SSE.
 *
 * @throws SSEMessageTooLargeError if message exceeds MAX_SSE_MESSAGE_SIZE
 */
export declare function parseSSEMessage<T>(data: string): KafkaLakeMessage<T>;
/**
 * Stream messages from an SSE endpoint
 *
 * Implements proper error handling to prevent silent data loss:
 * - Calls onSSEError callback for parse failures
 * - Tracks error count and throws SSEParseError after threshold
 * - Supports error count reset after consecutive successes
 */
export declare function streamFromSSE<T>(endpoint: string, apiKey: string | undefined, topic: string, startOffset: bigint, filter?: QueryFilter, options?: StreamOptions): AsyncIterable<KafkaLakeMessage<T>>;
/**
 * Stream messages in local mode using polling
 *
 * Note: Local mode filtering on _offset is done manually since the
 * local storage filter only applies to _value fields.
 */
export declare function streamLocal<T>(find: (topic: string, filter?: QueryFilter, options?: FindOptions) => AsyncIterable<KafkaLakeMessage<T>>, topic: string, startOffset: bigint, filter?: QueryFilter, follow?: boolean): AsyncIterable<KafkaLakeMessage<T>>;
/**
 * Tail a topic (like tail -f)
 *
 * When follow mode is enabled and a remote endpoint is available,
 * this will use SSE streaming for efficient real-time delivery.
 */
export declare function tail<T>(find: (topic: string, filter?: QueryFilter, options?: FindOptions) => AsyncIterable<KafkaLakeMessage<T>>, streamFromSSEFn: (topic: string, startOffset: bigint, filter?: QueryFilter, options?: StreamOptions) => AsyncIterable<KafkaLakeMessage<T>>, hasRemoteEndpoint: boolean, topic: string, options?: {
    follow?: boolean;
}): AsyncIterable<KafkaLakeMessage<T>>;
/**
 * Stream messages in real-time using SSE (Server-Sent Events)
 *
 * This provides efficient real-time message delivery when connected
 * to a remote KafkaLake server that supports SSE streaming.
 * Falls back to polling for local/cloud modes without SSE support.
 */
export declare function stream<T>(find: (topic: string, filter?: QueryFilter, options?: FindOptions) => AsyncIterable<KafkaLakeMessage<T>>, streamFromSSEFn: (topic: string, startOffset: bigint, filter?: QueryFilter, options?: StreamOptions) => AsyncIterable<KafkaLakeMessage<T>>, streamLocalFn: (topic: string, startOffset: bigint, filter?: QueryFilter, follow?: boolean) => AsyncIterable<KafkaLakeMessage<T>>, getMetadata: (topic: string) => Promise<{
    highWatermark?: string;
} | null>, hasRemoteEndpoint: boolean, hasLocal: boolean, topic: string, options?: StreamOptions): AsyncIterable<KafkaLakeMessage<T>>;
//# sourceMappingURL=streaming-client.d.ts.map