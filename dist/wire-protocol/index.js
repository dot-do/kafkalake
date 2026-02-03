/**
 * Kafka Wire Protocol Module
 *
 * Provides translation between Kafka binary protocol and KafkaLake HTTP API,
 * as well as TCP server infrastructure for the Kafka wire protocol proxy.
 *
 * @module wire-protocol
 *
 * @example Using the translator
 * ```typescript
 * import { createTranslator, KafkaApiKey } from '@dotdo/kafkalake/wire-protocol'
 *
 * const translator = createTranslator({
 *   endpoint: 'https://kafkalake.example.com',
 *   brokerHost: 'localhost',
 *   brokerPort: 9092,
 * })
 *
 * // Handle a Kafka produce request
 * const response = await translator.handleProduce({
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
// TCP Server exports
export { createServer, main, SocketStateManager, } from './tcp-server.js';
// Protocol Translator exports
export { 
// Main translator class
KafkaProtocolTranslator, createTranslator, 
// API Keys enum
KafkaApiKey, 
// Error codes enum
KafkaErrorCode, 
// API version support
SUPPORTED_API_VERSIONS, isApiSupported, getApiVersionRange, 
// Error mapping utilities
mapKafkaLakeErrorToKafka, mapKafkaErrorToHttpStatus, } from './translator.js';
// Generated protocol types (from official Kafka message definitions)
export * from './generated/index.js';
//# sourceMappingURL=index.js.map