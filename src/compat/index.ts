/**
 * KafkaLake Compatibility Layer
 *
 * Provides KafkaJS-compatible API wrapper for easy migration.
 */

export {
  Kafka,
  Producer,
  Consumer,
  logLevel,
  CompressionTypes,
  Partitioners,
  type KafkaConfig,
  type ProducerConfig,
  type ConsumerConfig,
  type ProducerRecord,
  type ProducerBatch,
  type KafkaJSMessage,
  type RecordMetadata,
  type ConsumerSubscribeTopics,
  type ConsumerSubscribeTopic,
  type ConsumerRunConfig,
  type EachMessagePayload,
  type EachBatchPayload,
} from './kafkajs.js'
