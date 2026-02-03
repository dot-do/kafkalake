/**
 * OpenMessaging Benchmark Driver Configuration for KafkaLake
 */

export const OMB_DRIVER_CONFIG = {
  driver: 'kafka',
  bootstrapServers: 'localhost:9092',
  producer: { acks: 'all', batchSize: 16384, lingerMs: 1 },
  consumer: { autoOffsetReset: 'earliest', enableAutoCommit: false }
}

export const WORKLOADS = {
  basic: { topics: 1, partitionsPerTopic: 4, messageSize: 1024, producerRate: 10000 },
  highThroughput: { topics: 1, partitionsPerTopic: 16, messageSize: 1024, producerRate: 0 },
  lowLatency: { topics: 1, partitionsPerTopic: 1, messageSize: 256, producerRate: 1000 }
}

export const EXPECTED_BASELINES = {
  local: { publishLatencyP99Ms: 20, throughputMsgPerSec: 50000 },
  cloud: { publishLatencyP99Ms: 100, throughputMsgPerSec: 10000 }
}
