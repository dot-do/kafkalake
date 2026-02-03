# OpenMessaging Benchmark Integration

## Overview

OpenMessaging Benchmark (OMB) is a vendor-neutral benchmark for messaging systems.

**Repository:** https://github.com/openmessaging/benchmark

## KafkaLake Integration

Since KafkaLake is Kafka wire-protocol compatible, use the existing Kafka driver with the wire protocol proxy.

```yaml
bootstrap.servers: localhost:9092  # Wire protocol proxy
```

## Key Metrics

- Publish Latency (P99)
- End-to-End Latency
- Throughput (msg/s)

## Expected Baselines

| Mode | Publish P99 | Throughput |
|------|-------------|------------|
| Local | <20ms | >50K msg/s |
| Cloud | <100ms | >10K msg/s |
