# KafkaLake Disaster Recovery Runbook

This document provides operational procedures for diagnosing and recovering from common failure scenarios in KafkaLake.

---

## Table of Contents

1. [Partition DO Failure Recovery](#1-partition-do-failure-recovery)
2. [Consumer Group Recovery](#2-consumer-group-recovery)
3. [R2 Storage Issues](#3-r2-storage-issues)
4. [Webhook Queue Backlog](#4-webhook-queue-backlog)
5. [Wire Protocol Proxy Issues](#5-wire-protocol-proxy-issues)
6. [Escalation Matrix](#escalation-matrix)

---

## 1. Partition DO Failure Recovery

### Symptoms

- HTTP 500 errors on `/produce` or `/read` endpoints
- Producers receiving timeout or connection errors
- Consumers unable to fetch messages
- Error logs showing `PartitionDO` exceptions

### Alert Thresholds

| Metric | Warning | Critical |
|--------|---------|----------|
| `partition_do_error_rate` | > 1% of requests | > 5% of requests |
| `partition_do_latency_p99` | > 500ms | > 2000ms |
| `partition_do_restart_count` | > 2 in 5 min | > 5 in 5 min |

### Monitoring Queries

```sql
-- Error rate by partition
SELECT
  partition_id,
  COUNT(CASE WHEN status >= 500 THEN 1 END) as errors,
  COUNT(*) as total,
  COUNT(CASE WHEN status >= 500 THEN 1 END) * 100.0 / COUNT(*) as error_rate
FROM partition_requests
WHERE timestamp > NOW() - INTERVAL '5 minutes'
GROUP BY partition_id
HAVING error_rate > 1
ORDER BY error_rate DESC;

-- Check DO restart frequency
SELECT
  partition_id,
  COUNT(*) as restart_count,
  MAX(timestamp) as last_restart
FROM do_lifecycle_events
WHERE event = 'restart' AND timestamp > NOW() - INTERVAL '5 minutes'
GROUP BY partition_id
ORDER BY restart_count DESC;
```

### Diagnosis Steps

1. **Check Cloudflare Dashboard**
   ```bash
   # View DO logs in Cloudflare dashboard
   # Navigate to: Workers & Pages > KafkaLake > Durable Objects > Logs
   ```

2. **Check DO Storage Status**
   ```bash
   # Query partition metadata via API
   curl -X GET "https://your-kafkalake.workers.dev/api/partitions/{topic}-{partition}/metadata" \
     -H "Authorization: Bearer $API_KEY"
   ```

3. **Verify SQLite Integrity**
   - DOs use SQLite with WAL mode for durability
   - Data persists across DO restarts
   - Check for corruption by querying watermarks:
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/partitions/{topic}-{partition}/watermarks" \
     -H "Authorization: Bearer $API_KEY"
   ```

4. **Review Recent Errors**
   ```bash
   # Check worker logs for the specific partition
   wrangler tail --format=json | jq 'select(.outcome != "ok")'
   ```

### Recovery Procedures

#### Automatic Recovery (DO Auto-Restart)

Durable Objects automatically restart after failures. Data in SQLite WAL is preserved.

1. **Wait for auto-recovery** (typically 1-5 seconds)
2. **Verify recovery:**
   ```bash
   # Check if partition is responding
   curl -X GET "https://your-kafkalake.workers.dev/api/partitions/{topic}-{partition}/metadata" \
     -H "Authorization: Bearer $API_KEY"
   ```

#### Manual Recovery - Soft Reset

If auto-recovery fails:

1. **Force DO evacuation** (Cloudflare Dashboard)
   - Navigate to Workers & Pages > KafkaLake > Durable Objects
   - Find the problematic DO instance
   - Click "Evacuate" to move to a healthy node

2. **Verify state restoration:**
   ```bash
   # Check high water mark matches expected value
   curl -X GET "https://your-kafkalake.workers.dev/api/partitions/{topic}-{partition}/metadata" \
     -H "Authorization: Bearer $API_KEY" | jq '.highWatermark'
   ```

#### Manual Recovery - Data Replay from WAL

If SQLite data is corrupted but WAL segments exist:

1. **Check WAL segments in DO storage:**
   ```bash
   # Via API if available
   curl -X GET "https://your-kafkalake.workers.dev/api/partitions/{topic}-{partition}/wal/segments" \
     -H "Authorization: Bearer $API_KEY"
   ```

2. **Trigger WAL replay:**
   ```bash
   curl -X POST "https://your-kafkalake.workers.dev/api/partitions/{topic}-{partition}/recover" \
     -H "Authorization: Bearer $API_KEY"
   ```

3. **Verify recovery:**
   - Compare high watermark before and after
   - Produce a test message to confirm writes work
   - Consume from a known offset to confirm reads work

### Escalation

- **L1**: If auto-recovery doesn't resolve within 5 minutes
- **L2**: If data loss is suspected (watermark mismatch)
- **L3**: If multiple partitions are affected simultaneously

---

## 2. Consumer Group Recovery

### Symptoms

- Consumers stuck, not receiving messages
- No rebalance occurring when consumers join/leave
- Heartbeat timeout errors in consumer logs
- Duplicate message processing
- Generation mismatch errors (`GENERATION_MISMATCH`)

### Alert Thresholds

| Metric | Warning | Critical |
|--------|---------|----------|
| `consumer_group_lag` | > 10,000 messages | > 100,000 messages |
| `consumer_heartbeat_failures` | > 3 in 1 min | > 10 in 1 min |
| `rebalance_duration_ms` | > 30s | > 60s |
| `consumer_group_members` | 0 (unexpected) | N/A |

### Monitoring Queries

```sql
-- Consumer lag by group
SELECT
  group_id,
  topic,
  partition,
  (high_watermark - committed_offset) as lag
FROM consumer_group_offsets
WHERE lag > 10000
ORDER BY lag DESC;

-- Heartbeat failure rate
SELECT
  group_id,
  member_id,
  COUNT(*) as heartbeat_failures
FROM consumer_group_events
WHERE event = 'heartbeat_timeout'
  AND timestamp > NOW() - INTERVAL '5 minutes'
GROUP BY group_id, member_id
ORDER BY heartbeat_failures DESC;

-- Rebalance frequency
SELECT
  group_id,
  COUNT(*) as rebalance_count,
  AVG(duration_ms) as avg_duration
FROM consumer_group_rebalances
WHERE timestamp > NOW() - INTERVAL '1 hour'
GROUP BY group_id
HAVING rebalance_count > 5;
```

### Diagnosis Steps

1. **Check Consumer Group State**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/consumer-groups/{groupId}/state" \
     -H "Authorization: Bearer $API_KEY"
   ```

2. **List Group Members**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/consumer-groups/{groupId}/members" \
     -H "Authorization: Bearer $API_KEY"
   ```

3. **Check Heartbeat Configuration**
   - Default session timeout: 30 seconds
   - Default heartbeat interval: 10 seconds
   - Verify consumers are sending heartbeats frequently enough

4. **Review Assignment State**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/consumer-groups/{groupId}/assignments" \
     -H "Authorization: Bearer $API_KEY"
   ```

### Recovery Procedures

#### Force Group Rebalance

When consumers are stuck and not rebalancing:

1. **Trigger heartbeat timeout check:**
   ```bash
   curl -X POST "https://your-kafkalake.workers.dev/api/consumer-groups/{groupId}/check-timeouts" \
     -H "Authorization: Bearer $API_KEY"
   ```

2. **Force remove stale members:**
   ```bash
   curl -X POST "https://your-kafkalake.workers.dev/api/consumer-groups/{groupId}/leave" \
     -H "Authorization: Bearer $API_KEY" \
     -H "Content-Type: application/json" \
     -d '{"memberId": "stale-member-id"}'
   ```

3. **Verify rebalance occurred:**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/consumer-groups/{groupId}/state" \
     -H "Authorization: Bearer $API_KEY" | jq '.generation'
   ```

#### Reset Consumer Group Offsets

When consumers need to re-process messages:

1. **Stop all consumers in the group**

2. **Reset offsets to earliest:**
   ```bash
   curl -X POST "https://your-kafkalake.workers.dev/api/consumer-groups/{groupId}/reset-offsets" \
     -H "Authorization: Bearer $API_KEY" \
     -H "Content-Type: application/json" \
     -d '{
       "topic": "my-topic",
       "strategy": "earliest"
     }'
   ```

   Or reset to a specific offset:
   ```bash
   curl -X POST "https://your-kafkalake.workers.dev/api/consumer-groups/{groupId}/reset-offsets" \
     -H "Authorization: Bearer $API_KEY" \
     -H "Content-Type: application/json" \
     -d '{
       "topic": "my-topic",
       "partition": 0,
       "offset": "12345"
     }'
   ```

3. **Restart consumers**

#### Handle Generation Mismatch

When consumers receive `GENERATION_MISMATCH` errors:

1. **Consumer should rejoin the group** - this is typically automatic
2. **If persistent, check for rebalance storms:**
   ```bash
   # Check rebalance frequency
   curl -X GET "https://your-kafkalake.workers.dev/api/consumer-groups/{groupId}/state" \
     -H "Authorization: Bearer $API_KEY"
   ```

3. **Increase session timeout if needed:**
   ```bash
   curl -X POST "https://your-kafkalake.workers.dev/api/consumer-groups/{groupId}/set-heartbeat-timeout" \
     -H "Authorization: Bearer $API_KEY" \
     -H "Content-Type: application/json" \
     -d '{"timeout": 60000}'
   ```

### Escalation

- **L1**: Consumer lag growing but not critical
- **L2**: Complete consumer group failure or data loss
- **L3**: Rebalance storm affecting multiple groups

---

## 3. R2 Storage Issues

### Symptoms

- Flush operations failing with R2 errors
- Missing historical data when querying
- Delta Lake transaction log inconsistencies
- Increasing WAL segment count in DO storage
- `R2FlushError` exceptions in logs

### Alert Thresholds

| Metric | Warning | Critical |
|--------|---------|----------|
| `r2_flush_failure_rate` | > 1% | > 5% |
| `wal_segment_count` | > 50 | > 100 |
| `wal_size_bytes` | > 50MB | > 100MB |
| `r2_latency_p99` | > 500ms | > 2000ms |
| `pending_flush_bytes` | > 80MB | > 100MB (backpressure) |

### Monitoring Queries

```sql
-- R2 flush failures
SELECT
  partition_id,
  COUNT(*) as failures,
  MAX(timestamp) as last_failure,
  array_agg(DISTINCT error_message) as errors
FROM r2_flush_events
WHERE success = false
  AND timestamp > NOW() - INTERVAL '1 hour'
GROUP BY partition_id
ORDER BY failures DESC;

-- WAL segment accumulation
SELECT
  partition_id,
  segment_count,
  total_bytes,
  oldest_segment_age_minutes
FROM partition_wal_stats
WHERE segment_count > 50
ORDER BY segment_count DESC;

-- Delta Lake transaction log gaps
SELECT
  topic,
  partition,
  MAX(version) as max_version,
  COUNT(*) as log_entries,
  MAX(version) - MIN(version) + 1 - COUNT(*) as gaps
FROM delta_log_entries
GROUP BY topic, partition
HAVING gaps > 0;
```

### Diagnosis Steps

1. **Check R2 Bucket Status**
   ```bash
   # Via Cloudflare Dashboard or API
   curl -X GET "https://api.cloudflare.com/client/v4/accounts/{account_id}/r2/buckets/{bucket_name}" \
     -H "Authorization: Bearer $CF_API_TOKEN"
   ```

2. **Check Pending WAL Segments**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/partitions/{topic}-{partition}/metrics" \
     -H "Authorization: Bearer $API_KEY" | jq '.walSegments, .walBytes'
   ```

3. **Verify Delta Lake Log Integrity**
   ```bash
   # List transaction log entries
   curl -X GET "https://your-kafkalake.workers.dev/api/topics/{topic}/delta-log" \
     -H "Authorization: Bearer $API_KEY"
   ```

4. **Check for Incomplete Uploads**
   ```bash
   # List .pending files in R2
   curl -X GET "https://your-kafkalake.workers.dev/api/storage/pending-uploads" \
     -H "Authorization: Bearer $API_KEY"
   ```

### Recovery Procedures

#### Replay from WAL

When R2 flush failed but WAL data is intact:

1. **Check WAL segments are intact:**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/partitions/{topic}-{partition}/wal/segments" \
     -H "Authorization: Bearer $API_KEY"
   ```

2. **Force flush to R2:**
   ```bash
   curl -X POST "https://your-kafkalake.workers.dev/api/partitions/{topic}-{partition}/flush" \
     -H "Authorization: Bearer $API_KEY"
   ```

3. **Verify data in R2:**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/topics/{topic}/files" \
     -H "Authorization: Bearer $API_KEY"
   ```

#### Clean Up Incomplete Uploads

When .pending files are left from failed uploads:

1. **Trigger recovery/cleanup:**
   ```bash
   curl -X POST "https://your-kafkalake.workers.dev/api/partitions/{topic}-{partition}/recover" \
     -H "Authorization: Bearer $API_KEY"
   ```

2. **Verify cleanup completed:**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/storage/pending-uploads" \
     -H "Authorization: Bearer $API_KEY"
   ```

#### Repair Delta Lake Transaction Log

When transaction log has gaps or corruption:

1. **Identify the gap:**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/topics/{topic}/delta-log" \
     -H "Authorization: Bearer $API_KEY" | jq '.versions'
   ```

2. **Reconstruct from data files:**
   ```bash
   curl -X POST "https://your-kafkalake.workers.dev/api/topics/{topic}/repair-delta-log" \
     -H "Authorization: Bearer $API_KEY"
   ```

3. **Verify integrity:**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/topics/{topic}/validate" \
     -H "Authorization: Bearer $API_KEY"
   ```

#### Handle Backpressure

When `pendingFlush` metric is true (approaching 100MB limit):

1. **Check flush status:**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/partitions/{topic}-{partition}/metrics" \
     -H "Authorization: Bearer $API_KEY" | jq '.pendingFlush, .bufferBytes, .walBytes'
   ```

2. **Reduce producer throughput** (client-side)

3. **Force immediate flush:**
   ```bash
   curl -X POST "https://your-kafkalake.workers.dev/api/partitions/{topic}-{partition}/force-flush" \
     -H "Authorization: Bearer $API_KEY"
   ```

### Escalation

- **L1**: Temporary R2 latency spikes
- **L2**: Persistent flush failures or data loss risk
- **L3**: R2 service outage affecting multiple topics

---

## 4. Webhook Queue Backlog

### Symptoms

- Growing dead letter queue (DLQ) for webhook deliveries
- Webhook endpoints not receiving messages
- Delivery retry errors in logs
- Subscription stats showing high failure counts

### Alert Thresholds

| Metric | Warning | Critical |
|--------|---------|----------|
| `webhook_dlq_size` | > 100 messages | > 1000 messages |
| `webhook_delivery_failure_rate` | > 5% | > 20% |
| `webhook_pending_batch_size` | > 1000 | > 5000 |
| `webhook_delivery_latency_p99` | > 5s | > 30s |

### Monitoring Queries

```sql
-- DLQ size by subscription
SELECT
  subscription_id,
  webhook_url,
  dlq_message_count,
  last_failure_reason
FROM webhook_subscriptions
WHERE dlq_message_count > 100
ORDER BY dlq_message_count DESC;

-- Delivery failure rate by endpoint
SELECT
  subscription_id,
  webhook_url,
  success_count,
  failure_count,
  failure_count * 100.0 / (success_count + failure_count) as failure_rate
FROM webhook_stats
WHERE failure_count > 0
ORDER BY failure_rate DESC;

-- Pending batches
SELECT
  topic,
  subscription_id,
  pending_count,
  pending_bytes,
  last_delivery_attempt
FROM webhook_pending_batches
WHERE pending_count > 100
ORDER BY pending_count DESC;
```

### Diagnosis Steps

1. **Check Subscription Status**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/webhooks/{subscriptionId}/stats" \
     -H "Authorization: Bearer $API_KEY"
   ```

2. **Check Endpoint Health**
   ```bash
   # Test webhook endpoint directly
   curl -X POST "https://webhook-endpoint.example.com/webhook" \
     -H "Content-Type: application/json" \
     -d '{"test": true}'
   ```

3. **Review Recent Errors**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/webhooks/{subscriptionId}/errors?limit=10" \
     -H "Authorization: Bearer $API_KEY"
   ```

4. **Check DLQ Contents**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/webhooks/{subscriptionId}/dlq?limit=10" \
     -H "Authorization: Bearer $API_KEY"
   ```

### Recovery Procedures

#### Retry Dead Letters

When endpoint is healthy and DLQ has accumulated messages:

1. **Check endpoint is healthy first:**
   ```bash
   curl -X GET "https://webhook-endpoint.example.com/health"
   ```

2. **Retry DLQ messages:**
   ```bash
   curl -X POST "https://your-kafkalake.workers.dev/api/webhooks/{subscriptionId}/dlq/retry" \
     -H "Authorization: Bearer $API_KEY" \
     -H "Content-Type: application/json" \
     -d '{"maxMessages": 100}'
   ```

3. **Monitor retry progress:**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/webhooks/{subscriptionId}/stats" \
     -H "Authorization: Bearer $API_KEY"
   ```

#### Pause/Resume Queue

When endpoint is overwhelmed:

1. **Pause the subscription:**
   ```bash
   curl -X POST "https://your-kafkalake.workers.dev/api/webhooks/{subscriptionId}/pause" \
     -H "Authorization: Bearer $API_KEY"
   ```

2. **Wait for endpoint to recover**

3. **Resume the subscription:**
   ```bash
   curl -X POST "https://your-kafkalake.workers.dev/api/webhooks/{subscriptionId}/resume" \
     -H "Authorization: Bearer $API_KEY"
   ```

#### Update Retry Policy

When default retry policy is too aggressive:

1. **Update subscription retry settings:**
   ```bash
   curl -X PATCH "https://your-kafkalake.workers.dev/api/webhooks/{subscriptionId}" \
     -H "Authorization: Bearer $API_KEY" \
     -H "Content-Type: application/json" \
     -d '{
       "retryPolicy": {
         "maxRetries": 5,
         "initialDelayMs": 1000,
         "maxDelayMs": 60000,
         "backoffMultiplier": 2
       }
     }'
   ```

#### Purge DLQ

When DLQ messages are no longer needed:

1. **Export DLQ for analysis (optional):**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/webhooks/{subscriptionId}/dlq/export" \
     -H "Authorization: Bearer $API_KEY" > dlq-export.json
   ```

2. **Purge DLQ:**
   ```bash
   curl -X DELETE "https://your-kafkalake.workers.dev/api/webhooks/{subscriptionId}/dlq" \
     -H "Authorization: Bearer $API_KEY"
   ```

### Escalation

- **L1**: DLQ growing but endpoint issues are known
- **L2**: Unknown endpoint failures or data loss risk
- **L3**: Complete webhook system failure

---

## 5. Wire Protocol Proxy Issues

### Symptoms

- Kafka clients experiencing connection drops
- Protocol parsing errors
- High latency on produce/fetch operations
- Circuit breaker tripping (open state)
- Connection pool exhaustion

### Alert Thresholds

| Metric | Warning | Critical |
|--------|---------|----------|
| `tcp_connection_errors` | > 10/min | > 50/min |
| `circuit_breaker_state` | half-open | open |
| `connection_pool_usage` | > 80% | > 95% |
| `protocol_parse_errors` | > 1/min | > 10/min |
| `request_latency_p99` | > 100ms | > 500ms |

### Monitoring Queries

```sql
-- Connection statistics
SELECT
  COUNT(*) as total_connections,
  COUNT(CASE WHEN state = 'active' THEN 1 END) as active,
  COUNT(CASE WHEN state = 'idle' THEN 1 END) as idle,
  AVG(duration_ms) as avg_duration
FROM tcp_connections
WHERE timestamp > NOW() - INTERVAL '5 minutes';

-- Circuit breaker status
SELECT
  endpoint,
  state,
  failure_count,
  last_state_change
FROM circuit_breakers
WHERE state != 'closed';

-- Protocol errors
SELECT
  connection_id,
  error_type,
  COUNT(*) as count,
  MAX(timestamp) as last_occurrence
FROM protocol_errors
WHERE timestamp > NOW() - INTERVAL '1 hour'
GROUP BY connection_id, error_type
ORDER BY count DESC;
```

### Diagnosis Steps

1. **Check Server Status**
   ```bash
   # Check if proxy is listening
   nc -zv localhost 9092
   ```

2. **Check Connection Count**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/proxy/stats" \
     -H "Authorization: Bearer $API_KEY" | jq '.connectionCount'
   ```

3. **Check Circuit Breaker State**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/proxy/circuit-breakers" \
     -H "Authorization: Bearer $API_KEY"
   ```

4. **Review Connection Logs**
   ```bash
   # Check wire protocol logs
   KAFKALAKE_DEBUG=true wrangler tail --format=json | \
     jq 'select(.message | contains("wire-protocol"))'
   ```

5. **Check Backend (Partition DO) Health**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/health" \
     -H "Authorization: Bearer $API_KEY"
   ```

### Recovery Procedures

#### Restart Proxy

When proxy is unresponsive:

1. **Graceful shutdown:**
   ```bash
   # Send SIGTERM for graceful shutdown
   kill -TERM $(pgrep -f 'kafkalake.*tcp-server')
   ```

2. **Wait for drain (default 30s)**

3. **Start proxy:**
   ```bash
   npx kafkalake serve --port 9092
   ```

4. **Verify startup:**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/proxy/stats" \
     -H "Authorization: Bearer $API_KEY"
   ```

#### Reset Circuit Breaker

When circuit breaker is stuck open:

1. **Check breaker state:**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/proxy/circuit-breakers" \
     -H "Authorization: Bearer $API_KEY"
   ```

2. **Verify backend is healthy:**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/health" \
     -H "Authorization: Bearer $API_KEY"
   ```

3. **Reset circuit breaker:**
   ```bash
   curl -X POST "https://your-kafkalake.workers.dev/api/proxy/circuit-breakers/{endpoint}/reset" \
     -H "Authorization: Bearer $API_KEY"
   ```

#### Handle Connection Pool Exhaustion

When max connections reached:

1. **Check connection stats:**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/proxy/connections" \
     -H "Authorization: Bearer $API_KEY" | jq '.[] | {id, remoteAddress, durationMs}'
   ```

2. **Identify and close stale connections:**
   ```bash
   curl -X POST "https://your-kafkalake.workers.dev/api/proxy/connections/cleanup" \
     -H "Authorization: Bearer $API_KEY" \
     -H "Content-Type: application/json" \
     -d '{"idleTimeoutMs": 30000}'
   ```

3. **If needed, increase max connections:**
   ```bash
   # Update configuration and restart
   KAFKALAKE_MAX_CONNECTIONS=2000 npx kafkalake serve --port 9092
   ```

#### Handle Protocol Parse Errors

When clients sending malformed requests:

1. **Check error details:**
   ```bash
   curl -X GET "https://your-kafkalake.workers.dev/api/proxy/errors?limit=10" \
     -H "Authorization: Bearer $API_KEY"
   ```

2. **Identify problematic clients by connection ID**

3. **Force disconnect problematic connections:**
   ```bash
   curl -X DELETE "https://your-kafkalake.workers.dev/api/proxy/connections/{connectionId}" \
     -H "Authorization: Bearer $API_KEY"
   ```

4. **Check client library version compatibility**

### Escalation

- **L1**: Intermittent connection issues
- **L2**: Sustained high error rate or circuit breaker issues
- **L3**: Complete proxy failure or protocol incompatibility

---

## Escalation Matrix

| Level | Criteria | Response Time | Who to Contact |
|-------|----------|---------------|----------------|
| **L1** | Warning thresholds, self-recoverable | < 30 min | On-call engineer |
| **L2** | Critical thresholds, potential data impact | < 15 min | Senior engineer + Team lead |
| **L3** | System-wide failure, confirmed data loss | < 5 min | Engineering manager + All hands |

### Contact Information

| Role | Contact |
|------|---------|
| On-call Engineer | Check PagerDuty/OpsGenie |
| Team Lead | [team-lead@example.com] |
| Engineering Manager | [eng-manager@example.com] |
| Cloudflare Support | support.cloudflare.com |

### Communication Channels

- **Incidents**: #kafkalake-incidents (Slack)
- **Alerts**: #kafkalake-alerts (Slack)
- **Status Page**: status.kafkalake.dev

---

## Appendix: Common Commands Reference

### Health Checks

```bash
# Overall system health
curl -X GET "https://your-kafkalake.workers.dev/api/health"

# Specific partition health
curl -X GET "https://your-kafkalake.workers.dev/api/partitions/{topic}-{partition}/health"

# Consumer group health
curl -X GET "https://your-kafkalake.workers.dev/api/consumer-groups/{groupId}/health"
```

### Metrics Export

```bash
# Prometheus format
curl -X GET "https://your-kafkalake.workers.dev/api/metrics"

# JSON format
curl -X GET "https://your-kafkalake.workers.dev/api/metrics?format=json"
```

### Debug Logging

```bash
# Enable verbose logging
KAFKALAKE_DEBUG=true KAFKALAKE_VERBOSE=true wrangler tail

# Filter by component
wrangler tail --format=json | jq 'select(.component == "partition-do")'
```
