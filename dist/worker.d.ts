/**
 * KafkaLake Worker Entry Point
 *
 * This is the main entry point for deploying KafkaLake to Cloudflare Workers.
 * It routes HTTP requests to the appropriate Durable Objects.
 *
 * The Worker handles the REST API routing and transforms external API paths
 * to the internal DO paths:
 *
 * External API (REST)                              -> Internal DO API
 * POST /topics/{topic}/partitions/{partition}/messages -> POST /produce
 * GET  /topics/{topic}/partitions/{partition}/messages -> GET /read
 * GET  /topics/{topic}/partitions/{partition}/watermarks -> GET /metadata
 * GET  /topics/{topic}/partitions/{partition}/stream -> GET /stream
 * POST /topics/{topic}/partitions/{partition}/find -> POST /find
 *
 * @module worker
 */
import { PartitionDO, type PartitionEnv } from './partition/index.js';
import { ConsumerGroupDO, type ConsumerGroupEnv } from './consumer/index.js';
import { WebhookDO, type WebhookEnv } from './webhook/webhook-do.js';
/**
 * Worker environment bindings
 */
export interface Env extends PartitionEnv, ConsumerGroupEnv, WebhookEnv {
    PARTITION: DurableObjectNamespace;
    CONSUMER_GROUP: DurableObjectNamespace;
    WEBHOOK: DurableObjectNamespace;
    BUCKET: R2Bucket;
}
/**
 * Main fetch handler for KafkaLake Worker
 */
declare function handleFetch(request: Request, env: Env): Promise<Response>;
/**
 * Worker module exports
 */
declare const _default: {
    fetch: typeof handleFetch;
};
export default _default;
export { PartitionDO, ConsumerGroupDO, WebhookDO };
//# sourceMappingURL=worker.d.ts.map