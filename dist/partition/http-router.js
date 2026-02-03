/**
 * HTTP Router for Partition Durable Object
 *
 * Handles HTTP request routing, validation, and response formatting.
 * Separates routing concerns from core partition business logic.
 *
 * @module partition/http-router
 */
import { noopLogger } from '../logging/index.js';
import { serializeBigIntAsNumber } from '../utils/bigint-serialization.js';
import { validateRequestSize, validateBatchSize, ValidationError, } from '../validation.js';
import { validateProduceRequest, validateQueryRequest, validateSQLQueryRequest, } from '../validation/request-validators.js';
import { SerializationError } from '../errors.js';
import { VERSION_HEADER, API_VERSION, } from '../api/index.js';
// =============================================================================
// JSON Serialization Utilities
// =============================================================================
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
export function stringifyWithBigInt(obj) {
    return serializeBigIntAsNumber(obj);
}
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
export function jsonResponse(data, init) {
    const body = stringifyWithBigInt(data);
    return new Response(body, {
        ...init,
        headers: {
            'Content-Type': 'application/json',
            [VERSION_HEADER]: API_VERSION,
            ...init?.headers,
        },
    });
}
// =============================================================================
// HTTP Router
// =============================================================================
/**
 * HTTP Router for Partition DO
 *
 * Routes incoming HTTP requests to appropriate handlers based on
 * method and path. Handles request validation and error responses.
 */
export class HttpRouter {
    handlers;
    logger;
    streamingHandler;
    webhookHandler;
    constructor(handlers, logger = noopLogger) {
        this.handlers = handlers;
        this.logger = logger;
    }
    /**
     * Set the streaming handler for SSE and WebSocket endpoints
     */
    setStreamingHandler(handler) {
        this.streamingHandler = handler;
    }
    /**
     * Set the webhook handler for webhook endpoints
     */
    setWebhookHandler(handler) {
        this.webhookHandler = handler;
    }
    /**
     * Route an incoming HTTP request
     *
     * @param request - HTTP request to route
     * @returns HTTP response
     */
    async route(request) {
        const url = new URL(request.url);
        const path = url.pathname;
        try {
            // Main API endpoints
            if (request.method === 'POST' && path === '/produce') {
                return await this.handleProduce(request);
            }
            if (request.method === 'GET' && path === '/read') {
                return await this.handleRead(url);
            }
            if (request.method === 'GET' && path === '/metadata') {
                return await this.handleMetadata();
            }
            if (request.method === 'POST' && path === '/find') {
                return await this.handleFind(request);
            }
            if (request.method === 'POST' && path === '/flush') {
                return await this.handleFlush();
            }
            if (request.method === 'POST' && path === '/query') {
                return await this.handleQuery(request);
            }
            // SSE streaming endpoint
            if (request.method === 'GET' && path === '/stream') {
                if (!this.streamingHandler) {
                    return new Response('Streaming not available', { status: 501 });
                }
                return await this.streamingHandler.handleSSEStream(request, url);
            }
            // WebSocket endpoint
            if (request.method === 'GET' && path === '/ws') {
                if (!this.streamingHandler) {
                    return new Response('WebSocket not available', { status: 501 });
                }
                const upgradeHeader = request.headers.get('Upgrade');
                if (upgradeHeader !== 'websocket') {
                    return new Response('Expected websocket upgrade', { status: 426 });
                }
                return await this.streamingHandler.handleWebSocketUpgrade(request, url);
            }
            // Webhook endpoints - delegate to webhook handler
            if (path.startsWith('/webhooks')) {
                if (this.webhookHandler) {
                    const response = await this.webhookHandler.handleWebhookRequest(request, path, url);
                    if (response) {
                        return response;
                    }
                }
                return jsonResponse({ error: 'WebhookDO not available' }, { status: 503 });
            }
            // Internal test endpoints
            if (path.startsWith('/internal/')) {
                return await this.handleInternal(request, path, url);
            }
            return new Response('Not Found', {
                status: 404,
                headers: { [VERSION_HEADER]: API_VERSION },
            });
        }
        catch (error) {
            return this.handleError(error);
        }
    }
    // ---------------------------------------------------------------------------
    // Main API Handlers
    // ---------------------------------------------------------------------------
    async handleProduce(request) {
        // Validate request size from Content-Length header
        const contentLength = request.headers.get('Content-Length') ?? undefined;
        validateRequestSize(contentLength);
        // Parse and validate request body
        const rawBody = await request.json();
        const body = validateProduceRequest(rawBody);
        // Validate batch size
        validateBatchSize(body.messages);
        // Initialize if needed (includes topic name validation)
        await this.handlers.produce.initialize(body.topic, body.partition);
        // Produce messages
        const result = await this.handlers.produce.produce(body.messages);
        return jsonResponse(result);
    }
    async handleRead(url) {
        const startOffset = BigInt(url.searchParams.get('startOffset') ?? '0');
        const maxMessages = parseInt(url.searchParams.get('maxMessages') ?? '100', 10);
        const messages = await this.handlers.read.read(startOffset, maxMessages);
        return jsonResponse({ messages });
    }
    async handleMetadata() {
        const metadata = await this.handlers.read.getMetadata();
        return jsonResponse(metadata);
    }
    async handleFind(request) {
        // Parse and validate request body
        const rawBody = await request.json();
        const body = validateQueryRequest(rawBody);
        const messages = await this.handlers.read.find(body.filter, body.options);
        return jsonResponse({ messages });
    }
    async handleFlush() {
        await this.handlers.flush.flush();
        return jsonResponse({ success: true });
    }
    async handleQuery(request) {
        const rawBody = await request.json();
        const body = validateSQLQueryRequest(rawBody);
        const rows = await this.handlers.flush.executeQuery(body.query);
        return jsonResponse({ rows });
    }
    // ---------------------------------------------------------------------------
    // Internal Endpoint Handlers
    // ---------------------------------------------------------------------------
    async handleInternal(request, path, url) {
        const internal = this.handlers.internal;
        if (request.method === 'GET' && path === '/internal/schema') {
            return jsonResponse(internal.getSchemaInfo());
        }
        if (request.method === 'GET' && path === '/internal/journal-mode') {
            return jsonResponse({ journalMode: internal.getJournalMode() });
        }
        if (request.method === 'GET' && path === '/internal/sync-mode') {
            return jsonResponse({ synchronous: internal.getSyncMode() });
        }
        if (request.method === 'GET' && path === '/internal/indexes') {
            return jsonResponse({ indexes: internal.getIndexes() });
        }
        if (request.method === 'GET' && path === '/internal/sql-count') {
            return jsonResponse({ count: internal.getSqlCount() });
        }
        if (request.method === 'GET' && path === '/internal/table-info') {
            return jsonResponse(internal.getTableInfo());
        }
        if (request.method === 'GET' && path === '/internal/wal-status') {
            return jsonResponse(internal.getWalStatus());
        }
        if (request.method === 'POST' && path === '/internal/simulate-crash') {
            // Simulate crash - in Cloudflare DO, WAL is automatically persisted
            return jsonResponse({ success: true });
        }
        if (request.method === 'GET' && path === '/internal/transaction-mode') {
            return jsonResponse({ mode: internal.getTransactionMode() });
        }
        if (request.method === 'POST' && path === '/internal/insert-raw') {
            return jsonResponse({ error: 'Not implemented' }, { status: 400 });
        }
        if (request.method === 'GET' && path === '/internal/query-plan') {
            const startOffset = url.searchParams.get('startOffset') ?? '0';
            const maxMessages = url.searchParams.get('maxMessages') ?? '10';
            const plan = internal.getQueryPlan(startOffset, maxMessages);
            return jsonResponse({ plan });
        }
        if (request.method === 'GET' && path === '/internal/compaction-stats') {
            return jsonResponse(internal.getCompactionStats());
        }
        if (request.method === 'GET' && path === '/internal/wal-config') {
            return jsonResponse(internal.getWalConfig());
        }
        if (request.method === 'GET' && path === '/internal/alarm-status') {
            return jsonResponse(await internal.getAlarmStatus());
        }
        if (request.method === 'GET' && path === '/internal/state') {
            return jsonResponse(internal.getState());
        }
        if (request.method === 'GET' && path === '/internal/tables') {
            return jsonResponse({ tables: internal.getTables() });
        }
        if (request.method === 'GET' && path === '/internal/storage-type') {
            return jsonResponse({ storageType: internal.getStorageType() });
        }
        return new Response('Not Found', { status: 404 });
    }
    // ---------------------------------------------------------------------------
    // Error Handling
    // ---------------------------------------------------------------------------
    handleError(error) {
        // Return 400 for validation errors
        if (error instanceof ValidationError) {
            return Response.json({ error: error.message, code: 'VALIDATION_ERROR' }, { status: 400 });
        }
        // Return 400 for serialization errors (permanent, non-retryable)
        if (error instanceof SerializationError) {
            return Response.json({ error: error.message, code: 'SERIALIZATION_ERROR' }, { status: 400 });
        }
        this.logger.error('PartitionDO error', error);
        return Response.json({
            error: error instanceof Error ? error.message : 'Unknown error',
            code: 'INTERNAL_ERROR',
        }, { status: 500 });
    }
}
//# sourceMappingURL=http-router.js.map