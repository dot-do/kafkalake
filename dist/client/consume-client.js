/**
 * KafkaLake Consume Client Module
 *
 * Handles consumeStream(), consume iterator creation, and related functionality.
 */
import { noopLogger } from '../logging/index.js';
import { ConsumerError, CircuitBreakerOpenError, createErrorFromResponse, wrapError, } from '../errors.js';
import { encodeTopicForUrl } from '../validation.js';
import { fetchWithRetry, getRemoteCircuitBreaker, } from '../utils/retry.js';
import { createConsumeIterator } from './consume-iterator.js';
import { VERSION_HEADER, API_VERSION, } from '../api/index.js';
/**
 * Helper to handle remote fetch errors and wrap them as ConsumerError
 * Protected by circuit breaker for the endpoint
 */
export async function handleRemoteFetch(endpoint, apiKey, retryConfig, url, options, context, processResponse) {
    const circuitBreaker = getRemoteCircuitBreaker(endpoint);
    try {
        return await circuitBreaker.execute(async () => {
            const response = await fetchWithRetry(url, options, retryConfig);
            return await processResponse(response);
        });
    }
    catch (error) {
        // Don't wrap CircuitBreakerOpenError - let it propagate
        if (error instanceof CircuitBreakerOpenError) {
            throw error;
        }
        throw wrapError(error, ConsumerError, context);
    }
}
/**
 * Create a consume iterator for remote endpoints
 */
export function createRemoteConsumeIterator(topic, config, endpoint, apiKey, retryConfig, logger = noopLogger) {
    const apiKeyHeader = {
        [VERSION_HEADER]: API_VERSION,
        ...(apiKey && { Authorization: `Bearer ${apiKey}` }),
    };
    return createConsumeIterator(topic, config, async (topic, startOffset, maxMessages) => {
        const encodedTopic = encodeTopicForUrl(topic);
        const url = `${endpoint}/topics/${encodedTopic}/messages?offset=${startOffset}&limit=${maxMessages}`;
        return handleRemoteFetch(endpoint, apiKey, retryConfig, url, { headers: apiKeyHeader }, 'Failed to fetch messages', async (response) => {
            const data = await response.json();
            return data.messages;
        });
    }, async (topic) => {
        const encodedTopic = encodeTopicForUrl(topic);
        const url = `${endpoint}/topics/${encodedTopic}/watermark`;
        return handleRemoteFetch(endpoint, apiKey, retryConfig, url, { headers: apiKeyHeader }, 'Failed to get watermark', async (response) => {
            const data = await response.json();
            return BigInt(data.highWatermark);
        });
    }, async (groupId) => {
        const encodedTopic = encodeTopicForUrl(topic);
        const encodedGroupId = encodeURIComponent(groupId);
        const url = `${endpoint}/consumer-groups/${encodedGroupId}/offsets/${encodedTopic}`;
        try {
            // Special handling for 404 (group not found) - this is not an error
            const response = await fetch(url, { headers: apiKeyHeader });
            if (response.status === 404) {
                return undefined;
            }
            if (!response.ok) {
                throw createErrorFromResponse(response, 'Failed to load consumer group');
            }
            const data = await response.json();
            return BigInt(data.offset);
        }
        catch (error) {
            throw wrapError(error, ConsumerError, 'Failed to load consumer group');
        }
    }, async (groupId, offset) => {
        const encodedTopic = encodeTopicForUrl(topic);
        const encodedGroupId = encodeURIComponent(groupId);
        const url = `${endpoint}/consumer-groups/${encodedGroupId}/offsets/${encodedTopic}`;
        await handleRemoteFetch(endpoint, apiKey, retryConfig, url, {
            method: 'PUT',
            headers: {
                'Content-Type': 'application/json',
                ...apiKeyHeader,
            },
            body: JSON.stringify({ offset: offset.toString() }),
        }, 'Failed to save consumer group', async () => undefined);
    }, logger);
}
//# sourceMappingURL=consume-client.js.map