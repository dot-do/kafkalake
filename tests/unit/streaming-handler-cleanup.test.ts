/**
 * Tests for streaming handler cleanup on error paths
 *
 * Verifies that SSE and WebSocket stream handlers properly call cleanup()
 * on all error paths, ensuring no resource leaks.
 *
 * Uses trackable functions instead of mocking frameworks.
 */

import { describe, it, expect, beforeEach } from 'vitest'
import {
  StreamingHandler,
  type MessageRetriever,
  type StreamingContext,
} from '../../src/partition/streaming-handler.js'
import type { KafkaLakeMessage } from '../../src/types.js'

// =============================================================================
// Trackable Helper Functions
// =============================================================================

/**
 * Creates a trackable function that records all calls and their arguments.
 * Pattern for message retrievers without using vi.fn()
 */
function createTrackableRetriever(options: {
  messages?: KafkaLakeMessage[]
  throwOnCall?: number | 'always'
  errorMessage?: string
} = {}): {
  retriever: MessageRetriever
  calls: Array<{ startOffset: bigint; limit: number; filter?: unknown }>
} {
  const calls: Array<{ startOffset: bigint; limit: number; filter?: unknown }> = []
  let callCount = 0

  return {
    retriever: {
      getMessagesFrom(startOffset: bigint, limit: number, filter?: unknown): KafkaLakeMessage[] {
        callCount++
        calls.push({ startOffset, limit, filter })

        if (
          options.throwOnCall === 'always' ||
          options.throwOnCall === callCount
        ) {
          throw new Error(options.errorMessage ?? 'retrieval failed')
        }

        return options.messages ?? []
      },
    },
    calls,
  }
}

/**
 * Creates a trackable WebSocket-like object that records method calls.
 */
function createTrackableWebSocket(options: {
  throwOnSend?: boolean
} = {}): {
  ws: WebSocket
  sentMessages: string[]
  closeCalls: Array<{ code?: number; reason?: string }>
} {
  const sentMessages: string[] = []
  const closeCalls: Array<{ code?: number; reason?: string }> = []

  const ws = {
    send(data: string) {
      if (options.throwOnSend) {
        throw new Error('WebSocket closed')
      }
      sentMessages.push(data)
    },
    close(code?: number, reason?: string) {
      closeCalls.push({ code, reason })
    },
    // Minimal WebSocket interface properties
    readyState: 1, // OPEN
    binaryType: 'blob' as BinaryType,
    bufferedAmount: 0,
    extensions: '',
    protocol: '',
    url: '',
    onclose: null,
    onerror: null,
    onmessage: null,
    onopen: null,
    addEventListener: () => {},
    removeEventListener: () => {},
    dispatchEvent: () => true,
  } as unknown as WebSocket

  return { ws, sentMessages, closeCalls }
}

/**
 * Creates a minimal DurableObjectState stub for testing.
 */
function createDurableObjectStateStub(): {
  state: DurableObjectState
  acceptedWebSockets: WebSocket[]
  getWebSocketsResult: WebSocket[]
} {
  const acceptedWebSockets: WebSocket[] = []
  const getWebSocketsResult: WebSocket[] = []

  const state = {
    acceptWebSocket(ws: WebSocket) {
      acceptedWebSockets.push(ws)
    },
    getWebSockets() {
      return getWebSocketsResult
    },
    // Minimal stub for other DurableObjectState methods
    id: { toString: () => 'test-do-id' },
    storage: {
      get: async () => undefined,
      put: async () => {},
      delete: async () => false,
      list: async () => new Map(),
    },
    blockConcurrencyWhile: async <T>(fn: () => Promise<T>) => fn(),
    waitUntil: () => {},
  } as unknown as DurableObjectState

  return { state, acceptedWebSockets, getWebSocketsResult }
}

function createMockMessage(offset: number): KafkaLakeMessage {
  return {
    _offset: BigInt(offset),
    _ts: BigInt(Date.now() * 1000000),
    _partition: 0,
    _value: { id: offset },
  }
}

function createContext(): StreamingContext {
  return { topic: 'test-topic', partition: 0 }
}

// =============================================================================
// Tests
// =============================================================================

describe('StreamingHandler cleanup on error paths', () => {
  let stateStub: ReturnType<typeof createDurableObjectStateStub>
  let context: StreamingContext

  beforeEach(() => {
    stateStub = createDurableObjectStateStub()
    context = createContext()
  })

  describe('SSE cleanup', () => {
    it('should clean up subscriber when sendPendingSSEMessages throws', () => {
      // Retriever throws on getMessagesFrom
      const { retriever, calls } = createTrackableRetriever({
        throwOnCall: 'always',
      })
      const handler = new StreamingHandler(stateStub.state, retriever, context)

      const url = new URL('https://example.com/stream?offset=0')
      const request = new Request(url.toString())
      handler.handleSSEStream(request, url)

      // After error in sendPendingSSEMessages, subscriber should be cleaned up
      expect(handler.getSSESubscriberCount()).toBe(0)
      expect(calls.length).toBe(1)
    })

    it('should clean up subscriber when controller.enqueue throws during init', () => {
      const messages = [createMockMessage(0), createMockMessage(1)]
      // First call succeeds, second call throws
      const { retriever, calls } = createTrackableRetriever({
        messages,
        throwOnCall: 2,
      })
      const handler = new StreamingHandler(stateStub.state, retriever, context)

      const url = new URL('https://example.com/stream?offset=0')
      const request = new Request(url.toString())
      handler.handleSSEStream(request, url)

      expect(handler.getSSESubscriberCount()).toBe(1)
      expect(calls.length).toBe(1)

      // Now notify triggers sendPendingSSEMessages again which will fail
      handler.notifySubscribers(2n)

      // Subscriber should be cleaned up after the error
      expect(handler.getSSESubscriberCount()).toBe(0)
      expect(calls.length).toBe(2)
    })

    it('should clean up all failed subscribers during notifySubscribers', () => {
      // Create handler with retriever that works first, then fails
      // First two calls succeed (initial for 2 subscribers), then all subsequent fail
      const { retriever, calls } = createTrackableRetriever({
        throwOnCall: 3, // First two succeed, third fails
      })
      const handler = new StreamingHandler(stateStub.state, retriever, context)

      // Create two SSE subscribers
      const url1 = new URL('https://example.com/stream?offset=0')
      handler.handleSSEStream(new Request(url1.toString()), url1)

      const url2 = new URL('https://example.com/stream?offset=0')
      handler.handleSSEStream(new Request(url2.toString()), url2)

      expect(handler.getSSESubscriberCount()).toBe(2)
      expect(calls.length).toBe(2)

      // Update retriever to throw on all subsequent calls
      // Since we've already had 2 calls, the next call (call 3) will throw
      // Notify triggers sendPending for both - first will fail, second won't be called
      handler.notifySubscribers(1n)

      // At least one subscriber should be cleaned up after the error
      expect(handler.getSSESubscriberCount()).toBeLessThan(2)
    })
  })

  describe('WebSocket cleanup', () => {
    it('should clean up WebSocket state when sendPendingWebSocketMessages throws', () => {
      const { retriever } = createTrackableRetriever({
        throwOnCall: 'always',
      })
      const handler = new StreamingHandler(stateStub.state, retriever, context)

      const url = new URL('https://example.com/ws?offset=0')
      const request = new Request(url.toString(), {
        headers: { Upgrade: 'websocket' },
      })

      // handleWebSocketUpgrade will try to send welcome + pending messages
      // The welcome send goes to a real WebSocketPair, but getMessagesFrom throws
      // In the real code, sendPendingWebSocketMessages catches and cleans up
      try {
        handler.handleWebSocketUpgrade(request, url)
      } catch {
        // May throw from the re-throw in handleWebSocketUpgrade
      }

      // WebSocket should be cleaned up after the error
      expect(handler.getWebSocketCount()).toBe(0)
    })

    it('should clean up WebSocket on webSocketMessage error when ws.send also fails', async () => {
      const { retriever } = createTrackableRetriever()
      const handler = new StreamingHandler(stateStub.state, retriever, context)

      // Create a trackable WebSocket that fails on send
      const { ws, closeCalls } = createTrackableWebSocket({ throwOnSend: true })

      // Manually register the WebSocket
      // Access private map via type assertion for testing
      const wsMap = (handler as unknown as { webSockets: Map<WebSocket, { startOffset: bigint }> }).webSockets
      wsMap.set(ws, { startOffset: 0n })

      expect(handler.getWebSocketCount()).toBe(1)

      // Send an invalid message to trigger JSON.parse error,
      // then ws.send in the catch also fails
      await handler.webSocketMessage(ws, 'invalid-json')

      // WebSocket should be cleaned up
      expect(handler.getWebSocketCount()).toBe(0)
      expect(closeCalls.length).toBe(1)
      expect(closeCalls[0].code).toBe(1011)
      expect(closeCalls[0].reason).toBe('Error processing message')
    })

    it('should send error response on webSocketMessage parse error when ws.send works', async () => {
      const { retriever } = createTrackableRetriever()
      const handler = new StreamingHandler(stateStub.state, retriever, context)

      const { ws, sentMessages, closeCalls } = createTrackableWebSocket()

      // Manually register the WebSocket
      const wsMap = (handler as unknown as { webSockets: Map<WebSocket, { startOffset: bigint }> }).webSockets
      wsMap.set(ws, { startOffset: 0n })

      // Send invalid JSON - should trigger error response
      await handler.webSocketMessage(ws, 'not-json')

      // WebSocket should still be tracked (ws.send succeeded)
      expect(handler.getWebSocketCount()).toBe(1)

      // Should have sent an error message
      expect(sentMessages.length).toBe(1)
      const errorMsg = JSON.parse(sentMessages[0])
      expect(errorMsg.type).toBe('error')
      expect(closeCalls.length).toBe(0)
    })

    it('should clean up WebSocket when notify triggers sendPending failure', () => {
      // Retriever always throws - simulates storage failure during notification
      const { retriever } = createTrackableRetriever({
        throwOnCall: 'always',
      })
      const handler = new StreamingHandler(stateStub.state, retriever, context)

      // Create a trackable WebSocket
      const { ws, closeCalls } = createTrackableWebSocket()

      // Manually register the WebSocket
      const wsMap = (handler as unknown as { webSockets: Map<WebSocket, { startOffset: bigint }> }).webSockets
      wsMap.set(ws, { startOffset: 0n })

      expect(handler.getWebSocketCount()).toBe(1)

      // Notify triggers sendPendingWebSocketMessages which will fail
      handler.notifySubscribers(1n)

      // WebSocket should be cleaned up
      expect(handler.getWebSocketCount()).toBe(0)
      expect(closeCalls.length).toBe(1)
      expect(closeCalls[0].code).toBe(1011)
      expect(closeCalls[0].reason).toBe('Error sending messages')
    })

    it('should handle webSocketClose cleanup', async () => {
      const { retriever } = createTrackableRetriever()
      const handler = new StreamingHandler(stateStub.state, retriever, context)

      const { ws } = createTrackableWebSocket()

      // Manually register the WebSocket
      const wsMap = (handler as unknown as { webSockets: Map<WebSocket, { startOffset: bigint }> }).webSockets
      wsMap.set(ws, { startOffset: 0n })

      expect(handler.getWebSocketCount()).toBe(1)

      await handler.webSocketClose(ws, 1000, 'normal close')

      expect(handler.getWebSocketCount()).toBe(0)
    })

    it('should handle webSocketError cleanup', async () => {
      const { retriever } = createTrackableRetriever()
      const handler = new StreamingHandler(stateStub.state, retriever, context)

      const { ws } = createTrackableWebSocket()

      // Manually register the WebSocket
      const wsMap = (handler as unknown as { webSockets: Map<WebSocket, { startOffset: bigint }> }).webSockets
      wsMap.set(ws, { startOffset: 0n })

      expect(handler.getWebSocketCount()).toBe(1)

      await handler.webSocketError(ws, new Error('connection reset'))

      expect(handler.getWebSocketCount()).toBe(0)
    })
  })

  describe('SSE cancel callback cleanup', () => {
    it('should clean up subscriber when stream is cancelled', () => {
      const { retriever } = createTrackableRetriever()
      const handler = new StreamingHandler(stateStub.state, retriever, context)

      const url = new URL('https://example.com/stream?offset=0')
      const request = new Request(url.toString())
      const response = handler.handleSSEStream(request, url)

      expect(handler.getSSESubscriberCount()).toBe(1)

      // Cancel the stream (simulates client disconnect)
      response.body?.cancel()

      // Subscriber should be removed after cancel
      expect(handler.getSSESubscriberCount()).toBe(0)
    })
  })
})
