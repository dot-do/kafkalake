/**
 * Tests for Dead Letter Queue (DLQ) support
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { DLQRouter, consumeWithDLQ } from '../../src/dlq/index.js'
import type { KafkaLakeMessage, DLQMessage } from '../../src/types.js'
import type { ProduceFn } from '../../src/dlq/index.js'

// Helper to create a mock message
function createMessage<T>(value: T, options?: {
  offset?: bigint
  partition?: number
  key?: string
  headers?: Record<string, string>
}): KafkaLakeMessage<T> {
  return {
    _offset: options?.offset ?? 0n,
    _ts: BigInt(Date.now()) * 1000000n,
    _partition: options?.partition ?? 0,
    _key: options?.key,
    _headers: options?.headers,
    _value: value,
  }
}

// Helper to create an async iterable from an array
async function* toAsyncIterable<T>(items: T[]): AsyncIterable<T> {
  for (const item of items) {
    yield item
  }
}

/**
 * Creates a trackable produce function for testing DLQ.
 */
interface ProduceCall {
  topic: string
  value: unknown
  key?: string
}

interface TrackableProduceFn {
  fn: ProduceFn
  calls: ProduceCall[]
  callCount: () => number
}

function createTrackableProduceFn(): TrackableProduceFn {
  const calls: ProduceCall[] = []

  const fn: ProduceFn = async (topic, value, key) => {
    calls.push({ topic, value, key })
    return { offset: 0n, partition: 0 }
  }

  return {
    fn,
    calls,
    callCount: () => calls.length,
  }
}

/**
 * Creates a trackable callback function for testing.
 */
interface TrackableCallback<T extends unknown[]> {
  fn: (...args: T) => void
  calls: T[]
  callCount: () => number
}

function createTrackableCallback<T extends unknown[]>(): TrackableCallback<T> {
  const calls: T[] = []

  const fn = (...args: T): void => {
    calls.push(args)
  }

  return {
    fn,
    calls,
    callCount: () => calls.length,
  }
}

describe('DLQRouter', () => {
  let produce: TrackableProduceFn
  let router: DLQRouter

  beforeEach(() => {
    produce = createTrackableProduceFn()
    router = new DLQRouter(
      { topic: 'test.dlq', maxRetries: 3, includeError: true },
      produce.fn
    )
  })

  describe('constructor', () => {
    it('should set default maxRetries to 3', () => {
      const r = new DLQRouter({ topic: 'dlq' }, produce.fn)
      expect(r.maxRetries).toBe(3)
    })

    it('should respect custom maxRetries', () => {
      const r = new DLQRouter({ topic: 'dlq', maxRetries: 5 }, produce.fn)
      expect(r.maxRetries).toBe(5)
    })

    it('should expose the DLQ topic name', () => {
      expect(router.topic).toBe('test.dlq')
    })
  })

  describe('getRetryCount', () => {
    it('should return 0 for unseen messages', () => {
      expect(router.getRetryCount('topic', 0, 0n)).toBe(0)
    })

    it('should track retry counts after handleFailure', async () => {
      const msg = createMessage({ data: 'test' })
      const error = new Error('Processing failed')

      await router.handleFailure(msg, 'source-topic', error)
      expect(router.getRetryCount('source-topic', 0, 0n)).toBe(1)

      await router.handleFailure(msg, 'source-topic', error)
      expect(router.getRetryCount('source-topic', 0, 0n)).toBe(2)
    })
  })

  describe('handleFailure', () => {
    it('should return true when retries remain', async () => {
      const msg = createMessage({ data: 'test' })
      const error = new Error('fail')

      const shouldRetry = await router.handleFailure(msg, 'topic', error)
      expect(shouldRetry).toBe(true)
      expect(produce.callCount()).toBe(0)
    })

    it('should return false and route to DLQ when retries exhausted', async () => {
      const msg = createMessage({ data: 'test' }, { offset: 42n, partition: 1 })
      const error = new Error('permanent failure')

      // First two attempts: should retry
      expect(await router.handleFailure(msg, 'orders', error)).toBe(true)
      expect(await router.handleFailure(msg, 'orders', error)).toBe(true)

      // Third attempt: should route to DLQ
      expect(await router.handleFailure(msg, 'orders', error)).toBe(false)
      expect(produce.callCount()).toBe(1)

      // Verify DLQ message shape
      const call = produce.calls[0]!
      expect(call.topic).toBe('test.dlq')
      const dlqMsg = call.value as DLQMessage
      expect(dlqMsg._originalTopic).toBe('orders')
      expect(dlqMsg._originalPartition).toBe(1)
      expect(dlqMsg._originalOffset).toBe(42n)
      expect(dlqMsg._dlqReason).toBe('permanent failure')
      expect(dlqMsg._retryCount).toBe(3)
      expect(dlqMsg._failedAt).toBeDefined()
      expect(dlqMsg._value).toEqual({ data: 'test' })
    })

    it('should clean up retry count after routing to DLQ', async () => {
      const msg = createMessage({ data: 'test' })
      const error = new Error('fail')

      await router.handleFailure(msg, 'topic', error)
      await router.handleFailure(msg, 'topic', error)
      await router.handleFailure(msg, 'topic', error)

      // Retry count should be cleaned up after DLQ routing
      expect(router.getRetryCount('topic', 0, 0n)).toBe(0)
    })

    it('should track separate retry counts for different messages', async () => {
      const msg1 = createMessage('a', { offset: 1n })
      const msg2 = createMessage('b', { offset: 2n })
      const error = new Error('fail')

      await router.handleFailure(msg1, 'topic', error)
      await router.handleFailure(msg2, 'topic', error)

      expect(router.getRetryCount('topic', 0, 1n)).toBe(1)
      expect(router.getRetryCount('topic', 0, 2n)).toBe(1)
    })

    it('should track separate retry counts for different topics', async () => {
      const msg = createMessage('data', { offset: 1n })
      const error = new Error('fail')

      await router.handleFailure(msg, 'topic-a', error)
      await router.handleFailure(msg, 'topic-b', error)

      expect(router.getRetryCount('topic-a', 0, 1n)).toBe(1)
      expect(router.getRetryCount('topic-b', 0, 1n)).toBe(1)
    })
  })

  describe('routeToDLQ', () => {
    it('should produce a message with error metadata', async () => {
      const msg = createMessage(
        { orderId: 'ord-123', amount: 99.99 },
        { offset: 10n, partition: 2, key: 'user-456' }
      )
      const error = new Error('Database timeout')
      error.stack = 'Error: Database timeout\n    at process (worker.js:10:5)'

      await router.routeToDLQ(msg, 'orders', error, 3)

      expect(produce.callCount()).toBe(1)
      const call = produce.calls[0]!
      expect(call.topic).toBe('test.dlq')
      expect(call.key).toBe('user-456')

      const dlqMsg = call.value as DLQMessage
      expect(dlqMsg._value).toEqual({ orderId: 'ord-123', amount: 99.99 })
      expect(dlqMsg._originalTopic).toBe('orders')
      expect(dlqMsg._originalPartition).toBe(2)
      expect(dlqMsg._originalOffset).toBe(10n)
      expect(dlqMsg._originalKey).toBe('user-456')
      expect(dlqMsg._dlqReason).toBe('Database timeout')
      expect(dlqMsg._retryCount).toBe(3)
      expect(dlqMsg._failedAt).toMatch(/^\d{4}-\d{2}-\d{2}T/)
    })

    it('should include error details when includeError is true', async () => {
      const msg = createMessage('test')
      const error = new Error('fail')
      error.stack = 'Error: fail\n    at test (test.js:1:1)'

      await router.routeToDLQ(msg, 'topic', error, 1)

      const dlqMsg = produce.calls[0]!.value as DLQMessage
      expect(dlqMsg._error).toBe('fail')
      expect(dlqMsg._errorStack).toBe('Error: fail\n    at test (test.js:1:1)')
    })

    it('should not include error details when includeError is false', async () => {
      const r = new DLQRouter({ topic: 'dlq', includeError: false }, produce.fn)
      const msg = createMessage('test')
      const error = new Error('fail')

      await r.routeToDLQ(msg, 'topic', error, 1)

      const dlqMsg = produce.calls[0]!.value as DLQMessage
      expect(dlqMsg._error).toBeUndefined()
      expect(dlqMsg._errorStack).toBeUndefined()
    })

    it('should include original headers when present', async () => {
      const msg = createMessage('test', {
        headers: { 'correlation-id': 'abc-123', 'content-type': 'application/json' },
      })

      await router.routeToDLQ(msg, 'topic', new Error('fail'), 1)

      const dlqMsg = produce.calls[0]!.value as DLQMessage
      expect(dlqMsg._originalHeaders).toEqual({
        'correlation-id': 'abc-123',
        'content-type': 'application/json',
      })
    })

    it('should not set _originalKey when key is absent', async () => {
      const msg = createMessage('test') // No key
      await router.routeToDLQ(msg, 'topic', new Error('fail'), 1)

      const call = produce.calls[0]!
      const dlqMsg = call.value as DLQMessage
      expect(dlqMsg._originalKey).toBeUndefined()
      expect(call.key).toBeUndefined()
    })
  })

  describe('clearRetryCount', () => {
    it('should clear retry count for a specific message', async () => {
      const msg = createMessage('test', { offset: 5n })
      await router.handleFailure(msg, 'topic', new Error('fail'))
      expect(router.getRetryCount('topic', 0, 5n)).toBe(1)

      router.clearRetryCount('topic', 0, 5n)
      expect(router.getRetryCount('topic', 0, 5n)).toBe(0)
    })
  })

  describe('clearAll', () => {
    it('should clear all tracked retry counts', async () => {
      const msg1 = createMessage('a', { offset: 1n })
      const msg2 = createMessage('b', { offset: 2n })
      const error = new Error('fail')

      await router.handleFailure(msg1, 'topic', error)
      await router.handleFailure(msg2, 'topic', error)
      expect(router.trackedMessageCount).toBe(2)

      router.clearAll()
      expect(router.trackedMessageCount).toBe(0)
      expect(router.getRetryCount('topic', 0, 1n)).toBe(0)
      expect(router.getRetryCount('topic', 0, 2n)).toBe(0)
    })
  })

  describe('trackedMessageCount', () => {
    it('should return 0 initially', () => {
      expect(router.trackedMessageCount).toBe(0)
    })

    it('should track the count of messages with retry state', async () => {
      const msg1 = createMessage('a', { offset: 1n })
      const msg2 = createMessage('b', { offset: 2n })
      const error = new Error('fail')

      await router.handleFailure(msg1, 'topic', error)
      expect(router.trackedMessageCount).toBe(1)

      await router.handleFailure(msg2, 'topic', error)
      expect(router.trackedMessageCount).toBe(2)
    })
  })

  describe('maxRetries=1', () => {
    it('should route to DLQ on first failure when maxRetries is 1', async () => {
      const r = new DLQRouter({ topic: 'dlq', maxRetries: 1 }, produce.fn)
      const msg = createMessage('test')

      const shouldRetry = await r.handleFailure(msg, 'topic', new Error('fail'))
      expect(shouldRetry).toBe(false)
      expect(produce.callCount()).toBe(1)
    })
  })
})

describe('consumeWithDLQ', () => {
  let produce: TrackableProduceFn
  let router: DLQRouter

  beforeEach(() => {
    produce = createTrackableProduceFn()
    router = new DLQRouter(
      { topic: 'test.dlq', maxRetries: 3, includeError: true },
      produce.fn
    )
  })

  it('should process all messages when handler succeeds', async () => {
    const messages = [
      createMessage('a', { offset: 0n }),
      createMessage('b', { offset: 1n }),
      createMessage('c', { offset: 2n }),
    ]
    const processed: string[] = []

    await consumeWithDLQ(
      toAsyncIterable(messages),
      'topic',
      async (msg) => {
        processed.push(msg._value as string)
      },
      router
    )

    expect(processed).toEqual(['a', 'b', 'c'])
    expect(produce.callCount()).toBe(0)
  })

  it('should route to DLQ after maxRetries failures', async () => {
    const messages = [
      createMessage('bad-msg', { offset: 0n }),
    ]

    await consumeWithDLQ(
      toAsyncIterable(messages),
      'source-topic',
      async () => {
        throw new Error('always fails')
      },
      router
    )

    // Should have produced to DLQ
    expect(produce.callCount()).toBe(1)
    const dlqMsg = produce.calls[0]!.value as DLQMessage
    expect(dlqMsg._originalTopic).toBe('source-topic')
    expect(dlqMsg._retryCount).toBe(3)
    expect(dlqMsg._dlqReason).toBe('always fails')
  })

  it('should retry before routing to DLQ', async () => {
    const messages = [createMessage('test', { offset: 0n })]
    let attempts = 0

    await consumeWithDLQ(
      toAsyncIterable(messages),
      'topic',
      async () => {
        attempts++
        throw new Error('fail')
      },
      router
    )

    // Should have attempted maxRetries times
    expect(attempts).toBe(3)
    expect(produce.callCount()).toBe(1)
  })

  it('should succeed if handler eventually succeeds within retries', async () => {
    const messages = [createMessage('test', { offset: 0n })]
    let attempts = 0

    await consumeWithDLQ(
      toAsyncIterable(messages),
      'topic',
      async () => {
        attempts++
        if (attempts < 3) {
          throw new Error('transient error')
        }
        // Succeeds on third attempt
      },
      router
    )

    expect(attempts).toBe(3)
    // Should NOT have produced to DLQ since it eventually succeeded
    expect(produce.callCount()).toBe(0)
  })

  it('should continue processing after DLQ routing', async () => {
    const messages = [
      createMessage('bad', { offset: 0n }),
      createMessage('good', { offset: 1n }),
    ]
    const processed: string[] = []

    await consumeWithDLQ(
      toAsyncIterable(messages),
      'topic',
      async (msg) => {
        if (msg._value === 'bad') {
          throw new Error('bad message')
        }
        processed.push(msg._value as string)
      },
      router
    )

    // First message should be DLQ'd, second should be processed
    expect(produce.callCount()).toBe(1)
    expect(processed).toEqual(['good'])
  })

  it('should call onDLQ callback when message is routed to DLQ', async () => {
    const messages = [createMessage('bad', { offset: 0n })]
    const onDLQ = createTrackableCallback<[KafkaLakeMessage<unknown>, Error, number]>()

    await consumeWithDLQ(
      toAsyncIterable(messages),
      'topic',
      async () => {
        throw new Error('fail')
      },
      router,
      { onDLQ: onDLQ.fn }
    )

    expect(onDLQ.callCount()).toBe(1)
    const [msg, error, retryCount] = onDLQ.calls[0]!
    expect(msg._value).toBe('bad')
    expect(error.message).toBe('fail')
    expect(retryCount).toBe(3)
  })

  it('should call onRetry callback for each retry attempt', async () => {
    const messages = [createMessage('test', { offset: 0n })]
    const onRetry = createTrackableCallback<[KafkaLakeMessage<unknown>, Error, number, number]>()

    await consumeWithDLQ(
      toAsyncIterable(messages),
      'topic',
      async () => {
        throw new Error('transient')
      },
      router,
      { onRetry: onRetry.fn }
    )

    // maxRetries=3, so 2 retries (onRetry called for attempts 1 and 2, not the final one)
    expect(onRetry.callCount()).toBe(2)

    const [msg1, error1, attempt1, maxRetries1] = onRetry.calls[0]!
    expect(msg1._value).toBe('test')
    expect(error1.message).toBe('transient')
    expect(attempt1).toBe(1)
    expect(maxRetries1).toBe(3)

    const [msg2, error2, attempt2, maxRetries2] = onRetry.calls[1]!
    expect(msg2._value).toBe('test')
    expect(error2.message).toBe('transient')
    expect(attempt2).toBe(2)
    expect(maxRetries2).toBe(3)
  })

  it('should handle non-Error throws gracefully', async () => {
    const messages = [createMessage('test', { offset: 0n })]

    await consumeWithDLQ(
      toAsyncIterable(messages),
      'topic',
      async () => {
        throw 'string error'  // eslint-disable-line no-throw-literal
      },
      router
    )

    expect(produce.callCount()).toBe(1)
    const dlqMsg = produce.calls[0]!.value as DLQMessage
    expect(dlqMsg._dlqReason).toBe('string error')
  })

  it('should handle empty message stream', async () => {
    const processed: unknown[] = []

    await consumeWithDLQ(
      toAsyncIterable([]),
      'topic',
      async (msg) => {
        processed.push(msg._value)
      },
      router
    )

    expect(processed).toEqual([])
    expect(produce.callCount()).toBe(0)
  })

  it('should work with maxRetries=1 (no retries, immediate DLQ)', async () => {
    const r = new DLQRouter({ topic: 'dlq', maxRetries: 1, includeError: false }, produce.fn)
    const messages = [createMessage('test', { offset: 0n })]
    let attempts = 0

    await consumeWithDLQ(
      toAsyncIterable(messages),
      'topic',
      async () => {
        attempts++
        throw new Error('fail')
      },
      r
    )

    expect(attempts).toBe(1)
    expect(produce.callCount()).toBe(1)
  })

  it('should process mixed success and failure messages', async () => {
    const messages = [
      createMessage('ok-1', { offset: 0n }),
      createMessage('fail-1', { offset: 1n }),
      createMessage('ok-2', { offset: 2n }),
      createMessage('fail-2', { offset: 3n }),
      createMessage('ok-3', { offset: 4n }),
    ]
    const processed: string[] = []

    await consumeWithDLQ(
      toAsyncIterable(messages),
      'topic',
      async (msg) => {
        const val = msg._value as string
        if (val.startsWith('fail')) {
          throw new Error(`${val} failed`)
        }
        processed.push(val)
      },
      router
    )

    expect(processed).toEqual(['ok-1', 'ok-2', 'ok-3'])
    expect(produce.callCount()).toBe(2) // Two messages routed to DLQ
  })
})
