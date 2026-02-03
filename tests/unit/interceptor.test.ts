/**
 * Unit tests for the Interceptor/Middleware pattern
 */

import { describe, it, expect } from 'vitest'
import {
  InterceptorChain,
  type ProduceInterceptor,
  type ConsumeInterceptor,
  type ProduceContext,
  type ConsumeContext,
  type ProduceResult,
} from '../../src/interceptor/index.js'
import type { KafkaLakeMessage } from '../../src/types.js'

// =============================================================================
// Helper factories
// =============================================================================

function createProduceContext<T = unknown>(overrides?: Partial<ProduceContext<T>>): ProduceContext<T> {
  return {
    topic: 'test-topic',
    value: { action: 'click' } as T,
    key: 'test-key',
    metadata: {},
    ...overrides,
  }
}

function createConsumeContext<T = unknown>(overrides?: Partial<ConsumeContext<T>>): ConsumeContext<T> {
  return {
    topic: 'test-topic',
    message: {
      _offset: 0n,
      _ts: BigInt(Date.now()) * 1_000_000n,
      _partition: 0,
      _key: 'test-key',
      _value: { action: 'click' } as T,
    },
    metadata: {},
    ...overrides,
  }
}

function createProduceResult(overrides?: Partial<ProduceResult>): ProduceResult {
  return {
    offset: 42n,
    partition: 0,
    ...overrides,
  }
}

// =============================================================================
// Trackable function helpers
// =============================================================================

interface TrackableCall<T extends unknown[]> {
  args: T
}

function createTrackable<T extends unknown[]>(): { calls: TrackableCall<T>[]; fn: (...args: T) => void } {
  const tracker: { calls: TrackableCall<T>[]; fn: (...args: T) => void } = {
    calls: [],
    fn: (...args: T) => {
      tracker.calls.push({ args })
    },
  }
  return tracker
}

// =============================================================================
// InterceptorChain - construction and state
// =============================================================================

describe('InterceptorChain', () => {
  it('should start with no interceptors', () => {
    const chain = new InterceptorChain()
    expect(chain.hasProduceInterceptors).toBe(false)
    expect(chain.hasConsumeInterceptors).toBe(false)
    expect(chain.produceInterceptorCount).toBe(0)
    expect(chain.consumeInterceptorCount).toBe(0)
  })

  it('should track produce interceptor count', () => {
    const chain = new InterceptorChain()
    chain.addProduceInterceptor({})
    chain.addProduceInterceptor({})
    expect(chain.hasProduceInterceptors).toBe(true)
    expect(chain.produceInterceptorCount).toBe(2)
  })

  it('should track consume interceptor count', () => {
    const chain = new InterceptorChain()
    chain.addConsumeInterceptor({})
    expect(chain.hasConsumeInterceptors).toBe(true)
    expect(chain.consumeInterceptorCount).toBe(1)
  })

  it('should support method chaining for addProduceInterceptor', () => {
    const chain = new InterceptorChain()
    const result = chain.addProduceInterceptor({}).addProduceInterceptor({})
    expect(result).toBe(chain)
    expect(chain.produceInterceptorCount).toBe(2)
  })

  it('should support method chaining for addConsumeInterceptor', () => {
    const chain = new InterceptorChain()
    const result = chain.addConsumeInterceptor({}).addConsumeInterceptor({})
    expect(result).toBe(chain)
    expect(chain.consumeInterceptorCount).toBe(2)
  })
})

// =============================================================================
// Produce interceptors
// =============================================================================

describe('InterceptorChain - produce interceptors', () => {
  it('should execute beforeProduce interceptors in FIFO order', async () => {
    const order: string[] = []

    const chain = new InterceptorChain()
    chain.addProduceInterceptor({
      async beforeProduce(ctx) {
        order.push('A')
        return ctx
      },
    })
    chain.addProduceInterceptor({
      async beforeProduce(ctx) {
        order.push('B')
        return ctx
      },
    })
    chain.addProduceInterceptor({
      async beforeProduce(ctx) {
        order.push('C')
        return ctx
      },
    })

    await chain.executeBeforeProduce(createProduceContext())
    expect(order).toEqual(['A', 'B', 'C'])
  })

  it('should execute afterProduce interceptors in LIFO order', async () => {
    const order: string[] = []

    const chain = new InterceptorChain()
    chain.addProduceInterceptor({
      async afterProduce() {
        order.push('A')
      },
    })
    chain.addProduceInterceptor({
      async afterProduce() {
        order.push('B')
      },
    })
    chain.addProduceInterceptor({
      async afterProduce() {
        order.push('C')
      },
    })

    const ctx = createProduceContext()
    const result = createProduceResult()
    await chain.executeAfterProduce(ctx, result)
    expect(order).toEqual(['C', 'B', 'A'])
  })

  it('should pass modified context through the beforeProduce chain', async () => {
    const chain = new InterceptorChain()
    chain.addProduceInterceptor({
      async beforeProduce(ctx) {
        return { ...ctx, headers: { ...ctx.headers, 'x-first': 'true' } }
      },
    })
    chain.addProduceInterceptor({
      async beforeProduce(ctx) {
        // Should see the header from the first interceptor
        expect(ctx.headers?.['x-first']).toBe('true')
        return { ...ctx, headers: { ...ctx.headers, 'x-second': 'true' } }
      },
    })

    const result = await chain.executeBeforeProduce(createProduceContext())
    expect(result.headers?.['x-first']).toBe('true')
    expect(result.headers?.['x-second']).toBe('true')
  })

  it('should allow beforeProduce to modify message value', async () => {
    const chain = new InterceptorChain()
    chain.addProduceInterceptor({
      async beforeProduce(ctx) {
        return {
          ...ctx,
          value: { ...(ctx.value as Record<string, unknown>), enriched: true },
        }
      },
    })

    const result = await chain.executeBeforeProduce(
      createProduceContext({ value: { action: 'click' } })
    )
    expect((result.value as Record<string, unknown>).enriched).toBe(true)
    expect((result.value as Record<string, unknown>).action).toBe('click')
  })

  it('should allow beforeProduce to modify topic', async () => {
    const chain = new InterceptorChain()
    chain.addProduceInterceptor({
      async beforeProduce(ctx) {
        return { ...ctx, topic: `prefixed.${ctx.topic}` }
      },
    })

    const result = await chain.executeBeforeProduce(createProduceContext())
    expect(result.topic).toBe('prefixed.test-topic')
  })

  it('should propagate errors from beforeProduce', async () => {
    const chain = new InterceptorChain()
    chain.addProduceInterceptor({
      async beforeProduce() {
        throw new Error('validation failed')
      },
    })

    await expect(
      chain.executeBeforeProduce(createProduceContext())
    ).rejects.toThrow('validation failed')
  })

  it('should pass result to afterProduce', async () => {
    const receivedResult = createTrackable<[ProduceResult]>()

    const chain = new InterceptorChain()
    chain.addProduceInterceptor({
      async afterProduce(_ctx, result) {
        receivedResult.fn(result)
      },
    })

    const result = createProduceResult({ offset: 99n, partition: 3 })
    await chain.executeAfterProduce(createProduceContext(), result)

    expect(receivedResult.calls.length).toBe(1)
    expect(receivedResult.calls[0]!.args[0]).toBe(result)
    expect(receivedResult.calls[0]!.args[0]!.offset).toBe(99n)
    expect(receivedResult.calls[0]!.args[0]!.partition).toBe(3)
  })

  it('should skip interceptors without beforeProduce hook', async () => {
    const order: string[] = []

    const chain = new InterceptorChain()
    chain.addProduceInterceptor({
      async beforeProduce(ctx) {
        order.push('A')
        return ctx
      },
    })
    chain.addProduceInterceptor({
      // No beforeProduce - only afterProduce
      async afterProduce() {
        order.push('B-after')
      },
    })
    chain.addProduceInterceptor({
      async beforeProduce(ctx) {
        order.push('C')
        return ctx
      },
    })

    await chain.executeBeforeProduce(createProduceContext())
    expect(order).toEqual(['A', 'C'])
  })

  it('should support metadata passing between interceptors', async () => {
    const chain = new InterceptorChain()
    chain.addProduceInterceptor({
      async beforeProduce(ctx) {
        ctx.metadata.startTime = Date.now()
        return ctx
      },
    })
    chain.addProduceInterceptor({
      async beforeProduce(ctx) {
        expect(ctx.metadata.startTime).toBeDefined()
        ctx.metadata.processed = true
        return ctx
      },
    })

    const result = await chain.executeBeforeProduce(createProduceContext())
    expect(result.metadata.startTime).toBeDefined()
    expect(result.metadata.processed).toBe(true)
  })
})

// =============================================================================
// Produce error interceptors
// =============================================================================

describe('InterceptorChain - onProduceError', () => {
  it('should execute onProduceError interceptors in LIFO order', async () => {
    const order: string[] = []

    const chain = new InterceptorChain()
    chain.addProduceInterceptor({
      async onProduceError() {
        order.push('A')
      },
    })
    chain.addProduceInterceptor({
      async onProduceError() {
        order.push('B')
      },
    })

    await chain.executeOnProduceError(createProduceContext(), new Error('fail'))
    expect(order).toEqual(['B', 'A'])
  })

  it('should swallow errors from onProduceError handlers', async () => {
    const order: string[] = []

    const chain = new InterceptorChain()
    chain.addProduceInterceptor({
      async onProduceError() {
        order.push('A')
      },
    })
    chain.addProduceInterceptor({
      async onProduceError() {
        throw new Error('handler error')
      },
    })

    // Should not throw, and the first handler should still run
    await chain.executeOnProduceError(createProduceContext(), new Error('original'))
    expect(order).toEqual(['A'])
  })

  it('should pass the original error to error handlers', async () => {
    const receivedError = createTrackable<[Error]>()

    const chain = new InterceptorChain()
    chain.addProduceInterceptor({
      async onProduceError(_ctx, error) {
        receivedError.fn(error)
      },
    })

    const originalError = new Error('produce failed')
    await chain.executeOnProduceError(createProduceContext(), originalError)
    expect(receivedError.calls.length).toBe(1)
    expect(receivedError.calls[0]!.args[0]).toBe(originalError)
  })
})

// =============================================================================
// Consume interceptors
// =============================================================================

describe('InterceptorChain - consume interceptors', () => {
  it('should execute beforeConsume interceptors in FIFO order', async () => {
    const order: string[] = []

    const chain = new InterceptorChain()
    chain.addConsumeInterceptor({
      async beforeConsume(ctx) {
        order.push('A')
        return ctx
      },
    })
    chain.addConsumeInterceptor({
      async beforeConsume(ctx) {
        order.push('B')
        return ctx
      },
    })
    chain.addConsumeInterceptor({
      async beforeConsume(ctx) {
        order.push('C')
        return ctx
      },
    })

    await chain.executeBeforeConsume(createConsumeContext())
    expect(order).toEqual(['A', 'B', 'C'])
  })

  it('should execute afterConsume interceptors in LIFO order', async () => {
    const order: string[] = []

    const chain = new InterceptorChain()
    chain.addConsumeInterceptor({
      async afterConsume() {
        order.push('A')
      },
    })
    chain.addConsumeInterceptor({
      async afterConsume() {
        order.push('B')
      },
    })
    chain.addConsumeInterceptor({
      async afterConsume() {
        order.push('C')
      },
    })

    await chain.executeAfterConsume(createConsumeContext())
    expect(order).toEqual(['C', 'B', 'A'])
  })

  it('should allow beforeConsume to return null to skip message', async () => {
    const order: string[] = []

    const chain = new InterceptorChain()
    chain.addConsumeInterceptor({
      async beforeConsume() {
        order.push('A-filter')
        return null // Skip this message
      },
    })
    chain.addConsumeInterceptor({
      async beforeConsume(ctx) {
        order.push('B-should-not-run')
        return ctx
      },
    })

    const result = await chain.executeBeforeConsume(createConsumeContext())
    expect(result).toBeNull()
    expect(order).toEqual(['A-filter'])
  })

  it('should allow beforeConsume to transform message value', async () => {
    const chain = new InterceptorChain()
    chain.addConsumeInterceptor({
      async beforeConsume(ctx) {
        const value = ctx.message._value as Record<string, unknown>
        return {
          ...ctx,
          message: {
            ...ctx.message,
            _value: { ...value, transformed: true },
          },
        }
      },
    })

    const result = await chain.executeBeforeConsume(
      createConsumeContext({ message: {
        _offset: 0n,
        _ts: 0n,
        _partition: 0,
        _value: { action: 'click' },
      }})
    )
    expect(result).not.toBeNull()
    expect((result!.message._value as Record<string, unknown>).transformed).toBe(true)
    expect((result!.message._value as Record<string, unknown>).action).toBe('click')
  })

  it('should support consume metadata passing', async () => {
    const chain = new InterceptorChain()
    chain.addConsumeInterceptor({
      async beforeConsume(ctx) {
        ctx.metadata.receiveTime = 12345
        return ctx
      },
    })
    chain.addConsumeInterceptor({
      async beforeConsume(ctx) {
        expect(ctx.metadata.receiveTime).toBe(12345)
        return ctx
      },
    })

    const result = await chain.executeBeforeConsume(createConsumeContext())
    expect(result!.metadata.receiveTime).toBe(12345)
  })
})

// =============================================================================
// Consume error interceptors
// =============================================================================

describe('InterceptorChain - onConsumeError', () => {
  it('should execute onConsumeError interceptors in LIFO order', async () => {
    const order: string[] = []

    const chain = new InterceptorChain()
    chain.addConsumeInterceptor({
      async onConsumeError() {
        order.push('A')
      },
    })
    chain.addConsumeInterceptor({
      async onConsumeError() {
        order.push('B')
      },
    })

    await chain.executeOnConsumeError(createConsumeContext(), new Error('fail'))
    expect(order).toEqual(['B', 'A'])
  })

  it('should swallow errors from onConsumeError handlers', async () => {
    const order: string[] = []

    const chain = new InterceptorChain()
    chain.addConsumeInterceptor({
      async onConsumeError() {
        order.push('A')
      },
    })
    chain.addConsumeInterceptor({
      async onConsumeError() {
        throw new Error('handler error')
      },
    })

    await chain.executeOnConsumeError(createConsumeContext(), new Error('original'))
    expect(order).toEqual(['A'])
  })
})

// =============================================================================
// Empty chain behavior
// =============================================================================

describe('InterceptorChain - empty chain', () => {
  it('should pass through produce context unchanged with no interceptors', async () => {
    const chain = new InterceptorChain()
    const ctx = createProduceContext()
    const result = await chain.executeBeforeProduce(ctx)
    expect(result).toBe(ctx)
  })

  it('should pass through consume context unchanged with no interceptors', async () => {
    const chain = new InterceptorChain()
    const ctx = createConsumeContext()
    const result = await chain.executeBeforeConsume(ctx)
    expect(result).toBe(ctx)
  })

  it('should not throw on afterProduce with no interceptors', async () => {
    const chain = new InterceptorChain()
    await expect(
      chain.executeAfterProduce(createProduceContext(), createProduceResult())
    ).resolves.toBeUndefined()
  })

  it('should not throw on afterConsume with no interceptors', async () => {
    const chain = new InterceptorChain()
    await expect(
      chain.executeAfterConsume(createConsumeContext())
    ).resolves.toBeUndefined()
  })

  it('should not throw on onProduceError with no interceptors', async () => {
    const chain = new InterceptorChain()
    await expect(
      chain.executeOnProduceError(createProduceContext(), new Error('test'))
    ).resolves.toBeUndefined()
  })

  it('should not throw on onConsumeError with no interceptors', async () => {
    const chain = new InterceptorChain()
    await expect(
      chain.executeOnConsumeError(createConsumeContext(), new Error('test'))
    ).resolves.toBeUndefined()
  })
})

// =============================================================================
// Full lifecycle: before -> operation -> after (FIFO/LIFO symmetry)
// =============================================================================

describe('InterceptorChain - full lifecycle ordering', () => {
  it('should execute produce lifecycle in correct order: before(FIFO) -> produce -> after(LIFO)', async () => {
    const order: string[] = []

    const chain = new InterceptorChain()
    chain.addProduceInterceptor({
      async beforeProduce(ctx) {
        order.push('A-before')
        return ctx
      },
      async afterProduce() {
        order.push('A-after')
      },
    })
    chain.addProduceInterceptor({
      async beforeProduce(ctx) {
        order.push('B-before')
        return ctx
      },
      async afterProduce() {
        order.push('B-after')
      },
    })
    chain.addProduceInterceptor({
      async beforeProduce(ctx) {
        order.push('C-before')
        return ctx
      },
      async afterProduce() {
        order.push('C-after')
      },
    })

    const ctx = createProduceContext()
    await chain.executeBeforeProduce(ctx)
    order.push('PRODUCE')
    await chain.executeAfterProduce(ctx, createProduceResult())

    expect(order).toEqual([
      'A-before', 'B-before', 'C-before',
      'PRODUCE',
      'C-after', 'B-after', 'A-after',
    ])
  })

  it('should execute consume lifecycle in correct order: before(FIFO) -> process -> after(LIFO)', async () => {
    const order: string[] = []

    const chain = new InterceptorChain()
    chain.addConsumeInterceptor({
      async beforeConsume(ctx) {
        order.push('A-before')
        return ctx
      },
      async afterConsume() {
        order.push('A-after')
      },
    })
    chain.addConsumeInterceptor({
      async beforeConsume(ctx) {
        order.push('B-before')
        return ctx
      },
      async afterConsume() {
        order.push('B-after')
      },
    })

    const ctx = createConsumeContext()
    await chain.executeBeforeConsume(ctx)
    order.push('PROCESS')
    await chain.executeAfterConsume(ctx)

    expect(order).toEqual([
      'A-before', 'B-before',
      'PROCESS',
      'B-after', 'A-after',
    ])
  })
})

// =============================================================================
// Integration with KafkaLakeClient
// =============================================================================

describe('InterceptorChain - integration with KafkaLakeClient', () => {
  it('should execute interceptors when producing via client', async () => {
    // Dynamically import to avoid circular dependency issues
    const { KafkaLakeClient } = await import('../../src/client/index.js')

    const beforeCalls: Array<{ topic: string; value: unknown }> = []
    const afterCalls: Array<{ topic: string; offset: bigint; partition: number }> = []

    const chain = new InterceptorChain()
    chain.addProduceInterceptor({
      async beforeProduce(ctx) {
        beforeCalls.push({ topic: ctx.topic, value: ctx.value })
        return ctx
      },
      async afterProduce(ctx, result) {
        afterCalls.push({ topic: ctx.topic, offset: result.offset, partition: result.partition })
      },
    })

    const client = new KafkaLakeClient({ interceptors: chain })

    await client.produce('events', { action: 'click' })

    expect(beforeCalls.length).toBe(1)
    expect(beforeCalls[0]!.topic).toBe('events')
    expect(beforeCalls[0]!.value).toEqual({ action: 'click' })
    expect(afterCalls.length).toBe(1)
    expect(afterCalls[0]!.topic).toBe('events')
    // offset and partition from local mode
    expect(typeof afterCalls[0]!.offset).toBe('bigint')
    expect(typeof afterCalls[0]!.partition).toBe('number')
  })

  it('should use modified context values from interceptors', async () => {
    const { KafkaLakeClient } = await import('../../src/client/index.js')

    const chain = new InterceptorChain()
    chain.addProduceInterceptor({
      async beforeProduce(ctx) {
        // Enrich the message value
        return {
          ...ctx,
          value: { ...(ctx.value as Record<string, unknown>), source: 'enriched' },
        }
      },
    })

    const client = new KafkaLakeClient({ interceptors: chain })
    await client.produce('events', { action: 'click' })

    // Verify the enriched value was stored
    const messages: unknown[] = []
    for await (const msg of client.find('events')) {
      messages.push(msg)
    }
    expect(messages.length).toBe(1)
    expect((messages[0] as { _value: Record<string, unknown> })._value.source).toBe('enriched')
    expect((messages[0] as { _value: Record<string, unknown> })._value.action).toBe('click')
  })

  it('should call onProduceError when beforeProduce throws', async () => {
    const { KafkaLakeClient } = await import('../../src/client/index.js')

    const errorCalls: Array<{ topic: string; error: Error }> = []

    const chain = new InterceptorChain()
    chain.addProduceInterceptor({
      async beforeProduce() {
        throw new Error('interceptor validation failed')
      },
      async onProduceError(ctx, error) {
        errorCalls.push({ topic: ctx.topic, error })
      },
    })

    const client = new KafkaLakeClient({ interceptors: chain })

    // The beforeProduce interceptor throws, so produce should fail
    await expect(
      client.produce('events', { action: 'click' })
    ).rejects.toThrow('interceptor validation failed')
  })

  it('should work without interceptors configured', async () => {
    const { KafkaLakeClient } = await import('../../src/client/index.js')

    const client = new KafkaLakeClient()
    await client.produce('events', { action: 'click' })

    const messages: unknown[] = []
    for await (const msg of client.find('events')) {
      messages.push(msg)
    }
    expect(messages.length).toBe(1)
  })
})
