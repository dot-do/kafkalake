/**
 * Tests for observability instrumentation
 */

import { describe, it, expect, beforeEach } from 'vitest'
import {
  noopMetrics,
  noopTracer,
  noopSpan,
  InstrumentedCircuitBreaker,
  getInstrumentedPartitionCircuitBreaker,
  getInstrumentedRemoteCircuitBreaker,
  resetAllInstrumentedCircuitBreakers,
  METRIC_NAMES,
  SPAN_NAMES,
} from '../../src/observability/index.js'
import { CircuitBreakerOpenError } from '../../src/errors.js'
import type { Metrics, Span, Tracer } from '../../src/types.js'

describe('noopMetrics', () => {
  it('should accept increment calls without error', () => {
    expect(() => noopMetrics.increment('test.count')).not.toThrow()
    expect(() => noopMetrics.increment('test.count', { tag: 'value' })).not.toThrow()
  })

  it('should accept gauge calls without error', () => {
    expect(() => noopMetrics.gauge('test.gauge', 100)).not.toThrow()
    expect(() => noopMetrics.gauge('test.gauge', 100, { tag: 'value' })).not.toThrow()
  })

  it('should accept timing calls without error', () => {
    expect(() => noopMetrics.timing('test.latency', 50.5)).not.toThrow()
    expect(() => noopMetrics.timing('test.latency', 50.5, { tag: 'value' })).not.toThrow()
  })

  it('should accept histogram calls without error', () => {
    expect(() => noopMetrics.histogram?.('test.histogram', 1024)).not.toThrow()
    expect(() => noopMetrics.histogram?.('test.histogram', 1024, { tag: 'value' })).not.toThrow()
  })
})

describe('noopTracer', () => {
  it('should return noopSpan for startSpan', () => {
    const span = noopTracer.startSpan('test.span')
    expect(span).toBe(noopSpan)
  })

  it('should accept options for startSpan', () => {
    const span = noopTracer.startSpan('test.span', {
      attributes: { key: 'value' },
      kind: 'client',
    })
    expect(span).toBe(noopSpan)
  })
})

describe('noopSpan', () => {
  it('should accept setAttribute calls without error', () => {
    expect(() => noopSpan.setAttribute('key', 'value')).not.toThrow()
    expect(() => noopSpan.setAttribute('count', 123)).not.toThrow()
    expect(() => noopSpan.setAttribute('enabled', true)).not.toThrow()
  })

  it('should accept addEvent calls without error', () => {
    expect(() => noopSpan.addEvent('message_sent')).not.toThrow()
    expect(() => noopSpan.addEvent('message_sent', { offset: 123 })).not.toThrow()
  })

  it('should accept setStatus calls without error', () => {
    expect(() => noopSpan.setStatus('ok')).not.toThrow()
    expect(() => noopSpan.setStatus('error', 'Something went wrong')).not.toThrow()
    expect(() => noopSpan.setStatus('unset')).not.toThrow()
  })

  it('should accept end calls without error', () => {
    expect(() => noopSpan.end()).not.toThrow()
  })
})

describe('METRIC_NAMES', () => {
  it('should have produce metrics', () => {
    expect(METRIC_NAMES.PRODUCE_COUNT).toBe('kafkalake.produce.count')
    expect(METRIC_NAMES.PRODUCE_LATENCY).toBe('kafkalake.produce.latency')
    expect(METRIC_NAMES.PRODUCE_ERRORS).toBe('kafkalake.produce.errors')
    expect(METRIC_NAMES.PRODUCE_MESSAGE_SIZE).toBe('kafkalake.produce.message_size')
  })

  it('should have consume metrics', () => {
    expect(METRIC_NAMES.CONSUME_COUNT).toBe('kafkalake.consume.count')
    expect(METRIC_NAMES.CONSUME_LATENCY).toBe('kafkalake.consume.latency')
    expect(METRIC_NAMES.CONSUME_ERRORS).toBe('kafkalake.consume.errors')
    expect(METRIC_NAMES.CONSUME_LAG).toBe('kafkalake.consume.lag')
  })

  it('should have buffer metrics', () => {
    expect(METRIC_NAMES.BUFFER_SIZE).toBe('kafkalake.buffer.size')
    expect(METRIC_NAMES.BUFFER_BYTES).toBe('kafkalake.buffer.bytes')
  })

  it('should have flush metrics', () => {
    expect(METRIC_NAMES.FLUSH_COUNT).toBe('kafkalake.flush.count')
    expect(METRIC_NAMES.FLUSH_LATENCY).toBe('kafkalake.flush.latency')
    expect(METRIC_NAMES.FLUSH_BYTES).toBe('kafkalake.flush.bytes')
    expect(METRIC_NAMES.FLUSH_ERRORS).toBe('kafkalake.flush.errors')
  })

  it('should have circuit breaker metrics', () => {
    expect(METRIC_NAMES.CIRCUIT_BREAKER_STATE_CHANGE).toBe('kafkalake.circuit_breaker.state_change')
    expect(METRIC_NAMES.CIRCUIT_BREAKER_STATE).toBe('kafkalake.circuit_breaker.state')
    expect(METRIC_NAMES.CIRCUIT_BREAKER_REJECTED).toBe('kafkalake.circuit_breaker.rejected')
  })
})

describe('SPAN_NAMES', () => {
  it('should have all span names', () => {
    expect(SPAN_NAMES.PRODUCE).toBe('kafkalake.produce')
    expect(SPAN_NAMES.PRODUCE_BATCH).toBe('kafkalake.produce_batch')
    expect(SPAN_NAMES.CONSUME).toBe('kafkalake.consume')
    expect(SPAN_NAMES.FIND).toBe('kafkalake.find')
    expect(SPAN_NAMES.SQL_QUERY).toBe('kafkalake.sql_query')
    expect(SPAN_NAMES.FLUSH).toBe('kafkalake.flush')
    expect(SPAN_NAMES.WAL_WRITE).toBe('kafkalake.wal_write')
  })
})

describe('InstrumentedCircuitBreaker', () => {
  let incrementCalls: Array<{ name: string; tags?: Record<string, string> }>
  let gaugeCalls: Array<{ name: string; value: number; tags?: Record<string, string> }>
  let mockMetrics: Metrics

  beforeEach(() => {
    incrementCalls = []
    gaugeCalls = []
    resetAllInstrumentedCircuitBreakers()

    mockMetrics = {
      increment: (name: string, tags?: Record<string, string>) => {
        incrementCalls.push({ name, tags })
      },
      gauge: (name: string, value: number, tags?: Record<string, string>) => {
        gaugeCalls.push({ name, value, tags })
      },
      timing: () => {},
    }
  })

  it('should emit initial state gauge on construction', () => {
    new InstrumentedCircuitBreaker({}, mockMetrics, { endpoint: 'test' })

    expect(gaugeCalls.length).toBe(1)
    expect(gaugeCalls[0].name).toBe(METRIC_NAMES.CIRCUIT_BREAKER_STATE)
    expect(gaugeCalls[0].value).toBe(0) // closed = 0
    expect(gaugeCalls[0].tags).toEqual({ endpoint: 'test' })
  })

  it('should emit state change metrics when circuit opens', () => {
    const breaker = new InstrumentedCircuitBreaker(
      { failureThreshold: 2 },
      mockMetrics,
      { endpoint: 'test' }
    )

    // Record failures to trigger circuit open
    breaker.recordFailure()
    breaker.recordFailure()

    // Should have emitted state change
    const stateChangeMetrics = incrementCalls.filter(
      c => c.name === METRIC_NAMES.CIRCUIT_BREAKER_STATE_CHANGE
    )
    expect(stateChangeMetrics.length).toBe(1)
    expect(stateChangeMetrics[0].tags?.from_state).toBe('closed')
    expect(stateChangeMetrics[0].tags?.to_state).toBe('open')
  })

  it('should emit rejected metrics when circuit is open', () => {
    const breaker = new InstrumentedCircuitBreaker(
      { failureThreshold: 1 },
      mockMetrics,
      { endpoint: 'test' }
    )

    // Open the circuit
    breaker.recordFailure()

    // Try to proceed should throw and record rejection
    expect(() => breaker.canProceed()).toThrow(CircuitBreakerOpenError)

    const rejectedMetrics = incrementCalls.filter(
      c => c.name === METRIC_NAMES.CIRCUIT_BREAKER_REJECTED
    )
    expect(rejectedMetrics.length).toBe(1)
    expect(rejectedMetrics[0].tags).toEqual({ endpoint: 'test' })
  })

  it('should update state gauge on state change', () => {
    const breaker = new InstrumentedCircuitBreaker(
      { failureThreshold: 1 },
      mockMetrics,
      { endpoint: 'test' }
    )

    // Initial state (closed = 0) is recorded in construction
    expect(gaugeCalls.length).toBe(1)
    expect(gaugeCalls[0].value).toBe(0)

    // Open the circuit
    breaker.recordFailure()

    // Should have updated gauge to open (2)
    const stateGauges = gaugeCalls.filter(c => c.name === METRIC_NAMES.CIRCUIT_BREAKER_STATE)
    expect(stateGauges[stateGauges.length - 1].value).toBe(2)
  })

  it('should work with execute() and record metrics', async () => {
    const breaker = new InstrumentedCircuitBreaker({}, mockMetrics, { endpoint: 'test' })

    let callCount = 0
    await breaker.execute(async () => {
      callCount++
      return 'success'
    })

    expect(callCount).toBe(1)
  })
})

describe('getInstrumentedPartitionCircuitBreaker', () => {
  beforeEach(() => {
    resetAllInstrumentedCircuitBreakers()
  })

  it('should return the same instance for the same partition ID', () => {
    const breaker1 = getInstrumentedPartitionCircuitBreaker('partition-0')
    const breaker2 = getInstrumentedPartitionCircuitBreaker('partition-0')
    expect(breaker1).toBe(breaker2)
  })

  it('should return different instances for different partition IDs', () => {
    const breaker1 = getInstrumentedPartitionCircuitBreaker('partition-0')
    const breaker2 = getInstrumentedPartitionCircuitBreaker('partition-1')
    expect(breaker1).not.toBe(breaker2)
  })

  it('should include partition_id in tags', () => {
    const incrementCalls: Array<{ name: string; tags?: Record<string, string> }> = []
    const mockMetrics: Metrics = {
      increment: (name: string, tags?: Record<string, string>) => {
        incrementCalls.push({ name, tags })
      },
      gauge: () => {},
      timing: () => {},
    }

    const breaker = getInstrumentedPartitionCircuitBreaker('my-partition', mockMetrics, { failureThreshold: 1 })

    // Open the circuit
    breaker.recordFailure()

    // State change should include partition_id tag
    const stateChangeMetrics = incrementCalls.filter(
      c => c.name === METRIC_NAMES.CIRCUIT_BREAKER_STATE_CHANGE
    )
    expect(stateChangeMetrics.length).toBe(1)
    expect(stateChangeMetrics[0].tags?.partition_id).toBe('my-partition')
  })
})

describe('getInstrumentedRemoteCircuitBreaker', () => {
  beforeEach(() => {
    resetAllInstrumentedCircuitBreakers()
  })

  it('should return the same instance for the same endpoint', () => {
    const breaker1 = getInstrumentedRemoteCircuitBreaker('https://api.example.com')
    const breaker2 = getInstrumentedRemoteCircuitBreaker('https://api.example.com')
    expect(breaker1).toBe(breaker2)
  })

  it('should return different instances for different endpoints', () => {
    const breaker1 = getInstrumentedRemoteCircuitBreaker('https://api1.example.com')
    const breaker2 = getInstrumentedRemoteCircuitBreaker('https://api2.example.com')
    expect(breaker1).not.toBe(breaker2)
  })

  it('should include endpoint in tags', () => {
    const incrementCalls: Array<{ name: string; tags?: Record<string, string> }> = []
    const mockMetrics: Metrics = {
      increment: (name: string, tags?: Record<string, string>) => {
        incrementCalls.push({ name, tags })
      },
      gauge: () => {},
      timing: () => {},
    }

    const breaker = getInstrumentedRemoteCircuitBreaker('https://api.test.com', mockMetrics, { failureThreshold: 1 })

    // Open the circuit
    breaker.recordFailure()

    // State change should include endpoint tag
    const stateChangeMetrics = incrementCalls.filter(
      c => c.name === METRIC_NAMES.CIRCUIT_BREAKER_STATE_CHANGE
    )
    expect(stateChangeMetrics.length).toBe(1)
    expect(stateChangeMetrics[0].tags?.endpoint).toBe('https://api.test.com')
  })
})

describe('resetAllInstrumentedCircuitBreakers', () => {
  it('should clear all cached circuit breakers', () => {
    const breaker1 = getInstrumentedPartitionCircuitBreaker('partition-0')
    const breaker2 = getInstrumentedRemoteCircuitBreaker('https://api.example.com')

    resetAllInstrumentedCircuitBreakers()

    const newBreaker1 = getInstrumentedPartitionCircuitBreaker('partition-0')
    const newBreaker2 = getInstrumentedRemoteCircuitBreaker('https://api.example.com')

    // Should be new instances after reset
    expect(newBreaker1).not.toBe(breaker1)
    expect(newBreaker2).not.toBe(breaker2)
  })
})

describe('Custom Metrics Implementation', () => {
  it('should allow custom implementation that collects metrics', () => {
    const collectedMetrics: Array<{
      type: 'increment' | 'gauge' | 'timing' | 'histogram'
      name: string
      value?: number
      tags?: Record<string, string>
    }> = []

    const customMetrics: Metrics = {
      increment(name, tags) {
        collectedMetrics.push({ type: 'increment', name, tags })
      },
      gauge(name, value, tags) {
        collectedMetrics.push({ type: 'gauge', name, value, tags })
      },
      timing(name, durationMs, tags) {
        collectedMetrics.push({ type: 'timing', name, value: durationMs, tags })
      },
      histogram(name, value, tags) {
        collectedMetrics.push({ type: 'histogram', name, value, tags })
      },
    }

    // Use custom metrics
    customMetrics.increment('kafkalake.produce.count', { topic: 'events' })
    customMetrics.gauge('kafkalake.buffer.size', 100, { topic: 'events' })
    customMetrics.timing('kafkalake.produce.latency', 15.5, { topic: 'events' })
    customMetrics.histogram?.('kafkalake.message.size', 2048, { topic: 'events' })

    expect(collectedMetrics.length).toBe(4)
    expect(collectedMetrics[0]).toEqual({
      type: 'increment',
      name: 'kafkalake.produce.count',
      tags: { topic: 'events' },
    })
    expect(collectedMetrics[1]).toEqual({
      type: 'gauge',
      name: 'kafkalake.buffer.size',
      value: 100,
      tags: { topic: 'events' },
    })
    expect(collectedMetrics[2]).toEqual({
      type: 'timing',
      name: 'kafkalake.produce.latency',
      value: 15.5,
      tags: { topic: 'events' },
    })
    expect(collectedMetrics[3]).toEqual({
      type: 'histogram',
      name: 'kafkalake.message.size',
      value: 2048,
      tags: { topic: 'events' },
    })
  })
})

describe('Custom Tracer Implementation', () => {
  it('should allow custom implementation that collects spans', async () => {
    const collectedSpans: Array<{
      name: string
      attributes: Record<string, string | number | boolean>
      events: Array<{ name: string; attributes?: Record<string, string | number | boolean> }>
      status?: { status: string; message?: string }
      ended: boolean
    }> = []

    const customTracer: Tracer = {
      startSpan(name, options) {
        const span = {
          name,
          attributes: options?.attributes ?? {},
          events: [] as Array<{ name: string; attributes?: Record<string, string | number | boolean> }>,
          status: undefined as { status: string; message?: string } | undefined,
          ended: false,
        }
        collectedSpans.push(span)

        return {
          setAttribute(key, value) {
            span.attributes[key] = value
          },
          addEvent(eventName, attributes) {
            span.events.push({ name: eventName, attributes })
          },
          setStatus(status, message) {
            span.status = { status, message }
          },
          end() {
            span.ended = true
          },
        }
      },
    }

    // Use custom tracer
    const span = customTracer.startSpan('kafkalake.produce', { attributes: { topic: 'events' } })
    span.setAttribute('partition', 0)
    span.setAttribute('messages', 5)
    span.addEvent('messages_serialized', { count: 5 })
    span.setStatus('ok')
    span.end()

    expect(collectedSpans.length).toBe(1)
    expect(collectedSpans[0].name).toBe('kafkalake.produce')
    expect(collectedSpans[0].attributes).toEqual({ topic: 'events', partition: 0, messages: 5 })
    expect(collectedSpans[0].events).toEqual([{ name: 'messages_serialized', attributes: { count: 5 } }])
    expect(collectedSpans[0].status).toEqual({ status: 'ok', message: undefined })
    expect(collectedSpans[0].ended).toBe(true)
  })
})
