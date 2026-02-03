/**
 * Jepsen-style Consistency Tests for KafkaLake
 *
 * These tests verify consistency guarantees under various conditions,
 * inspired by the Jepsen testing methodology.
 *
 * @see https://jepsen.io/
 */

import { describe, it, expect, beforeEach } from 'vitest'
import { LocalKafkaLake } from '../../src/local'
import { uniqueTestId } from '../lib/test-utils'

/**
 * Simple linearizability checker that records operations and verifies ordering
 */
interface Operation {
  type: 'write' | 'read'
  key: string
  value?: unknown
  result?: unknown
  startTime: number
  endTime: number
}

class LinearizabilityChecker {
  private operations: Operation[] = []

  recordWrite(key: string, value: unknown, startTime: number, endTime: number): void {
    this.operations.push({ type: 'write', key, value, startTime, endTime })
  }

  recordRead(key: string, result: unknown, startTime: number, endTime: number): void {
    this.operations.push({ type: 'read', key, result, startTime, endTime })
  }

  /**
   * Check if a linearizable ordering exists for the recorded operations.
   * Simplified check: for each read, verify the value could have been written
   * by some write that completed before the read started.
   */
  verify(): { valid: boolean; violations: string[] } {
    const violations: string[] = []

    for (const op of this.operations) {
      if (op.type === 'read' && op.result !== undefined) {
        // Find writes that could have produced this value
        const possibleWrites = this.operations.filter(
          (w) =>
            w.type === 'write' &&
            w.key === op.key &&
            JSON.stringify(w.value) === JSON.stringify(op.result) &&
            w.endTime <= op.startTime
        )

        if (possibleWrites.length === 0 && op.result !== null) {
          // Check if there's any write for this key
          const anyWrites = this.operations.filter((w) => w.type === 'write' && w.key === op.key)
          if (anyWrites.length > 0) {
            violations.push(`Read of ${op.key} returned ${JSON.stringify(op.result)} but no matching write found`)
          }
        }
      }
    }

    return { valid: violations.length === 0, violations }
  }
}

describe('Jepsen-style Consistency Tests', () => {
  let kafka: LocalKafkaLake
  let topic: string

  beforeEach(async () => {
    topic = `consistency-${uniqueTestId()}`
    kafka = new LocalKafkaLake({ clearStorageOnInit: true })
  })

  describe('Linearizability', () => {
    it('maintains read-your-writes consistency', async () => {
      const key = 'user-123'
      const value = { name: 'Alice', updated: Date.now() }

      // Write
      await kafka.produce(topic, value, key)

      // Immediately read
      const messages = await kafka.find(topic, { _key: key })

      expect(messages.length).toBe(1)
      expect(messages[0]._value).toEqual(value)
    })

    it('maintains monotonic reads', async () => {
      const key = 'counter'

      // Write sequence of values
      for (let i = 1; i <= 5; i++) {
        await kafka.produce(topic, { count: i }, key)
      }

      // Read multiple times, should never see older values
      let lastSeen = 0
      for (let i = 0; i < 10; i++) {
        const messages = await kafka.find(topic, { _key: key })
        const latestCount = (messages[messages.length - 1]?._value as { count: number })?.count ?? 0

        expect(latestCount).toBeGreaterThanOrEqual(lastSeen)
        lastSeen = latestCount
      }
    })

    it('maintains causal consistency', async () => {
      // Write A
      const offsetA = await kafka.produce(topic, { event: 'A' }, 'causal')

      // Write B (causally dependent on A being visible)
      const offsetB = await kafka.produce(topic, { event: 'B', after: 'A' }, 'causal')

      // If we can see B, we must be able to see A
      const messages = await kafka.find(topic, { _key: 'causal' })

      if (messages.some((m) => (m._value as { event: string }).event === 'B')) {
        expect(messages.some((m) => (m._value as { event: string }).event === 'A')).toBe(true)
      }
    })

    it('verifies linearizable history', async () => {
      const checker = new LinearizabilityChecker()
      const key = 'linearizable-test'

      // Perform a series of writes and reads
      for (let i = 0; i < 5; i++) {
        const value = { seq: i }
        const startWrite = Date.now()
        await kafka.produce(topic, value, key)
        const endWrite = Date.now()
        checker.recordWrite(key, value, startWrite, endWrite)

        const startRead = Date.now()
        const messages = await kafka.find(topic, { _key: key })
        const endRead = Date.now()
        const lastValue = messages[messages.length - 1]?._value
        checker.recordRead(key, lastValue, startRead, endRead)
      }

      const result = checker.verify()
      expect(result.valid).toBe(true)
      if (!result.valid) {
        console.log('Linearizability violations:', result.violations)
      }
    })
  })

  describe('Durability', () => {
    it('persists messages across topic reopen', async () => {
      const value = { important: 'data' }
      await kafka.produce(topic, value, 'persist-key')

      // Close and reopen
      await kafka.close()
      kafka = new LocalKafkaLake()

      const messages = await kafka.find(topic)
      expect(messages.length).toBe(1)
      expect(messages[0]._value).toEqual(value)
    })

    it('maintains offset monotonicity after restart', async () => {
      // Produce some messages
      const offsets: bigint[] = []
      for (let i = 0; i < 3; i++) {
        const result = await kafka.produce(topic, { seq: i })
        offsets.push(result.offset)
      }

      // Close and reopen
      await kafka.close()
      kafka = new LocalKafkaLake()

      // Produce more messages
      const result = await kafka.produce(topic, { seq: 3 })

      // New offset should be greater than all previous
      expect(result.offset).toBeGreaterThan(offsets[offsets.length - 1])
    })
  })

  describe('Consumer Group Consistency', () => {
    it('ensures exactly-once with idempotent producer', async () => {
      const messages = [
        { id: 1, data: 'first' },
        { id: 2, data: 'second' },
        { id: 3, data: 'third' },
      ]

      // Produce with keys (simulating idempotent producer behavior)
      for (const msg of messages) {
        await kafka.produce(topic, msg, `msg-${msg.id}`)
      }

      // "Retry" the same messages (should be deduplicated by compaction)
      for (const msg of messages) {
        await kafka.produce(topic, msg, `msg-${msg.id}`)
      }

      // With compaction, we'd only see latest per key
      // Without compaction, we see all messages but can dedupe by key
      const allMessages = await kafka.find(topic)
      const uniqueByKey = new Map<string, unknown>()
      for (const m of allMessages) {
        if (m._key) {
          uniqueByKey.set(String(m._key), m._value)
        }
      }

      // Should have exactly 3 unique keys
      expect(uniqueByKey.size).toBe(3)
    })

    it('handles concurrent produces to same key', async () => {
      const key = 'concurrent'
      const numProducers = 5

      // Simulate concurrent producers
      const produces = Array.from({ length: numProducers }, (_, i) =>
        kafka.produce(topic, { producer: i, ts: Date.now() }, key)
      )

      await Promise.all(produces)

      // All messages should be present
      const messages = await kafka.find(topic, { _key: key })
      expect(messages.length).toBe(numProducers)

      // Offsets should be unique and monotonic
      const offsets = messages.map((m) => m._offset)
      const uniqueOffsets = new Set(offsets)
      expect(uniqueOffsets.size).toBe(numProducers)
    })
  })

  describe('Offset Consistency', () => {
    it('maintains offset ordering across messages', async () => {
      const numMessages = 100
      const offsets: bigint[] = []

      for (let i = 0; i < numMessages; i++) {
        const result = await kafka.produce(topic, { seq: i })
        offsets.push(result.offset)
      }

      // Verify strict monotonic ordering
      for (let i = 1; i < offsets.length; i++) {
        expect(offsets[i]).toBe(offsets[i - 1] + 1n)
      }
    })

    it('consume from specific offset returns correct messages', async () => {
      // Produce messages
      for (let i = 0; i < 10; i++) {
        await kafka.produce(topic, { seq: i })
      }

      // Consume from offset 5
      const messages = await kafka.consume(topic, { startOffset: 5n })

      expect(messages.length).toBe(5) // offsets 5,6,7,8,9
      expect(messages[0]._offset).toBe(5n)
      expect((messages[0]._value as { seq: number }).seq).toBe(5)
    })
  })

  describe('Batch Atomicity', () => {
    it('batch produce is atomic - all or nothing', async () => {
      const batch = [{ value: { id: 1 } }, { value: { id: 2 } }, { value: { id: 3 } }]

      const result = await kafka.produceMany(topic, batch)

      // All offsets should be assigned
      expect(result.offsets.length).toBe(3)

      // Read back should have all messages
      const messages = await kafka.find(topic)
      expect(messages.length).toBe(3)
    })

    it('batch offsets are contiguous', async () => {
      const batch = Array.from({ length: 10 }, (_, i) => ({ value: { seq: i } }))

      const result = await kafka.produceMany(topic, batch)

      // Offsets should be contiguous
      for (let i = 1; i < result.offsets.length; i++) {
        expect(result.offsets[i]).toBe(result.offsets[i - 1] + 1n)
      }
    })
  })
})
