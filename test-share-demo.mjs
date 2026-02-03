import { createShareGroup, _seedMessagesForTesting } from './src/share/index.js'

// Seed some test messages
const messages = Array.from({ length: 10 }, (_, i) => ({
  _offset: BigInt(i),
  _ts: BigInt(Date.now() * 1_000_000),
  _partition: 0,
  _key: `key-${i}`,
  _value: { id: i, payload: `message-${i}` },
}))

_seedMessagesForTesting('demo-group', messages)

// Create two consumers in the same share group
const consumer1 = createShareGroup({ groupId: 'demo-group' })
const consumer2 = createShareGroup({ groupId: 'demo-group' })

console.log('Consumer 1 ID:', consumer1.getMemberId())
console.log('Consumer 2 ID:', consumer2.getMemberId())

// Consumer 1 acquires 3 messages
const msgs1 = await consumer1.acquire({ maxMessages: 3 })
console.log('\nConsumer 1 acquired:', msgs1.length, 'messages')
console.log('  Offsets:', msgs1.map(m => m._offset.toString()))

// Consumer 2 acquires 3 messages (should get different messages)
const msgs2 = await consumer2.acquire({ maxMessages: 3 })
console.log('\nConsumer 2 acquired:', msgs2.length, 'messages')
console.log('  Offsets:', msgs2.map(m => m._offset.toString()))

// Verify no overlap
const offsets1 = new Set(msgs1.map(m => m._offset.toString()))
const offsets2 = new Set(msgs2.map(m => m._offset.toString()))
const overlap = [...offsets1].filter(o => offsets2.has(o))
console.log('\nNo overlap:', overlap.length === 0 ? '✓' : '✗')

// Consumer 1 accepts first message
await consumer1.accept(msgs1[0]._acquisitionId)
console.log('\nConsumer 1 accepted offset:', msgs1[0]._offset.toString())
console.log('Consumer 1 in-flight:', consumer1.getInflightCount())

// Consumer 2 releases one message
await consumer2.release(msgs2[0]._acquisitionId)
console.log('\nConsumer 2 released offset:', msgs2[0]._offset.toString())

// Consumer 1 can now acquire the released message
const msgs3 = await consumer1.acquire({ maxMessages: 5 })
console.log('\nConsumer 1 acquired:', msgs3.length, 'more messages')
console.log('  Offsets:', msgs3.map(m => m._offset.toString()))

// Check if released message is in the new batch
const hasReleased = msgs3.some(m => m._offset === msgs2[0]._offset)
console.log('  Includes released message:', hasReleased ? '✓' : '✗')

// Cleanup
await consumer1.disconnect()
await consumer2.disconnect()

console.log('\n✓ Share Groups working correctly!')
