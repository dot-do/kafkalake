import { kafka, KafkaLakeClient } from './src/client/index.js'

console.log('Test 1: Produce with client')
const client = new KafkaLakeClient()
await client.produce('test-topic', { id: 1 })

console.log('Test 2: Consume with kafka (default client)')
const messages: unknown[] = []
for await (const msg of kafka.consume('test-topic', { fromBeginning: true })) {
  console.log('Message:', msg)
  messages.push(msg)
  if (messages.length >= 1) break
}

console.log('Messages found:', messages.length)
console.log('Success:', messages.length === 1)
process.exit(messages.length === 1 ? 0 : 1)
