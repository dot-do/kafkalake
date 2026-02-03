import { kafka } from './src/client/index.js'

async function test() {
  console.log('Producing messages...')
  await kafka.produce('test-topic', { id: 1, data: 'first' })
  await kafka.produce('test-topic', { id: 2, data: 'second' })
  await kafka.produce('test-topic', { id: 3, data: 'third' })

  console.log('Starting consumption with for-await-of loop...')
  const messages: unknown[] = []

  for await (const msg of kafka.consume('test-topic', { fromBeginning: true })) {
    console.log('Received message:', msg)
    messages.push(msg)
    if (messages.length >= 3) {
      console.log('Breaking after 3 messages')
      break
    }
  }

  console.log('Messages collected:', messages.length)
  console.log('Done!')
  process.exit(0)
}

test().catch((err) => {
  console.error('Error:', err)
  process.exit(1)
})
