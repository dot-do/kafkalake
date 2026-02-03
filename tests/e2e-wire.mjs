import { Kafka } from 'kafkajs'

const kafka = new Kafka({
  clientId: 'test-app',
  brokers: ['localhost:9092'],
})

const topic = 'e2e-test-' + Date.now()

async function test() {
  // Produce messages
  console.log('=== Producing messages ===')
  const producer = kafka.producer()
  await producer.connect()
  
  const result = await producer.send({
    topic,
    messages: [
      { key: 'k1', value: JSON.stringify({ msg: 'hello', n: 1 }) },
      { key: 'k2', value: JSON.stringify({ msg: 'world', n: 2 }) },
    ],
  })
  console.log('Produced to', topic, '- result:', JSON.stringify(result))
  await producer.disconnect()

  // Small delay to let messages persist
  await new Promise(r => setTimeout(r, 1000))

  // Consume messages  
  console.log('\n=== Consuming messages ===')
  const consumer = kafka.consumer({ groupId: 'e2e-group-' + Date.now() })
  await consumer.connect()
  await consumer.subscribe({ topic, fromBeginning: true })

  const received = []
  let stopped = false

  await new Promise((resolve, reject) => {
    const timeout = setTimeout(() => {
      console.log('Timeout reached')
      stopped = true
      resolve()
    }, 10000)

    consumer.run({
      eachMessage: async ({ message }) => {
        if (stopped) return
        const value = message.value?.toString()
        console.log('Received:', { key: message.key?.toString(), value, offset: message.offset })
        received.push(value)
        if (received.length >= 2) {
          clearTimeout(timeout)
          stopped = true
          resolve()
        }
      },
    }).catch(reject)
  })

  await consumer.disconnect()

  console.log('\n=== Results ===')
  console.log('Received', received.length, 'messages')
  if (received.length >= 2) {
    console.log('SUCCESS: Consumer received all messages!')
    process.exit(0)
  } else {
    console.log('FAILURE: Consumer did not receive all messages')
    process.exit(1)
  }
}

test().catch(e => {
  console.error('Error:', e.message)
  process.exit(1)
})
