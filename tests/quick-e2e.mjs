import { Kafka } from 'kafkajs'

const kafka = new Kafka({ clientId: 'test', brokers: ['localhost:9092'] })
const topic = 'quick-' + Date.now()

async function test() {
  const producer = kafka.producer()
  await producer.connect()
  await producer.send({ topic, messages: [{ value: 'test message' }] })
  console.log('Produced message')
  await producer.disconnect()
  
  await new Promise(r => setTimeout(r, 500))
  
  const consumer = kafka.consumer({ groupId: 'quick-group' })
  await consumer.connect()
  await consumer.subscribe({ topic, fromBeginning: true })
  
  let received = false
  setTimeout(() => {
    console.log('Stopping consumer, received:', received)
    consumer.disconnect().then(() => process.exit(received ? 0 : 1))
  }, 5000)
  
  await consumer.run({
    eachMessage: async ({ message }) => {
      console.log('Got message:', message.value?.toString())
      received = true
    }
  })
}
test().catch(e => console.error(e.message))
