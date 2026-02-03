/**
 * Mock API server for E2E tests
 *
 * Implements the KafkaLake HTTP API endpoints backed by LocalKafkaLake,
 * allowing remote API E2E tests to run without a real API key or server.
 */

import * as http from 'node:http'
import * as fs from 'node:fs'
import * as path from 'node:path'
import * as os from 'node:os'
import { LocalKafkaLake, LocalStorage } from '../../src/local/index.js'

export interface MockApiServer {
  /** The HTTP server instance */
  server: http.Server
  /** The base URL (e.g., http://localhost:PORT) */
  url: string
  /** The mock API key accepted by this server */
  apiKey: string
  /** The underlying LocalKafkaLake instance */
  kafka: LocalKafkaLake
  /** The temp directory used for storage */
  testDir: string
  /** Start the server */
  start: () => Promise<void>
  /** Stop the server and clean up */
  stop: () => Promise<void>
}

/**
 * Creates a mock KafkaLake API server.
 *
 * The server implements the following endpoints:
 * - POST /topics/:topic/produce  - Produce a message
 * - GET  /topics/:topic/find     - Find messages with optional filter
 * - POST /sql                    - Execute SQL queries
 * - GET  /topics                 - List topics
 */
export function createMockApiServer(): MockApiServer {
  const apiKey = 'test-mock-api-key'
  const testDir = path.join(
    os.tmpdir(),
    `kafkalake-mock-api-${Date.now()}-${Math.random().toString(36).slice(2)}`
  )
  fs.mkdirSync(testDir, { recursive: true })

  const kafka = new LocalKafkaLake({ basePath: testDir, persist: true })

  const server = http.createServer(async (req, res) => {
    // Set CORS headers
    res.setHeader('Content-Type', 'application/json')

    // Check authorization
    const authHeader = req.headers.authorization
    if (!authHeader || authHeader !== `Bearer ${apiKey}`) {
      res.writeHead(401)
      res.end(JSON.stringify({ error: 'Unauthorized' }))
      return
    }

    try {
      const url = new URL(req.url ?? '/', `http://${req.headers.host}`)
      const pathname = url.pathname

      // POST /topics/:topic/produce
      const produceMatch = pathname.match(/^\/topics\/([^/]+)\/produce$/)
      if (produceMatch && req.method === 'POST') {
        const topic = decodeURIComponent(produceMatch[1]!)
        const body = await readBody(req)
        const parsed = JSON.parse(body)

        const result = await kafka.produce(topic, parsed.value, parsed.key)

        res.writeHead(200)
        res.end(JSON.stringify({
          offset: result.offset.toString(),
          partition: result.partition,
        }))
        return
      }

      // GET /topics/:topic/find
      const findMatch = pathname.match(/^\/topics\/([^/]+)\/find$/)
      if (findMatch && req.method === 'GET') {
        const topic = decodeURIComponent(findMatch[1]!)
        const filterParam = url.searchParams.get('filter')
        const filter = filterParam ? JSON.parse(filterParam) : undefined

        const messages: unknown[] = []
        for await (const msg of kafka.find(topic, filter)) {
          messages.push({
            _offset: msg._offset.toString(),
            _ts: msg._ts.toString(),
            _partition: msg._partition,
            _key: msg._key,
            _value: msg._value,
            _headers: msg._headers,
          })
        }

        res.writeHead(200)
        res.end(JSON.stringify({ messages }))
        return
      }

      // POST /sql
      if (pathname === '/sql' && req.method === 'POST') {
        const body = await readBody(req)
        const parsed = JSON.parse(body)

        try {
          const rows = await kafka.sql(parsed.query)
          res.writeHead(200)
          res.end(JSON.stringify({ rows }))
        } catch (sqlErr) {
          // SQL might fail if DuckDB is unavailable - return error response
          if (!res.headersSent) {
            res.writeHead(500)
            res.end(JSON.stringify({
              error: sqlErr instanceof Error ? sqlErr.message : 'SQL query failed',
            }))
          }
        }
        return
      }

      // GET /topics
      if (pathname === '/topics' && req.method === 'GET') {
        const topics = await kafka.listTopics()

        res.writeHead(200)
        res.end(JSON.stringify({ topics }))
        return
      }

      // Not found
      res.writeHead(404)
      res.end(JSON.stringify({ error: 'Not found' }))
    } catch (err) {
      if (!res.headersSent) {
        res.writeHead(500)
        res.end(JSON.stringify({
          error: err instanceof Error ? err.message : 'Internal server error',
        }))
      }
    }
  })

  let resolvedUrl = ''

  return {
    server,
    get url() { return resolvedUrl },
    apiKey,
    kafka,
    testDir,

    start: () => new Promise<void>((resolve) => {
      server.listen(0, '127.0.0.1', () => {
        const addr = server.address()
        if (addr && typeof addr === 'object') {
          resolvedUrl = `http://127.0.0.1:${addr.port}`
        }
        resolve()
      })
    }),

    stop: () => new Promise<void>((resolve, reject) => {
      // Force close all connections with a timeout
      const timeout = setTimeout(() => {
        resolve() // Resolve anyway after timeout
      }, 5000)

      server.close(() => {
        clearTimeout(timeout)
        // Clean up test directory
        try {
          if (fs.existsSync(testDir)) {
            fs.rmSync(testDir, { recursive: true, force: true })
          }
          LocalStorage.clearAllInstances()
        } catch {
          // Ignore cleanup errors
        }
        resolve()
      })

      // Close all open connections immediately
      server.closeAllConnections()
    }),
  }
}

function readBody(req: http.IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = []
    req.on('data', (chunk: Buffer) => chunks.push(chunk))
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')))
    req.on('error', reject)
  })
}
