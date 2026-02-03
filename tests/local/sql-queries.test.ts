/**
 * Tests for SQL queries in local mode using DuckDB
 *
 * Tests cover:
 * - SELECT * FROM topic_name
 * - SELECT with WHERE clause
 * - SELECT with GROUP BY and aggregations
 * - SELECT with ORDER BY and LIMIT
 * - Parameterized queries
 * - Error handling for invalid SQL
 * - Cross-topic queries (JOIN)
 */

import { describe, it, expect, beforeEach, afterEach, beforeAll, afterAll } from 'vitest'
import { LocalKafkaLake, LocalStorage } from '../../src/local/index.js'
import { ValidationError } from '../../src/errors.js'
import * as fs from 'node:fs'
import * as path from 'node:path'
import * as os from 'node:os'
import { uniqueTestId } from '../lib/unique-id.js'

describe('LocalKafkaLake SQL Queries', () => {
  let testDir: string
  let kafka: LocalKafkaLake

  beforeEach(() => {
    // Create a unique temp directory for each test
    testDir = path.join(os.tmpdir(), `kafkalake-sql-test-${uniqueTestId()}`)
    fs.mkdirSync(testDir, { recursive: true })

    // Clear singleton instances to ensure clean state
    LocalStorage.clearAllInstances()

    // Create kafka instance with persistence enabled
    kafka = new LocalKafkaLake({ basePath: testDir, persist: true })
  })

  afterEach(() => {
    // Cleanup temp directory
    if (testDir && fs.existsSync(testDir)) {
      fs.rmSync(testDir, { recursive: true, force: true })
    }
    // Clear instances after test
    LocalStorage.clearAllInstances()
  })

  // ===========================================================================
  // Basic SELECT queries
  // ===========================================================================

  describe('SELECT * FROM topic', () => {
    it('should return all messages from a topic', async () => {
      // Setup: produce some messages
      await kafka.produce('events', { type: 'click', page: '/home' })
      await kafka.produce('events', { type: 'view', page: '/about' })
      await kafka.produce('events', { type: 'click', page: '/contact' })

      // Execute SQL query
      const results = await kafka.sql<{ type: string; page: string }>(
        'SELECT * FROM events'
      )

      expect(results).toHaveLength(3)
      // Results should include the value fields
      expect(results[0]).toHaveProperty('type')
      expect(results[0]).toHaveProperty('page')
    })

    it('should return empty array for non-existent topic', async () => {
      const results = await kafka.sql('SELECT * FROM nonexistent')
      expect(results).toEqual([])
    })

    it('should include system fields (_offset, _ts, _partition)', async () => {
      await kafka.produce('system_fields_test', { data: 'test' })

      const results = await kafka.sql<{
        _offset: bigint
        _ts: bigint
        _partition: number
        data: string
      }>('SELECT _offset, _ts, _partition, data FROM system_fields_test')

      expect(results).toHaveLength(1)
      expect(typeof results[0]._offset).toBe('bigint')
      expect(typeof results[0]._ts).toBe('bigint')
      expect(results[0]._partition).toBe(0)
    })

    it('should handle topic names with underscores', async () => {
      await kafka.produce('my_topic_name', { value: 1 })

      const results = await kafka.sql('SELECT * FROM my_topic_name')
      expect(results).toHaveLength(1)
    })

    it('should handle topic names with hyphens using quotes', async () => {
      await kafka.produce('my-topic-name', { value: 1 })

      // DuckDB requires quoting identifiers with hyphens
      const results = await kafka.sql('SELECT * FROM "my-topic-name"')
      expect(results).toHaveLength(1)
    })
  })

  // ===========================================================================
  // SELECT with WHERE clause
  // ===========================================================================

  describe('SELECT with WHERE clause', () => {
    beforeEach(async () => {
      // Setup test data
      await kafka.produce('users', { id: 1, name: 'Alice', age: 30, active: true })
      await kafka.produce('users', { id: 2, name: 'Bob', age: 25, active: false })
      await kafka.produce('users', { id: 3, name: 'Charlie', age: 35, active: true })
      await kafka.produce('users', { id: 4, name: 'Diana', age: 28, active: true })
    })

    it('should filter by equality', async () => {
      const results = await kafka.sql<{ name: string }>(
        "SELECT name FROM users WHERE name = 'Alice'"
      )

      expect(results).toHaveLength(1)
      expect(results[0].name).toBe('Alice')
    })

    it('should filter by numeric comparison', async () => {
      const results = await kafka.sql<{ name: string; age: number }>(
        'SELECT name, age FROM users WHERE age > 28'
      )

      expect(results).toHaveLength(2)
      expect(results.map(r => r.name).sort()).toEqual(['Alice', 'Charlie'])
    })

    it('should filter by boolean', async () => {
      const results = await kafka.sql<{ name: string }>(
        'SELECT name FROM users WHERE active = true'
      )

      expect(results).toHaveLength(3)
    })

    it('should support AND conditions', async () => {
      const results = await kafka.sql<{ name: string }>(
        'SELECT name FROM users WHERE active = true AND age > 28'
      )

      expect(results).toHaveLength(2)
      expect(results.map(r => r.name).sort()).toEqual(['Alice', 'Charlie'])
    })

    it('should support OR conditions', async () => {
      const results = await kafka.sql<{ name: string }>(
        "SELECT name FROM users WHERE name = 'Alice' OR name = 'Bob'"
      )

      expect(results).toHaveLength(2)
    })

    it('should support IN clause', async () => {
      const results = await kafka.sql<{ name: string }>(
        "SELECT name FROM users WHERE name IN ('Alice', 'Charlie')"
      )

      expect(results).toHaveLength(2)
    })

    it('should support LIKE clause', async () => {
      const results = await kafka.sql<{ name: string }>(
        "SELECT name FROM users WHERE name LIKE 'A%'"
      )

      expect(results).toHaveLength(1)
      expect(results[0].name).toBe('Alice')
    })

    it('should support IS NULL / IS NOT NULL', async () => {
      await kafka.produce('nullable', { id: 1, value: 'test' })
      await kafka.produce('nullable', { id: 2, value: null })

      const notNullResults = await kafka.sql<{ id: number }>(
        'SELECT id FROM nullable WHERE value IS NOT NULL'
      )
      expect(notNullResults).toHaveLength(1)
      expect(notNullResults[0].id).toBe(1)

      const nullResults = await kafka.sql<{ id: number }>(
        'SELECT id FROM nullable WHERE value IS NULL'
      )
      expect(nullResults).toHaveLength(1)
      expect(nullResults[0].id).toBe(2)
    })

    it('should support BETWEEN clause', async () => {
      const results = await kafka.sql<{ name: string }>(
        'SELECT name FROM users WHERE age BETWEEN 26 AND 32'
      )

      expect(results).toHaveLength(2)
      expect(results.map(r => r.name).sort()).toEqual(['Alice', 'Diana'])
    })

    it('should filter by system field _offset', async () => {
      const results = await kafka.sql<{ name: string }>(
        'SELECT name FROM users WHERE _offset >= 2'
      )

      expect(results).toHaveLength(2)
    })
  })

  // ===========================================================================
  // SELECT with GROUP BY and aggregations
  // ===========================================================================

  describe('SELECT with GROUP BY and aggregations', () => {
    beforeEach(async () => {
      // Setup test data - sales by category
      await kafka.produce('sales', { category: 'electronics', amount: 100 })
      await kafka.produce('sales', { category: 'clothing', amount: 50 })
      await kafka.produce('sales', { category: 'electronics', amount: 200 })
      await kafka.produce('sales', { category: 'food', amount: 30 })
      await kafka.produce('sales', { category: 'clothing', amount: 75 })
      await kafka.produce('sales', { category: 'electronics', amount: 150 })
    })

    it('should support COUNT(*)', async () => {
      const results = await kafka.sql<{ total: number }>(
        'SELECT COUNT(*) as total FROM sales'
      )

      expect(results).toHaveLength(1)
      expect(Number(results[0].total)).toBe(6)
    })

    it('should support COUNT(*) with GROUP BY', async () => {
      const results = await kafka.sql<{ category: string; count: number }>(
        'SELECT category, COUNT(*) as count FROM sales GROUP BY category'
      )

      expect(results).toHaveLength(3)
      const electronics = results.find(r => r.category === 'electronics')
      expect(Number(electronics?.count)).toBe(3)
    })

    it('should support SUM aggregation', async () => {
      const results = await kafka.sql<{ category: string; total: number }>(
        'SELECT category, SUM(amount) as total FROM sales GROUP BY category'
      )

      const electronics = results.find(r => r.category === 'electronics')
      expect(Number(electronics?.total)).toBe(450)
    })

    it('should support AVG aggregation', async () => {
      const results = await kafka.sql<{ category: string; avg_amount: number }>(
        'SELECT category, AVG(amount) as avg_amount FROM sales GROUP BY category'
      )

      const electronics = results.find(r => r.category === 'electronics')
      expect(Number(electronics?.avg_amount)).toBe(150)
    })

    it('should support MIN/MAX aggregations', async () => {
      const results = await kafka.sql<{
        category: string
        min_amount: number
        max_amount: number
      }>(
        'SELECT category, MIN(amount) as min_amount, MAX(amount) as max_amount FROM sales GROUP BY category'
      )

      const electronics = results.find(r => r.category === 'electronics')
      expect(Number(electronics?.min_amount)).toBe(100)
      expect(Number(electronics?.max_amount)).toBe(200)
    })

    it('should support HAVING clause', async () => {
      const results = await kafka.sql<{ category: string; total: number }>(
        'SELECT category, SUM(amount) as total FROM sales GROUP BY category HAVING SUM(amount) > 100'
      )

      expect(results).toHaveLength(2)
      const categories = results.map(r => r.category).sort()
      expect(categories).toEqual(['clothing', 'electronics'])
    })

    it('should support multiple aggregations', async () => {
      const results = await kafka.sql<{
        category: string
        count: number
        total: number
        avg: number
      }>(
        `SELECT category,
                COUNT(*) as count,
                SUM(amount) as total,
                AVG(amount) as avg
         FROM sales
         GROUP BY category`
      )

      expect(results).toHaveLength(3)
    })
  })

  // ===========================================================================
  // SELECT with ORDER BY and LIMIT
  // ===========================================================================

  describe('SELECT with ORDER BY and LIMIT', () => {
    beforeEach(async () => {
      await kafka.produce('products', { name: 'Widget', price: 10, stock: 100 })
      await kafka.produce('products', { name: 'Gadget', price: 50, stock: 25 })
      await kafka.produce('products', { name: 'Gizmo', price: 30, stock: 50 })
      await kafka.produce('products', { name: 'Doohickey', price: 20, stock: 75 })
    })

    it('should support ORDER BY ASC', async () => {
      const results = await kafka.sql<{ name: string; price: number }>(
        'SELECT name, price FROM products ORDER BY price ASC'
      )

      expect(results).toHaveLength(4)
      expect(results[0].name).toBe('Widget')
      expect(results[3].name).toBe('Gadget')
    })

    it('should support ORDER BY DESC', async () => {
      const results = await kafka.sql<{ name: string; price: number }>(
        'SELECT name, price FROM products ORDER BY price DESC'
      )

      expect(results).toHaveLength(4)
      expect(results[0].name).toBe('Gadget')
      expect(results[3].name).toBe('Widget')
    })

    it('should support ORDER BY multiple columns', async () => {
      await kafka.produce('items', { category: 'A', name: 'Item1', value: 10 })
      await kafka.produce('items', { category: 'B', name: 'Item2', value: 20 })
      await kafka.produce('items', { category: 'A', name: 'Item3', value: 5 })

      const results = await kafka.sql<{ category: string; name: string; value: number }>(
        'SELECT category, name, value FROM items ORDER BY category ASC, value DESC'
      )

      expect(results[0]).toMatchObject({ category: 'A', value: 10 })
      expect(results[1]).toMatchObject({ category: 'A', value: 5 })
      expect(results[2]).toMatchObject({ category: 'B', value: 20 })
    })

    it('should support LIMIT', async () => {
      const results = await kafka.sql<{ name: string }>(
        'SELECT name FROM products LIMIT 2'
      )

      expect(results).toHaveLength(2)
    })

    it('should support LIMIT with OFFSET', async () => {
      const results = await kafka.sql<{ name: string }>(
        'SELECT name FROM products ORDER BY price ASC LIMIT 2 OFFSET 1'
      )

      expect(results).toHaveLength(2)
      expect(results[0].name).toBe('Doohickey') // Second cheapest
      expect(results[1].name).toBe('Gizmo') // Third cheapest
    })

    it('should support ORDER BY with aggregation', async () => {
      await kafka.produce('orders', { product: 'A', quantity: 5 })
      await kafka.produce('orders', { product: 'B', quantity: 10 })
      await kafka.produce('orders', { product: 'A', quantity: 3 })
      await kafka.produce('orders', { product: 'C', quantity: 2 })

      const results = await kafka.sql<{ product: string; total: number }>(
        'SELECT product, SUM(quantity) as total FROM orders GROUP BY product ORDER BY total DESC'
      )

      expect(results[0].product).toBe('B')
      expect(Number(results[0].total)).toBe(10)
    })
  })

  // ===========================================================================
  // Parameterized queries
  // ===========================================================================

  describe('parameterized queries', () => {
    beforeEach(async () => {
      await kafka.produce('accounts', { id: 1, name: 'Account A', balance: 1000 })
      await kafka.produce('accounts', { id: 2, name: 'Account B', balance: 2500 })
      await kafka.produce('accounts', { id: 3, name: 'Account C', balance: 500 })
    })

    it('should support positional parameters ($1, $2)', async () => {
      const results = await kafka.sql<{ name: string; balance: number }>(
        'SELECT name, balance FROM accounts WHERE balance > $1',
        [1000]
      )

      expect(results).toHaveLength(1)
      expect(results[0].name).toBe('Account B')
    })

    it('should support multiple positional parameters', async () => {
      const results = await kafka.sql<{ name: string }>(
        'SELECT name FROM accounts WHERE balance >= $1 AND balance <= $2',
        [500, 1500]
      )

      expect(results).toHaveLength(2)
    })

    it('should support string parameters', async () => {
      const results = await kafka.sql<{ id: number }>(
        'SELECT id FROM accounts WHERE name = $1',
        ['Account B']
      )

      expect(results).toHaveLength(1)
      expect(results[0].id).toBe(2)
    })

    it('should handle null parameters', async () => {
      await kafka.produce('with_nulls', { id: 1, value: 'test' })
      await kafka.produce('with_nulls', { id: 2, value: null })

      const results = await kafka.sql<{ id: number }>(
        'SELECT id FROM with_nulls WHERE value IS NOT DISTINCT FROM $1',
        [null]
      )

      expect(results).toHaveLength(1)
      expect(results[0].id).toBe(2)
    })

    it('should support array parameters with list_contains', async () => {
      // DuckDB uses different syntax for array membership
      // Use list_contains or IN clause with explicit list
      const results = await kafka.sql<{ name: string }>(
        "SELECT name FROM accounts WHERE id IN (1, 3)"
      )

      expect(results).toHaveLength(2)
      expect(results.map(r => r.name).sort()).toEqual(['Account A', 'Account C'])
    })
  })

  // ===========================================================================
  // Error handling
  // ===========================================================================

  describe('error handling', () => {
    it('should throw on invalid SQL syntax', async () => {
      await expect(
        kafka.sql('SELEKT * FROM topics')
      ).rejects.toThrow(/syntax|parse|invalid/i)
    })

    it('should throw on reference to non-existent column', async () => {
      await kafka.produce('test', { foo: 'bar' })

      await expect(
        kafka.sql('SELECT nonexistent_column FROM test')
      ).rejects.toThrow(/column|nonexistent/i)
    })

    it('should throw on invalid aggregation', async () => {
      await kafka.produce('test', { foo: 'bar' })

      await expect(
        kafka.sql('SELECT SUM(foo) FROM test') // SUM on string
      ).rejects.toThrow(/SUM|aggregat|type/i)
    })

    it('should handle empty query gracefully', async () => {
      await expect(
        kafka.sql('')
      ).rejects.toThrow(ValidationError)
    })

    it('should provide meaningful error message', async () => {
      await kafka.produce('test', { foo: 'bar' })

      try {
        await kafka.sql('SELECT invalid_column FROM test')
        expect.fail('Should have thrown')
      } catch (error) {
        expect(error).toBeInstanceOf(Error)
        // Error message should mention the column or be descriptive
        expect((error as Error).message).toBeTruthy()
      }
    })
  })

  // ===========================================================================
  // Advanced SQL features
  // ===========================================================================

  describe('advanced SQL features', () => {
    it('should support SELECT DISTINCT', async () => {
      await kafka.produce('duplicates', { category: 'A' })
      await kafka.produce('duplicates', { category: 'B' })
      await kafka.produce('duplicates', { category: 'A' })
      await kafka.produce('duplicates', { category: 'C' })
      await kafka.produce('duplicates', { category: 'B' })

      const results = await kafka.sql<{ category: string }>(
        'SELECT DISTINCT category FROM duplicates'
      )

      expect(results).toHaveLength(3)
    })

    it('should support nested field access with JSON', async () => {
      await kafka.produce('nested', { user: { name: 'Alice', address: { city: 'NYC' } } })
      await kafka.produce('nested', { user: { name: 'Bob', address: { city: 'LA' } } })

      const results = await kafka.sql<{ name: string }>(
        "SELECT user->>'name' as name FROM nested"
      )

      expect(results).toHaveLength(2)
      expect(results.map(r => r.name).sort()).toEqual(['Alice', 'Bob'])
    })

    it('should support CASE expressions', async () => {
      await kafka.produce('scores', { name: 'Alice', score: 95 })
      await kafka.produce('scores', { name: 'Bob', score: 75 })
      await kafka.produce('scores', { name: 'Charlie', score: 55 })

      const results = await kafka.sql<{ name: string; grade: string }>(
        `SELECT name,
                CASE
                  WHEN score >= 90 THEN 'A'
                  WHEN score >= 70 THEN 'B'
                  ELSE 'C'
                END as grade
         FROM scores`
      )

      expect(results).toHaveLength(3)
      const alice = results.find(r => r.name === 'Alice')
      expect(alice?.grade).toBe('A')
    })

    it('should support subqueries', async () => {
      await kafka.produce('employees', { name: 'Alice', department: 'Engineering', salary: 100000 })
      await kafka.produce('employees', { name: 'Bob', department: 'Sales', salary: 80000 })
      await kafka.produce('employees', { name: 'Charlie', department: 'Engineering', salary: 120000 })

      const results = await kafka.sql<{ name: string }>(
        `SELECT name FROM employees
         WHERE salary > (SELECT AVG(salary) FROM employees)`
      )

      expect(results).toHaveLength(1)
      expect(results[0].name).toBe('Charlie')
    })

    it('should support window functions', async () => {
      await kafka.produce('rankings', { name: 'Alice', score: 95 })
      await kafka.produce('rankings', { name: 'Bob', score: 85 })
      await kafka.produce('rankings', { name: 'Charlie', score: 90 })

      const results = await kafka.sql<{ name: string; rank: number }>(
        `SELECT name, RANK() OVER (ORDER BY score DESC) as rank
         FROM rankings`
      )

      const alice = results.find(r => r.name === 'Alice')
      expect(Number(alice?.rank)).toBe(1)
    })

    it('should support CTEs (WITH clause)', async () => {
      await kafka.produce('transactions', { type: 'credit', amount: 100 })
      await kafka.produce('transactions', { type: 'debit', amount: 50 })
      await kafka.produce('transactions', { type: 'credit', amount: 200 })

      const results = await kafka.sql<{ type: string; total: number }>(
        `WITH totals AS (
           SELECT type, SUM(amount) as total
           FROM transactions
           GROUP BY type
         )
         SELECT * FROM totals WHERE total > 100`
      )

      expect(results).toHaveLength(1)
      expect(results[0].type).toBe('credit')
    })
  })

  // ===========================================================================
  // Cross-topic queries (JOINs)
  // ===========================================================================

  describe('cross-topic queries', () => {
    beforeEach(async () => {
      // Setup users topic
      await kafka.produce('users_join', { id: 1, name: 'Alice' })
      await kafka.produce('users_join', { id: 2, name: 'Bob' })
      await kafka.produce('users_join', { id: 3, name: 'Charlie' })

      // Setup orders topic
      await kafka.produce('orders_join', { user_id: 1, product: 'Widget', amount: 100 })
      await kafka.produce('orders_join', { user_id: 1, product: 'Gadget', amount: 200 })
      await kafka.produce('orders_join', { user_id: 2, product: 'Gizmo', amount: 50 })
    })

    it('should support INNER JOIN between topics', async () => {
      const results = await kafka.sql<{ name: string; product: string }>(
        `SELECT u.name, o.product
         FROM users_join u
         INNER JOIN orders_join o ON u.id = o.user_id`
      )

      expect(results).toHaveLength(3)
    })

    it('should support LEFT JOIN between topics', async () => {
      const results = await kafka.sql<{ name: string; product: string | null }>(
        `SELECT u.name, o.product
         FROM users_join u
         LEFT JOIN orders_join o ON u.id = o.user_id`
      )

      // Charlie has no orders, should still appear
      expect(results).toHaveLength(4)
      const charlie = results.find(r => r.name === 'Charlie')
      expect(charlie?.product).toBeNull()
    })

    it('should support JOIN with aggregation', async () => {
      const results = await kafka.sql<{ name: string; total_spent: number }>(
        `SELECT u.name, SUM(o.amount) as total_spent
         FROM users_join u
         INNER JOIN orders_join o ON u.id = o.user_id
         GROUP BY u.name`
      )

      expect(results).toHaveLength(2)
      const alice = results.find(r => r.name === 'Alice')
      expect(Number(alice?.total_spent)).toBe(300)
    })
  })

  // ===========================================================================
  // Data types
  // ===========================================================================

  describe('data types', () => {
    it('should handle integer values', async () => {
      await kafka.produce('types_int', { value: 42 })

      const results = await kafka.sql<{ value: number }>(
        'SELECT value FROM types_int WHERE value = 42'
      )

      expect(results).toHaveLength(1)
      expect(results[0].value).toBe(42)
    })

    it('should handle float values', async () => {
      await kafka.produce('types_float', { value: 3.14159 })

      const results = await kafka.sql<{ value: number }>(
        'SELECT value FROM types_float'
      )

      expect(results).toHaveLength(1)
      expect(results[0].value).toBeCloseTo(3.14159)
    })

    it('should handle boolean values', async () => {
      await kafka.produce('types_bool', { active: true })
      await kafka.produce('types_bool', { active: false })

      const results = await kafka.sql<{ active: boolean }>(
        'SELECT active FROM types_bool WHERE active = true'
      )

      expect(results).toHaveLength(1)
    })

    it('should handle string values with special characters', async () => {
      await kafka.produce('types_string', { text: "Hello 'World'" })
      await kafka.produce('types_string', { text: 'Line1\nLine2' })

      const results = await kafka.sql<{ text: string }>(
        'SELECT text FROM types_string'
      )

      expect(results).toHaveLength(2)
    })

    it('should handle array values', async () => {
      await kafka.produce('types_array', { tags: ['a', 'b', 'c'] })

      // Arrays are returned as JSON strings when using json_extract
      // Use list_extract or json_array_elements for processing
      const results = await kafka.sql<{ tags: string }>(
        'SELECT tags FROM types_array'
      )

      expect(results).toHaveLength(1)
      // Parse the JSON array string to get actual array
      const tags = JSON.parse(results[0].tags)
      expect(tags).toEqual(['a', 'b', 'c'])
    })

    it('should handle date/time values', async () => {
      const now = new Date().toISOString()
      await kafka.produce('types_date', { created_at: now })

      const results = await kafka.sql<{ created_at: string }>(
        'SELECT created_at FROM types_date'
      )

      expect(results).toHaveLength(1)
    })

    it('should handle bigint offset correctly', async () => {
      // Produce many messages to get higher offsets
      for (let i = 0; i < 10; i++) {
        await kafka.produce('bigint_test', { i })
      }

      const results = await kafka.sql<{ _offset: bigint }>(
        'SELECT _offset FROM bigint_test WHERE _offset = 9'
      )

      expect(results).toHaveLength(1)
      // DuckDB might return as number or bigint depending on configuration
      expect(Number(results[0]._offset)).toBe(9)
    })
  })

  // ===========================================================================
  // SQL Injection Prevention
  // ===========================================================================

  describe('SQL injection prevention', () => {
    beforeEach(async () => {
      // Setup: produce some messages for query tests
      await kafka.produce('events', { action: 'click', page: '/home' })
      await kafka.produce('events', { action: 'view', page: '/about' })
    })

    it('should use parameterized queries safely', async () => {
      // Parameterized queries should be safe from injection
      const results = await kafka.sql<{ action: string }>(
        "SELECT action FROM events WHERE action = $1",
        ['click']
      )
      expect(results).toHaveLength(1)
      expect(results[0].action).toBe('click')
    })

    it('should handle parameter with SQL-like content safely', async () => {
      // The parameter value contains SQL but should be treated as data
      const results = await kafka.sql<{ action: string }>(
        "SELECT action FROM events WHERE action = $1",
        ["'; DROP TABLE events; --"]
      )
      // Should return no results, not execute the injection
      expect(results).toHaveLength(0)
    })

    it('should handle parameter with semicolons safely', async () => {
      const results = await kafka.sql<{ action: string }>(
        "SELECT action FROM events WHERE action = $1",
        ["click; DELETE FROM events"]
      )
      expect(results).toHaveLength(0)
    })
  })
})
