/**
 * Tests for structured logging interface
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import {
  noopLogger,
  consoleLogger,
  createNoopLogger,
  createConsoleLogger,
} from '../../src/logging/index.js'
import type { Logger } from '../../src/types.js'

// Console capture helpers
let debugOutput: string[][] = []
let infoOutput: string[][] = []
let warnOutput: string[][] = []
let errorOutput: string[][] = []

const originalDebug = console.debug
const originalInfo = console.info
const originalWarn = console.warn
const originalError = console.error

function captureConsole() {
  debugOutput = []
  infoOutput = []
  warnOutput = []
  errorOutput = []
  console.debug = (...args: unknown[]) => debugOutput.push(args.map(String))
  console.info = (...args: unknown[]) => infoOutput.push(args.map(String))
  console.warn = (...args: unknown[]) => warnOutput.push(args.map(String))
  console.error = (...args: unknown[]) => errorOutput.push(args.map(String))
}

function restoreConsole() {
  console.debug = originalDebug
  console.info = originalInfo
  console.warn = originalWarn
  console.error = originalError
}

describe('noopLogger', () => {
  it('should accept debug calls without error', () => {
    expect(() => noopLogger.debug('test message')).not.toThrow()
    expect(() => noopLogger.debug('test message', { key: 'value' })).not.toThrow()
  })

  it('should accept info calls without error', () => {
    expect(() => noopLogger.info('test message')).not.toThrow()
    expect(() => noopLogger.info('test message', { key: 'value' })).not.toThrow()
  })

  it('should accept warn calls without error', () => {
    expect(() => noopLogger.warn('test message')).not.toThrow()
    expect(() => noopLogger.warn('test message', { key: 'value' })).not.toThrow()
  })

  it('should accept error calls without error', () => {
    expect(() => noopLogger.error('test message')).not.toThrow()
    expect(() => noopLogger.error('test message', new Error('test'))).not.toThrow()
    expect(() => noopLogger.error('test message', new Error('test'), { key: 'value' })).not.toThrow()
  })

  it('should not produce any output', () => {
    captureConsole()

    noopLogger.debug('should not appear')
    noopLogger.info('should not appear')
    noopLogger.warn('should not appear')
    noopLogger.error('should not appear')

    expect(debugOutput.length).toBe(0)
    expect(infoOutput.length).toBe(0)
    expect(warnOutput.length).toBe(0)
    expect(errorOutput.length).toBe(0)

    restoreConsole()
  })
})

describe('consoleLogger', () => {
  beforeEach(() => {
    captureConsole()
  })

  afterEach(() => {
    restoreConsole()
  })

  it('should output debug messages to console.debug', () => {
    consoleLogger.debug('test debug')
    expect(debugOutput.length).toBe(1)
    expect(debugOutput[0][0]).toBe('[kafkalake] test debug')

    consoleLogger.debug('test debug with context', { key: 'value' })
    expect(debugOutput.length).toBe(2)
    expect(debugOutput[1][0]).toBe('[kafkalake] test debug with context')
    expect(debugOutput[1][1]).toContain('key')
  })

  it('should output info messages to console.info', () => {
    consoleLogger.info('test info')
    expect(infoOutput.length).toBe(1)
    expect(infoOutput[0][0]).toBe('[kafkalake] test info')

    consoleLogger.info('test info with context', { topic: 'events' })
    expect(infoOutput.length).toBe(2)
    expect(infoOutput[1][0]).toBe('[kafkalake] test info with context')
    expect(infoOutput[1][1]).toContain('topic')
  })

  it('should output warn messages to console.warn', () => {
    consoleLogger.warn('test warn')
    expect(warnOutput.length).toBe(1)
    expect(warnOutput[0][0]).toBe('[kafkalake] test warn')

    consoleLogger.warn('test warn with context', { partition: 0 })
    expect(warnOutput.length).toBe(2)
    expect(warnOutput[1][0]).toBe('[kafkalake] test warn with context')
    expect(warnOutput[1][1]).toContain('partition')
  })

  it('should output error messages to console.error', () => {
    consoleLogger.error('test error')
    expect(errorOutput.length).toBe(1)
    expect(errorOutput[0][0]).toBe('[kafkalake] test error')

    const err = new Error('test')
    consoleLogger.error('test error with err', err)
    expect(errorOutput.length).toBe(2)
    expect(errorOutput[1][0]).toBe('[kafkalake] test error with err')

    consoleLogger.error('test error with context', err, { topic: 'events' })
    expect(errorOutput.length).toBe(3)
    expect(errorOutput[2][0]).toBe('[kafkalake] test error with context')
  })
})

describe('createNoopLogger', () => {
  it('should create a new noop logger instance', () => {
    const logger = createNoopLogger()
    expect(logger).not.toBe(noopLogger) // Different instance
    expect(() => logger.debug('test')).not.toThrow()
    expect(() => logger.info('test')).not.toThrow()
    expect(() => logger.warn('test')).not.toThrow()
    expect(() => logger.error('test')).not.toThrow()
  })
})

describe('createConsoleLogger', () => {
  it('should create a new console logger instance', () => {
    const logger = createConsoleLogger()
    expect(logger).not.toBe(consoleLogger) // Different instance

    captureConsole()
    logger.info('test')
    expect(infoOutput.length).toBe(1)
    expect(infoOutput[0][0]).toBe('[kafkalake] test')
    restoreConsole()
  })
})

describe('Custom Logger Implementation', () => {
  it('should allow custom implementation that collects logs', () => {
    const collectedLogs: Array<{
      level: 'debug' | 'info' | 'warn' | 'error'
      message: string
      error?: unknown
      context?: Record<string, unknown>
    }> = []

    const customLogger: Logger = {
      debug(message, context) {
        collectedLogs.push({ level: 'debug', message, context })
      },
      info(message, context) {
        collectedLogs.push({ level: 'info', message, context })
      },
      warn(message, context) {
        collectedLogs.push({ level: 'warn', message, context })
      },
      error(message, error, context) {
        collectedLogs.push({ level: 'error', message, error, context })
      },
    }

    customLogger.debug('Debug message', { topic: 'events' })
    customLogger.info('Info message', { partition: 0 })
    customLogger.warn('Warning message')
    const err = new Error('test error')
    customLogger.error('Error message', err, { offset: 42 })

    expect(collectedLogs.length).toBe(4)
    expect(collectedLogs[0]).toEqual({
      level: 'debug',
      message: 'Debug message',
      context: { topic: 'events' },
    })
    expect(collectedLogs[1]).toEqual({
      level: 'info',
      message: 'Info message',
      context: { partition: 0 },
    })
    expect(collectedLogs[2]).toEqual({
      level: 'warn',
      message: 'Warning message',
      context: undefined,
    })
    expect(collectedLogs[3]).toEqual({
      level: 'error',
      message: 'Error message',
      error: err,
      context: { offset: 42 },
    })
  })
})

describe('Logger type in KafkaLakeOptions', () => {
  it('should be assignable as a KafkaLakeOptions property', () => {
    // Type-level test: ensure Logger type works with the options
    const logger: Logger = noopLogger
    const _options = {
      logger,
    }
    expect(_options.logger).toBe(noopLogger)
  })
})
