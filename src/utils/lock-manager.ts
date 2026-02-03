/**
 * Lock Manager - Reusable locking utilities for concurrent operations
 *
 * Provides simple mutex and keyed lock management patterns used
 * throughout KafkaLake for safe concurrent access to shared resources.
 */

/**
 * Simple mutex implementation for proper lock acquisition.
 * Uses a queue-based approach to prevent race conditions between
 * checking lock state and acquiring the lock.
 */
export class Mutex {
  private locked = false
  private readonly waitQueue: Array<() => void> = []

  /**
   * Acquire the lock. Returns a release function that must be called
   * when the critical section is complete.
   */
  async acquire(): Promise<() => void> {
    return new Promise((resolve) => {
      const tryAcquire = () => {
        if (!this.locked) {
          this.locked = true
          resolve(() => this.release())
        } else {
          this.waitQueue.push(tryAcquire)
        }
      }
      tryAcquire()
    })
  }

  private release(): void {
    this.locked = false
    const next = this.waitQueue.shift()
    if (next) {
      // Schedule next waiter on microtask to avoid stack overflow
      queueMicrotask(next)
    }
  }
}

/**
 * LockManager - Manages keyed locks for concurrent operations.
 *
 * Provides a simple way to execute async functions with exclusive access
 * to a named resource. Uses a promise-based approach where waiters
 * await the current lock holder's promise before acquiring.
 */
export class LockManager {
  private locks = new Map<string, Promise<void>>()

  /**
   * Execute a function with exclusive access to a named resource.
   *
   * @param key - The resource key to lock on
   * @param fn - The async function to execute while holding the lock
   * @returns The result of the function
   */
  async withLock<T>(key: string, fn: () => Promise<T>): Promise<T> {
    // Create new lock
    let resolve: () => void
    const lock = new Promise<void>((r) => {
      resolve = r
    })

    // Atomic check-and-set: get existing lock, wait, then re-check
    let existingLock = this.locks.get(key)
    while (existingLock) {
      await existingLock
      existingLock = this.locks.get(key)
    }
    this.locks.set(key, lock)

    try {
      return await fn()
    } finally {
      this.locks.delete(key)
      resolve!()
    }
  }

  /**
   * Acquire a lock and return a release function.
   * Useful when you need more control over lock lifetime.
   *
   * @param key - The resource key to lock on
   * @returns A release function that must be called to release the lock
   */
  async acquireLock(key: string): Promise<() => void> {
    let releaseLock: () => void
    const lockPromise = new Promise<void>((resolve) => {
      releaseLock = resolve
    })

    // Atomic check-and-set: get existing lock, wait, then re-check
    let existingLock = this.locks.get(key)
    while (existingLock) {
      await existingLock
      existingLock = this.locks.get(key)
    }
    this.locks.set(key, lockPromise)

    return () => {
      this.locks.delete(key)
      releaseLock!()
    }
  }

  /**
   * Check if a lock is currently held for a key
   */
  isLocked(key: string): boolean {
    return this.locks.has(key)
  }

  /**
   * Clear all locks (for testing)
   */
  clear(): void {
    this.locks.clear()
  }
}

/**
 * MutexManager - Manages keyed mutexes for proper queue-based locking
 *
 * Similar to LockManager but uses Mutex instances which properly queue
 * waiters to avoid race conditions between checking and acquiring.
 */
export class MutexManager {
  private mutexes = new Map<string, Mutex>()

  /**
   * Get or create a mutex for the given key
   */
  getMutex(key: string): Mutex {
    let mutex = this.mutexes.get(key)
    if (!mutex) {
      mutex = new Mutex()
      this.mutexes.set(key, mutex)
    }
    return mutex
  }

  /**
   * Execute a function with exclusive access to a named resource.
   *
   * @param key - The resource key to lock on
   * @param fn - The async function to execute while holding the lock
   * @returns The result of the function
   */
  async withLock<T>(key: string, fn: () => Promise<T>): Promise<T> {
    const mutex = this.getMutex(key)
    const release = await mutex.acquire()
    try {
      return await fn()
    } finally {
      release()
    }
  }

  /**
   * Clear all mutexes (for testing)
   */
  clear(): void {
    this.mutexes.clear()
  }
}
