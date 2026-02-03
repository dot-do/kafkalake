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
    locked = false;
    waitQueue = [];
    /**
     * Acquire the lock. Returns a release function that must be called
     * when the critical section is complete.
     */
    async acquire() {
        return new Promise((resolve) => {
            const tryAcquire = () => {
                if (!this.locked) {
                    this.locked = true;
                    resolve(() => this.release());
                }
                else {
                    this.waitQueue.push(tryAcquire);
                }
            };
            tryAcquire();
        });
    }
    release() {
        this.locked = false;
        const next = this.waitQueue.shift();
        if (next) {
            // Schedule next waiter on microtask to avoid stack overflow
            queueMicrotask(next);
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
    locks = new Map();
    /**
     * Execute a function with exclusive access to a named resource.
     *
     * @param key - The resource key to lock on
     * @param fn - The async function to execute while holding the lock
     * @returns The result of the function
     */
    async withLock(key, fn) {
        // Wait for existing lock
        while (this.locks.has(key)) {
            await this.locks.get(key);
        }
        // Create new lock
        let resolve;
        const lock = new Promise((r) => {
            resolve = r;
        });
        this.locks.set(key, lock);
        try {
            return await fn();
        }
        finally {
            this.locks.delete(key);
            resolve();
        }
    }
    /**
     * Acquire a lock and return a release function.
     * Useful when you need more control over lock lifetime.
     *
     * @param key - The resource key to lock on
     * @returns A release function that must be called to release the lock
     */
    async acquireLock(key) {
        // Wait for existing lock
        while (this.locks.has(key)) {
            await this.locks.get(key);
        }
        let releaseLock;
        const lockPromise = new Promise((resolve) => {
            releaseLock = resolve;
        });
        this.locks.set(key, lockPromise);
        return () => {
            this.locks.delete(key);
            releaseLock();
        };
    }
    /**
     * Check if a lock is currently held for a key
     */
    isLocked(key) {
        return this.locks.has(key);
    }
    /**
     * Clear all locks (for testing)
     */
    clear() {
        this.locks.clear();
    }
}
/**
 * MutexManager - Manages keyed mutexes for proper queue-based locking
 *
 * Similar to LockManager but uses Mutex instances which properly queue
 * waiters to avoid race conditions between checking and acquiring.
 */
export class MutexManager {
    mutexes = new Map();
    /**
     * Get or create a mutex for the given key
     */
    getMutex(key) {
        let mutex = this.mutexes.get(key);
        if (!mutex) {
            mutex = new Mutex();
            this.mutexes.set(key, mutex);
        }
        return mutex;
    }
    /**
     * Execute a function with exclusive access to a named resource.
     *
     * @param key - The resource key to lock on
     * @param fn - The async function to execute while holding the lock
     * @returns The result of the function
     */
    async withLock(key, fn) {
        const mutex = this.getMutex(key);
        const release = await mutex.acquire();
        try {
            return await fn();
        }
        finally {
            release();
        }
    }
    /**
     * Clear all mutexes (for testing)
     */
    clear() {
        this.mutexes.clear();
    }
}
//# sourceMappingURL=lock-manager.js.map