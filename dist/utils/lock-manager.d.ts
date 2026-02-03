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
export declare class Mutex {
    private locked;
    private readonly waitQueue;
    /**
     * Acquire the lock. Returns a release function that must be called
     * when the critical section is complete.
     */
    acquire(): Promise<() => void>;
    private release;
}
/**
 * LockManager - Manages keyed locks for concurrent operations.
 *
 * Provides a simple way to execute async functions with exclusive access
 * to a named resource. Uses a promise-based approach where waiters
 * await the current lock holder's promise before acquiring.
 */
export declare class LockManager {
    private locks;
    /**
     * Execute a function with exclusive access to a named resource.
     *
     * @param key - The resource key to lock on
     * @param fn - The async function to execute while holding the lock
     * @returns The result of the function
     */
    withLock<T>(key: string, fn: () => Promise<T>): Promise<T>;
    /**
     * Acquire a lock and return a release function.
     * Useful when you need more control over lock lifetime.
     *
     * @param key - The resource key to lock on
     * @returns A release function that must be called to release the lock
     */
    acquireLock(key: string): Promise<() => void>;
    /**
     * Check if a lock is currently held for a key
     */
    isLocked(key: string): boolean;
    /**
     * Clear all locks (for testing)
     */
    clear(): void;
}
/**
 * MutexManager - Manages keyed mutexes for proper queue-based locking
 *
 * Similar to LockManager but uses Mutex instances which properly queue
 * waiters to avoid race conditions between checking and acquiring.
 */
export declare class MutexManager {
    private mutexes;
    /**
     * Get or create a mutex for the given key
     */
    getMutex(key: string): Mutex;
    /**
     * Execute a function with exclusive access to a named resource.
     *
     * @param key - The resource key to lock on
     * @param fn - The async function to execute while holding the lock
     * @returns The result of the function
     */
    withLock<T>(key: string, fn: () => Promise<T>): Promise<T>;
    /**
     * Clear all mutexes (for testing)
     */
    clear(): void;
}
//# sourceMappingURL=lock-manager.d.ts.map