/**
 * CLI Shared Utilities
 *
 * Common utilities shared across KafkaLake CLI commands:
 * - ANSI color codes for terminal output
 * - Formatting functions for bytes, duration, etc.
 * - Connection string parsing
 *
 * @module cli/utils
 */
/**
 * Core ANSI color codes used across CLI commands.
 */
export interface CoreColors {
    reset: string;
    bright: string;
    dim: string;
    red: string;
    green: string;
    yellow: string;
    blue: string;
    cyan: string;
}
/**
 * Core ANSI color codes for terminal output.
 */
export declare const colors: CoreColors;
/**
 * Empty color codes for non-TTY output.
 */
export declare const noColors: CoreColors;
/**
 * Check if colors should be used (TTY detection).
 */
export declare function shouldUseColors(): boolean;
/**
 * Get core color codes based on TTY detection.
 */
export declare function getColors(): CoreColors;
/**
 * Format bytes to human-readable string.
 *
 * @param bytes - Number of bytes
 * @returns Formatted string (e.g., "1.50 MB")
 */
export declare function formatBytes(bytes: number): string;
/**
 * Format duration in milliseconds to human-readable string.
 *
 * @param ms - Duration in milliseconds
 * @returns Formatted string (e.g., "2m 30s")
 */
export declare function formatDuration(ms: number): string;
/**
 * Format a number with thousands separators.
 *
 * @param num - Number to format
 * @returns Formatted string (e.g., "1,234,567")
 */
export declare function formatNumber(num: number): string;
/**
 * Print a success message in green.
 */
export declare function printSuccess(message: string): void;
/**
 * Print an error message in red.
 */
export declare function printError(message: string): void;
/**
 * Print a warning message in yellow.
 */
export declare function printWarning(message: string): void;
/**
 * Print an info message in cyan.
 */
export declare function printInfo(message: string): void;
/**
 * Print a dimmed message.
 */
export declare function printDim(message: string): void;
/**
 * Parsed KafkaLake connection target information
 */
export interface ParsedTarget {
    /** Target hostname */
    host: string;
    /** Target port number */
    port: number;
    /** Protocol (http or https) */
    protocol: 'http' | 'https';
    /** Full URL for HTTP requests */
    url: string;
    /** API key (if specified in connection string) */
    apiKey?: string;
}
/**
 * Parse a KafkaLake connection string or URL
 *
 * Supported formats:
 * - http://host:port
 * - https://host:port
 * - kafkalake://host:port (defaults to https)
 * - host:port (defaults to http)
 * - host (defaults to http and port 3456)
 *
 * @param connectionString - Connection string to parse
 * @returns Parsed target information
 */
export declare function parseConnectionString(connectionString: string): ParsedTarget;
/**
 * Get current ISO timestamp string
 */
export declare function getTimestamp(): string;
//# sourceMappingURL=utils.d.ts.map