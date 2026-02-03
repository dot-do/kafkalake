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

// ============================================================================
// ANSI Color Codes
// ============================================================================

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
export const colors: CoreColors = {
  reset: '\x1b[0m',
  bright: '\x1b[1m',
  dim: '\x1b[2m',
  red: '\x1b[31m',
  green: '\x1b[32m',
  yellow: '\x1b[33m',
  blue: '\x1b[34m',
  cyan: '\x1b[36m',
};

/**
 * Empty color codes for non-TTY output.
 */
export const noColors: CoreColors = {
  reset: '',
  bright: '',
  dim: '',
  red: '',
  green: '',
  yellow: '',
  blue: '',
  cyan: '',
};

/**
 * Check if colors should be used (TTY detection).
 */
export function shouldUseColors(): boolean {
  return process.stdout.isTTY !== false;
}

/**
 * Get core color codes based on TTY detection.
 */
export function getColors(): CoreColors {
  return shouldUseColors() ? colors : noColors;
}

// ============================================================================
// Formatting Utilities
// ============================================================================

/**
 * Format bytes to human-readable string.
 *
 * @param bytes - Number of bytes
 * @returns Formatted string (e.g., "1.50 MB")
 */
export function formatBytes(bytes: number): string {
  if (bytes === 0) return '0 B';

  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  const k = 1024;
  const i = Math.floor(Math.log(bytes) / Math.log(k));

  return `${(bytes / Math.pow(k, i)).toFixed(2)} ${units[i]}`;
}

/**
 * Format duration in milliseconds to human-readable string.
 *
 * @param ms - Duration in milliseconds
 * @returns Formatted string (e.g., "2m 30s")
 */
export function formatDuration(ms: number): string {
  if (ms < 1000) {
    return `${Math.round(ms)}ms`;
  }

  const seconds = ms / 1000;
  if (seconds < 60) {
    return `${seconds.toFixed(1)}s`;
  }

  const minutes = Math.floor(seconds / 60);
  const remainingSeconds = Math.floor(seconds % 60);
  return `${minutes}m ${remainingSeconds}s`;
}

/**
 * Format a number with thousands separators.
 *
 * @param num - Number to format
 * @returns Formatted string (e.g., "1,234,567")
 */
export function formatNumber(num: number): string {
  return num.toLocaleString();
}

// ============================================================================
// Console Output Helpers
// ============================================================================

/**
 * Print a success message in green.
 */
export function printSuccess(message: string): void {
  const c = getColors();
  console.log(`${c.green}${message}${c.reset}`);
}

/**
 * Print an error message in red.
 */
export function printError(message: string): void {
  const c = getColors();
  console.error(`${c.red}${message}${c.reset}`);
}

/**
 * Print a warning message in yellow.
 */
export function printWarning(message: string): void {
  const c = getColors();
  console.log(`${c.yellow}${message}${c.reset}`);
}

/**
 * Print an info message in cyan.
 */
export function printInfo(message: string): void {
  const c = getColors();
  console.log(`${c.cyan}${message}${c.reset}`);
}

/**
 * Print a dimmed message.
 */
export function printDim(message: string): void {
  const c = getColors();
  console.log(`${c.dim}${message}${c.reset}`);
}

// ============================================================================
// Connection String Parsing
// ============================================================================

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
  apiKey?: string | undefined;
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
export function parseConnectionString(connectionString: string): ParsedTarget {
  // Check for http:// or https:// prefix
  if (connectionString.startsWith('http://') || connectionString.startsWith('https://')) {
    const url = new URL(connectionString);
    const protocol = url.protocol === 'https:' ? 'https' : 'http';
    const defaultPort = protocol === 'https' ? 443 : 3456;
    const port = url.port ? parseInt(url.port, 10) : defaultPort;
    const apiKey = url.username || url.searchParams.get('apiKey') || undefined;

    return {
      host: url.hostname || 'localhost',
      port,
      protocol,
      url: `${protocol}://${url.hostname || 'localhost'}:${port}`,
      apiKey,
    };
  }

  // Check for kafkalake:// prefix (defaults to https)
  if (connectionString.startsWith('kafkalake://')) {
    const withoutPrefix = connectionString.slice('kafkalake://'.length);
    const hostPortMatch = withoutPrefix.match(/^([^:/?]+)(?::(\d+))?/);

    if (hostPortMatch) {
      const host = hostPortMatch[1] ?? 'localhost';
      const port = hostPortMatch[2] ? parseInt(hostPortMatch[2], 10) : 443;
      return {
        host,
        port,
        protocol: 'https',
        url: `https://${host}:${port}`,
      };
    }
  }

  // Check for host:port format
  const hostPortMatch = connectionString.match(/^([^:]+):(\d+)$/);
  if (hostPortMatch) {
    const host = hostPortMatch[1] ?? 'localhost';
    const port = parseInt(hostPortMatch[2] ?? '3456', 10);
    return {
      host,
      port,
      protocol: 'http',
      url: `http://${host}:${port}`,
    };
  }

  // Just a hostname, use defaults
  return {
    host: connectionString,
    port: 3456,
    protocol: 'http',
    url: `http://${connectionString}:3456`,
  };
}

// ============================================================================
// Timestamp Utilities
// ============================================================================

/**
 * Get current ISO timestamp string
 */
export function getTimestamp(): string {
  return new Date().toISOString();
}
