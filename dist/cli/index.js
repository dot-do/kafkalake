#!/usr/bin/env bun
/**
 * KafkaLake CLI
 *
 * Command-line interface for KafkaLake operations:
 * - proxy: Start a Kafka wire protocol proxy to a KafkaLake endpoint
 * - dev: Start a local development server (coming soon)
 * - produce: Produce messages from CLI (coming soon)
 * - consume: Consume messages from CLI (coming soon)
 */
import { parseArgs } from 'node:util';
import { startProxy } from './proxy.js';
// ============================================================================
// Version & Help
// ============================================================================
const VERSION = '0.1.0';
const HELP_TEXT = `
kafkalake - Kafka reimagined for the lakehouse era

Usage: kafkalake <command> [options]

Commands:
  proxy     Start a Kafka wire protocol proxy to a KafkaLake endpoint
  help      Show this help message
  version   Show version information

Options:
  -h, --help      Show help
  -v, --version   Show version

Examples:
  kafkalake proxy --target http://localhost:3456
  kafkalake proxy --target https://api.kafkalake.com --port 9093 --verbose
  kafkalake proxy --target kafkalake://remote.example.com --pool

For more information, visit: https://kafkalake.com/docs
`;
const PROXY_HELP_TEXT = `
kafkalake proxy - Start a Kafka wire protocol proxy to a KafkaLake endpoint

Usage: kafkalake proxy --target <url> [options]

Options:
  -t, --target <url>     Target KafkaLake endpoint URL (required)
  -p, --port <port>      Local Kafka protocol port to listen on (default: 9092)
  -h, --host <host>      Local host to bind to (default: 127.0.0.1)
  --pool                 Enable connection pooling to KafkaLake backend
  --pool-size <size>     Maximum pool size (default: 10)
  --timeout <ms>         Request timeout in milliseconds (default: 30000)
  -v, --verbose          Enable wire protocol logging

Target URL Formats:
  http://host:port          HTTP endpoint
  https://host:port         HTTPS endpoint
  kafkalake://host:port     KafkaLake protocol (uses HTTPS)
  host:port                 Defaults to HTTP
  host                      Defaults to HTTP and port 3456

Examples:
  kafkalake proxy --target http://localhost:3456
  kafkalake proxy --target https://api.kafkalake.com --port 9093
  kafkalake proxy --target kafkalake://remote.example.com --verbose
  kafkalake proxy --target https://api.example.com --pool --pool-size 20
  kafkalake proxy --target http://localhost:3456 --timeout 60000
`;
// ============================================================================
// Main CLI Entry Point
// ============================================================================
async function main() {
    const args = process.argv.slice(2);
    // No arguments - show help
    if (args.length === 0) {
        console.log(HELP_TEXT);
        process.exit(0);
    }
    const command = args[0];
    // Handle global flags
    if (command === '-h' || command === '--help' || command === 'help') {
        console.log(HELP_TEXT);
        process.exit(0);
    }
    if (command === '-v' || command === '--version' || command === 'version') {
        console.log(`kafkalake v${VERSION}`);
        process.exit(0);
    }
    // Route to command handlers
    switch (command) {
        case 'proxy':
            await handleProxyCommand(args.slice(1));
            break;
        case 'dev':
        case 'produce':
        case 'consume':
        case 'topics':
            console.log(`${command} command not yet implemented. Coming soon!`);
            process.exit(1);
            break;
        default:
            console.error(`Unknown command: ${command}`);
            console.log(HELP_TEXT);
            process.exit(1);
    }
}
async function handleProxyCommand(args) {
    // Check for help flag
    if (args.includes('-h') || args.includes('--help')) {
        console.log(PROXY_HELP_TEXT);
        process.exit(0);
    }
    // Parse proxy command options
    let options;
    try {
        const { values } = parseArgs({
            args,
            options: {
                target: {
                    type: 'string',
                    short: 't',
                },
                port: {
                    type: 'string',
                    short: 'p',
                    default: '9092',
                },
                host: {
                    type: 'string',
                    short: 'h',
                    default: '127.0.0.1',
                },
                pool: {
                    type: 'boolean',
                    default: false,
                },
                'pool-size': {
                    type: 'string',
                    default: '10',
                },
                timeout: {
                    type: 'string',
                    default: '30000',
                },
                verbose: {
                    type: 'boolean',
                    short: 'v',
                    default: false,
                },
            },
            allowPositionals: true,
        });
        // Target is required
        if (!values.target) {
            console.error('Error: --target is required');
            console.log(PROXY_HELP_TEXT);
            process.exit(1);
        }
        options = {
            target: values.target,
            port: parseInt(values.port, 10),
            host: values.host,
            pool: values.pool,
            poolSize: parseInt(values['pool-size'], 10),
            timeout: parseInt(values.timeout, 10),
            verbose: values.verbose,
        };
        // Validate port
        if (isNaN(options.port) || options.port < 1 || options.port > 65535) {
            console.error(`Invalid port: ${values.port}. Port must be between 1 and 65535.`);
            process.exit(1);
        }
        // Validate pool size
        if (isNaN(options.poolSize) || options.poolSize < 1) {
            console.error(`Invalid pool size: ${values['pool-size']}. Pool size must be at least 1.`);
            process.exit(1);
        }
        // Validate timeout
        if (isNaN(options.timeout) || options.timeout < 1000) {
            console.error(`Invalid timeout: ${values.timeout}. Timeout must be at least 1000ms.`);
            process.exit(1);
        }
    }
    catch (error) {
        console.error('Error parsing arguments:', error.message);
        console.log(PROXY_HELP_TEXT);
        process.exit(1);
    }
    // Start the proxy server
    await startProxy(options);
}
// ============================================================================
// Run CLI
// ============================================================================
main().catch((error) => {
    console.error('Fatal error:', error.message);
    process.exit(1);
});
//# sourceMappingURL=index.js.map