/**
 * Topic Pattern Matching Utilities
 *
 * Supports Kafka-style topic pattern matching:
 * - Single segment wildcard: * matches exactly one segment
 * - Multi-segment wildcard: ** matches one or more segments
 *
 * Examples:
 * - 'events.*' matches 'events.click', 'events.purchase'
 * - 'events.**' matches 'events.click', 'events.user.login', 'events.user.auth.oauth'
 * - 'app.*.log' matches 'app.events.log', 'app.metrics.log'
 * - '**.errors' matches 'system.errors', 'app.user.errors'
 */
/**
 * Convert a topic pattern to a regular expression
 *
 * Pattern syntax:
 * - '.' is a segment delimiter
 * - '*' matches exactly one segment (does not match empty) when alone
 * - '*' within text matches any characters except '.' (e.g., 'user-*' matches 'user-click')
 * - '**' matches one or more segments
 *
 * @param pattern - Topic pattern with wildcards
 * @returns RegExp that matches the pattern
 */
export declare function patternToRegex(pattern: string): RegExp;
/**
 * Check if a topic name matches a pattern
 *
 * @param topic - Topic name to check
 * @param pattern - Pattern with wildcards
 * @returns true if topic matches pattern
 *
 * @example
 * ```typescript
 * topicMatchesPattern('events.click', 'events.*')     // true
 * topicMatchesPattern('events.user.login', 'events.*') // false
 * topicMatchesPattern('events.user.login', 'events.**') // true
 * ```
 */
export declare function topicMatchesPattern(topic: string, pattern: string): boolean;
/**
 * Filter a list of topics to those matching a pattern
 *
 * @param topics - Array of topic names
 * @param pattern - Pattern with wildcards
 * @returns Array of matching topic names
 *
 * @example
 * ```typescript
 * const topics = ['events.click', 'events.purchase', 'logs.error']
 * matchTopicPattern(topics, 'events.*')
 * // => ['events.click', 'events.purchase']
 * ```
 */
export declare function matchTopicPattern(topics: string[], pattern: string): string[];
/**
 * Check if a pattern contains wildcards
 *
 * @param pattern - Topic pattern to check
 * @returns true if pattern contains * or **
 */
export declare function hasWildcards(pattern: string): boolean;
/**
 * Get the prefix of a pattern (everything before the first wildcard)
 *
 * Useful for optimizing topic listing by filtering to a prefix first.
 *
 * @param pattern - Topic pattern
 * @returns Static prefix before any wildcards
 *
 * @example
 * ```typescript
 * getPatternPrefix('events.user.*')  // 'events.user'
 * getPatternPrefix('events.**')      // 'events'
 * getPatternPrefix('*')              // ''
 * getPatternPrefix('events')         // 'events'
 * ```
 */
export declare function getPatternPrefix(pattern: string): string;
//# sourceMappingURL=topic-patterns.d.ts.map