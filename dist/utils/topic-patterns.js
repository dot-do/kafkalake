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
 * Escape special regex characters in a string.
 *
 * Prefixes all characters that have special meaning in regular expressions
 * with a backslash, making the string safe for literal matching in a RegExp.
 *
 * @param str - The string to escape
 * @returns The input string with all regex metacharacters escaped
 *
 * @example
 * ```typescript
 * escapeRegex('foo.bar')   // 'foo\\.bar'
 * escapeRegex('a+b*c?')   // 'a\\+b\\*c\\?'
 * ```
 */
function escapeRegex(str) {
    return str.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}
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
export function patternToRegex(pattern) {
    if (pattern === '') {
        return /^$/;
    }
    // Handle special case of just ** (match everything)
    if (pattern === '**') {
        return /^.+$/;
    }
    // Split by segments
    const segments = pattern.split('.');
    const regexParts = [];
    for (let i = 0; i < segments.length; i++) {
        const segment = segments[i];
        if (segment === '**') {
            // ** matches one or more segments (at least one)
            // If it's the last segment, match everything after
            if (i === segments.length - 1) {
                regexParts.push('[^.]+(?:\\.[^.]+)*');
            }
            // If it's in the middle, match one or more segments followed by dot
            else {
                regexParts.push('[^.]+(?:\\.[^.]+)*');
            }
        }
        else if (segment === '*') {
            // * alone matches exactly one segment (non-empty)
            regexParts.push('[^.]+');
        }
        else if (segment.includes('*')) {
            // Segment contains * but is not just * (e.g., 'user-*' or '*-events')
            // Replace * with [^.]* (match any non-dot characters)
            // First escape everything except *
            const parts = segment.split('*');
            const escapedParts = parts.map(p => escapeRegex(p));
            regexParts.push(escapedParts.join('[^.]*'));
        }
        else {
            // Literal segment - escape special regex characters
            regexParts.push(escapeRegex(segment));
        }
    }
    // Join segments with escaped dots
    const regexStr = '^' + regexParts.join('\\.') + '$';
    return new RegExp(regexStr);
}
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
export function topicMatchesPattern(topic, pattern) {
    // Fast path for exact match
    if (pattern === topic) {
        return true;
    }
    // Fast path for no wildcards
    if (!pattern.includes('*')) {
        return pattern === topic;
    }
    const regex = patternToRegex(pattern);
    return regex.test(topic);
}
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
export function matchTopicPattern(topics, pattern) {
    // Fast path for ** (match all)
    if (pattern === '**') {
        return [...topics];
    }
    const regex = patternToRegex(pattern);
    return topics.filter(topic => regex.test(topic));
}
/**
 * Check if a pattern contains wildcards
 *
 * @param pattern - Topic pattern to check
 * @returns true if pattern contains * or **
 */
export function hasWildcards(pattern) {
    return pattern.includes('*');
}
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
export function getPatternPrefix(pattern) {
    const starIndex = pattern.indexOf('*');
    if (starIndex === -1) {
        // No wildcard, entire pattern is the prefix
        return pattern;
    }
    if (starIndex === 0) {
        // Starts with wildcard
        return '';
    }
    // Find the last dot before the wildcard
    const prefix = pattern.slice(0, starIndex);
    const lastDot = prefix.lastIndexOf('.');
    if (lastDot === -1) {
        return '';
    }
    return prefix.slice(0, lastDot);
}
//# sourceMappingURL=topic-patterns.js.map