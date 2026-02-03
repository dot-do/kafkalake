/**
 * SASL Authentication Handler for Kafka Wire Protocol
 *
 * Implements SASL_PLAIN mechanism for authentication.
 * SASL_PLAIN format: NULL authzid NULL username NULL password
 *
 * @module wire-protocol/sasl-handler
 */

import { KafkaErrorCode } from './translator.js'

// =============================================================================
// SASL Configuration
// =============================================================================

/**
 * Supported SASL mechanisms
 */
export type SaslMechanism = 'PLAIN' | 'SCRAM-SHA-256'

/**
 * SASL authentication configuration
 */
export interface SaslConfig {
  /** Authentication mechanism to use */
  mechanism: SaslMechanism

  /** Map of username to password for authentication */
  users: Map<string, string>
}

// =============================================================================
// SASL Request/Response Types
// =============================================================================

/**
 * SaslHandshake request (API Key 17)
 * Client requests to authenticate using a specific mechanism
 */
export interface SaslHandshakeRequest {
  /** The SASL mechanism chosen by the client */
  mechanism: string
}

/**
 * SaslHandshake response
 * Server responds with supported mechanisms
 */
export interface SaslHandshakeResponse {
  /** Error code (0 = success, 33 = UnsupportedSaslMechanism) */
  errorCode: number

  /** List of SASL mechanisms supported by the server */
  mechanisms: string[]
}

/**
 * SaslAuthenticate request (API Key 36)
 * Client sends authentication credentials
 */
export interface SaslAuthenticateRequest {
  /** Authentication bytes (format depends on mechanism) */
  authBytes: Uint8Array
}

/**
 * SaslAuthenticate response
 * Server responds with authentication result
 */
export interface SaslAuthenticateResponse {
  /** Error code (0 = success, 58 = SaslAuthenticationFailed) */
  errorCode: number

  /** Optional error message */
  errorMessage?: string

  /** Response authentication bytes (empty for PLAIN) */
  authBytes: Uint8Array

  /** Session lifetime in milliseconds (0 = no expiry) */
  sessionLifetimeMs: bigint
}

// =============================================================================
// Authentication State
// =============================================================================

/**
 * Authentication state for a connection
 */
export interface AuthenticationState {
  /** Whether the connection has completed SASL handshake */
  handshakeCompleted: boolean

  /** The mechanism selected during handshake */
  selectedMechanism?: string

  /** Whether authentication was successful */
  authenticated: boolean

  /** Authenticated username (if authenticated) */
  username?: string

  /** Timestamp when authentication completed */
  authenticatedAt?: number
}

/**
 * Create initial authentication state for a new connection
 */
export function createAuthenticationState(): AuthenticationState {
  return {
    handshakeCompleted: false,
    authenticated: false,
  }
}

// =============================================================================
// SASL Handler
// =============================================================================

/**
 * SASL Authentication Handler
 *
 * Handles SASL_PLAIN authentication for Kafka wire protocol connections.
 *
 * @example
 * ```typescript
 * const handler = new SaslHandler({
 *   mechanism: 'PLAIN',
 *   users: new Map([
 *     ['admin', 'admin-secret'],
 *     ['user', 'user-password'],
 *   ]),
 * })
 *
 * // Handle handshake
 * const handshakeResponse = handler.handleHandshake({ mechanism: 'PLAIN' })
 *
 * // Handle authentication
 * const authResponse = handler.handleAuthenticate({
 *   authBytes: encodePlainCredentials('admin', 'admin-secret'),
 * })
 * ```
 */
export class SaslHandler {
  private readonly config: SaslConfig
  private readonly supportedMechanisms: string[]

  constructor(config: SaslConfig) {
    this.config = config
    // Currently only PLAIN is fully implemented
    this.supportedMechanisms = ['PLAIN']
  }

  /**
   * Handle SaslHandshake request
   *
   * Validates that the requested mechanism is supported and returns
   * the list of available mechanisms.
   *
   * @param request - The handshake request containing the requested mechanism
   * @param state - The connection's authentication state (will be mutated)
   * @returns Response indicating success/failure and available mechanisms
   */
  handleHandshake(
    request: SaslHandshakeRequest,
    state: AuthenticationState
  ): SaslHandshakeResponse {
    const requestedMechanism = request.mechanism.toUpperCase()

    // Check if the requested mechanism is supported
    if (!this.supportedMechanisms.includes(requestedMechanism)) {
      return {
        errorCode: KafkaErrorCode.UnsupportedSaslMechanism,
        mechanisms: this.supportedMechanisms,
      }
    }

    // Update state
    state.handshakeCompleted = true
    state.selectedMechanism = requestedMechanism

    return {
      errorCode: KafkaErrorCode.None,
      mechanisms: this.supportedMechanisms,
    }
  }

  /**
   * Handle SaslAuthenticate request
   *
   * Validates the authentication credentials based on the selected mechanism.
   * For PLAIN, parses the authBytes as NULL-separated authzid, username, password.
   *
   * @param request - The authenticate request containing credentials
   * @param state - The connection's authentication state (will be mutated)
   * @returns Response indicating authentication success/failure
   */
  handleAuthenticate(
    request: SaslAuthenticateRequest,
    state: AuthenticationState
  ): SaslAuthenticateResponse {
    // Check if handshake was completed
    if (!state.handshakeCompleted) {
      return {
        errorCode: KafkaErrorCode.IllegalSaslState,
        errorMessage: 'SASL handshake not completed',
        authBytes: new Uint8Array(0),
        sessionLifetimeMs: 0n,
      }
    }

    // Handle based on selected mechanism
    switch (state.selectedMechanism) {
      case 'PLAIN':
        return this.authenticatePlain(request.authBytes, state)

      default:
        return {
          errorCode: KafkaErrorCode.UnsupportedSaslMechanism,
          errorMessage: `Mechanism not implemented: ${state.selectedMechanism}`,
          authBytes: new Uint8Array(0),
          sessionLifetimeMs: 0n,
        }
    }
  }

  /**
   * Authenticate using PLAIN mechanism
   *
   * PLAIN format: [authzid] NUL username NUL password
   * - authzid is the authorization identity (optional, usually empty)
   * - username is the authentication identity
   * - password is the user's password
   *
   * @param authBytes - The authentication bytes in PLAIN format
   * @param state - The connection's authentication state (will be mutated)
   * @returns Response indicating authentication success/failure
   */
  private authenticatePlain(
    authBytes: Uint8Array,
    state: AuthenticationState
  ): SaslAuthenticateResponse {
    // Parse NULL-separated components: authzid NUL username NUL password
    const parts = this.splitByNull(authBytes)

    if (parts.length < 3) {
      return {
        errorCode: KafkaErrorCode.SaslAuthenticationFailed,
        errorMessage: 'Invalid PLAIN authentication format: expected authzid, username, password',
        authBytes: new Uint8Array(0),
        sessionLifetimeMs: 0n,
      }
    }

    // authzid (parts[0]) is typically empty for client authentication
    const username = parts[1]!
    const password = parts[2]!

    // Validate credentials
    const expectedPassword = this.config.users.get(username)

    if (expectedPassword === undefined) {
      return {
        errorCode: KafkaErrorCode.SaslAuthenticationFailed,
        errorMessage: 'Authentication failed: unknown user',
        authBytes: new Uint8Array(0),
        sessionLifetimeMs: 0n,
      }
    }

    if (!this.secureCompare(password, expectedPassword)) {
      return {
        errorCode: KafkaErrorCode.SaslAuthenticationFailed,
        errorMessage: 'Authentication failed: invalid credentials',
        authBytes: new Uint8Array(0),
        sessionLifetimeMs: 0n,
      }
    }

    // Authentication successful
    state.authenticated = true
    state.username = username
    state.authenticatedAt = Date.now()

    return {
      errorCode: KafkaErrorCode.None,
      authBytes: new Uint8Array(0),
      sessionLifetimeMs: 0n, // 0 means no expiry
    }
  }

  /**
   * Split bytes by NULL character (0x00)
   *
   * @param data - The data to split
   * @returns Array of strings decoded from UTF-8
   */
  private splitByNull(data: Uint8Array): string[] {
    const parts: string[] = []
    let start = 0

    for (let i = 0; i < data.length; i++) {
      if (data[i] === 0x00) {
        const part = data.slice(start, i)
        parts.push(new TextDecoder().decode(part))
        start = i + 1
      }
    }

    // Add the last part (after the last NULL)
    if (start < data.length) {
      const part = data.slice(start)
      parts.push(new TextDecoder().decode(part))
    } else if (start === data.length && data[data.length - 1] === 0x00) {
      // Handle trailing NULL
      parts.push('')
    }

    return parts
  }

  /**
   * Constant-time string comparison to prevent timing attacks
   *
   * @param a - First string
   * @param b - Second string
   * @returns true if strings are equal
   */
  private secureCompare(a: string, b: string): boolean {
    const encoder = new TextEncoder()
    const aBytes = encoder.encode(a)
    const bBytes = encoder.encode(b)

    // Always compare same length to prevent timing attacks
    const maxLen = Math.max(aBytes.length, bBytes.length)
    const aPadded = new Uint8Array(maxLen)
    const bPadded = new Uint8Array(maxLen)

    aPadded.set(aBytes)
    bPadded.set(bBytes)

    let result = aBytes.length === bBytes.length ? 0 : 1

    for (let i = 0; i < maxLen; i++) {
      result |= aPadded[i]! ^ bPadded[i]!
    }

    return result === 0
  }

  /**
   * Check if authentication is required based on config
   */
  isAuthenticationRequired(): boolean {
    return this.config.users.size > 0
  }

  /**
   * Get supported mechanisms
   */
  getSupportedMechanisms(): string[] {
    return [...this.supportedMechanisms]
  }
}

// =============================================================================
// Utility Functions
// =============================================================================

/**
 * Encode credentials in PLAIN format
 *
 * This is useful for testing and client-side credential encoding.
 *
 * @param username - The authentication identity
 * @param password - The user's password
 * @param authzid - The authorization identity (optional, usually empty)
 * @returns Uint8Array containing NULL-separated credentials
 *
 * @example
 * ```typescript
 * const authBytes = encodePlainCredentials('admin', 'secret')
 * // Returns: Uint8Array containing "" + NUL + "admin" + NUL + "secret"
 * ```
 */
export function encodePlainCredentials(
  username: string,
  password: string,
  authzid: string = ''
): Uint8Array {
  const encoder = new TextEncoder()
  const authzidBytes = encoder.encode(authzid)
  const usernameBytes = encoder.encode(username)
  const passwordBytes = encoder.encode(password)

  const result = new Uint8Array(
    authzidBytes.length + 1 + usernameBytes.length + 1 + passwordBytes.length
  )

  let offset = 0

  // authzid
  result.set(authzidBytes, offset)
  offset += authzidBytes.length

  // NULL separator
  result[offset++] = 0x00

  // username
  result.set(usernameBytes, offset)
  offset += usernameBytes.length

  // NULL separator
  result[offset++] = 0x00

  // password
  result.set(passwordBytes, offset)

  return result
}

/**
 * Create a SASL handler with the given configuration
 *
 * @param config - SASL configuration
 * @returns Configured SASL handler
 */
export function createSaslHandler(config: SaslConfig): SaslHandler {
  return new SaslHandler(config)
}
