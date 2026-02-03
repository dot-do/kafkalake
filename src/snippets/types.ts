/**
 * Analytics platform event types for snippet ingestion workers.
 *
 * Each interface models the event shape accepted by its respective
 * analytics platform API, matching the fields actually accessed
 * in the snippet handlers and validated in the test suite.
 */

// ---------------------------------------------------------------------------
// Snippet Handler Types
// ---------------------------------------------------------------------------

/**
 * Environment bindings for analytics snippet workers.
 * Provides access to KafkaLake for producing events.
 */
export interface AnalyticsSnippetEnv {
  KAFKALAKE: {
    produce: (topic: string, value: unknown, key?: string) => Promise<{ offset: bigint; partition: number }>
    produceMany: (topic: string, messages: { value: unknown; key?: string | undefined }[]) => Promise<{ offsets: bigint[]; partition: number }[]>
  }
}

/**
 * Extended Request interface for snippet handlers.
 */
export interface SnippetRequest extends Request {
  json(): Promise<unknown>
}

/**
 * Handler function type for analytics snippets.
 */
export type SnippetHandler = (request: SnippetRequest, env: AnalyticsSnippetEnv) => Promise<Response>

// ---------------------------------------------------------------------------
// Segment
// ---------------------------------------------------------------------------

export type SegmentEventType = 'track' | 'identify' | 'page' | 'screen' | 'group' | 'alias'

export interface SegmentEvent {
  type: SegmentEventType
  userId?: string
  anonymousId?: string
  event?: string
  properties?: Record<string, unknown>
  traits?: Record<string, unknown>
  timestamp?: string
  context?: Record<string, unknown>
}

export interface SegmentBatchPayload {
  batch?: SegmentEvent[]
}

// ---------------------------------------------------------------------------
// Amplitude
// ---------------------------------------------------------------------------

export interface AmplitudeEvent {
  user_id?: string
  device_id?: string
  event_type: string
  event_properties?: Record<string, unknown>
  user_properties?: Record<string, unknown>
  time?: number
  platform?: string
  revenue?: number
  quantity?: number
  productId?: string
}

export interface AmplitudeBatchPayload {
  api_key?: string
  events?: AmplitudeEvent[]
  options?: Record<string, unknown>
}

// ---------------------------------------------------------------------------
// Mixpanel
// ---------------------------------------------------------------------------

export interface MixpanelTrackEvent {
  event: string
  properties?: {
    distinct_id?: string
    time?: number
    $insert_id?: string
    $browser?: string
    $city?: string
    [key: string]: unknown
  }
}

export interface MixpanelProfileUpdate {
  $distinct_id: string
  $set?: Record<string, unknown>
  $set_once?: Record<string, unknown>
  $add?: Record<string, unknown>
  $append?: Record<string, unknown>
  $unset?: string[]
}

export type MixpanelEvent = MixpanelTrackEvent | MixpanelProfileUpdate

// ---------------------------------------------------------------------------
// PostHog
// ---------------------------------------------------------------------------

export interface PostHogEvent {
  event: string
  distinct_id?: string
  properties?: Record<string, unknown>
  timestamp?: string
}

export interface PostHogBatchPayload {
  batch?: PostHogEvent[]
  api_key?: string
}

// ---------------------------------------------------------------------------
// Google Analytics 4 (Measurement Protocol)
// ---------------------------------------------------------------------------

export interface GA4Event {
  name: string
  params?: Record<string, unknown>
}

export interface GA4Payload {
  client_id: string
  user_id?: string
  user_properties?: Record<string, { value: unknown }>
  timestamp_micros?: string
  consent?: {
    ad_user_data?: string
    ad_personalization?: string
  }
  events: GA4Event[]
}

export interface GA4EnrichedEvent extends GA4Event {
  client_id: string
  user_id?: string
  user_properties?: Record<string, { value: unknown }>
  timestamp_micros?: string
  consent?: GA4Payload['consent']
}

// ---------------------------------------------------------------------------
// OpenTelemetry (OTLP JSON)
// ---------------------------------------------------------------------------

export interface OTLPAttribute {
  key: string
  value: { stringValue?: string; intValue?: number; boolValue?: boolean; doubleValue?: number }
}

export interface OTLPResource {
  attributes?: OTLPAttribute[]
}

export interface OTLPSpan {
  traceId: string
  spanId: string
  name: string
  kind?: number
  startTimeUnixNano?: string
  endTimeUnixNano?: string
  attributes?: OTLPAttribute[]
}

export interface OTLPScopeSpans {
  spans?: OTLPSpan[]
}

export interface OTLPResourceSpans {
  resource?: OTLPResource
  scopeSpans?: OTLPScopeSpans[]
}

export interface OTLPMetric {
  name: string
  unit?: string
  histogram?: Record<string, unknown>
  sum?: Record<string, unknown>
  gauge?: Record<string, unknown>
}

export interface OTLPScopeMetrics {
  metrics?: OTLPMetric[]
}

export interface OTLPResourceMetrics {
  resource?: OTLPResource
  scopeMetrics?: OTLPScopeMetrics[]
}

export interface OTLPLogRecord {
  timeUnixNano?: string
  severityNumber?: number
  severityText?: string
  body?: { stringValue?: string }
  attributes?: OTLPAttribute[]
  traceId?: string
}

export interface OTLPScopeLogs {
  logRecords?: OTLPLogRecord[]
}

export interface OTLPResourceLogs {
  resource?: OTLPResource
  scopeLogs?: OTLPScopeLogs[]
}

export interface OTLPPayload {
  resourceSpans?: OTLPResourceSpans[]
  resourceMetrics?: OTLPResourceMetrics[]
  resourceLogs?: OTLPResourceLogs[]
}

// ---------------------------------------------------------------------------
// Vercel Analytics
// ---------------------------------------------------------------------------

export interface VercelAnalyticsEvent {
  dsn?: string
  id?: string
  page?: string
  href?: string
  event_name?: string
  value?: number
  speed?: string
  type?: string
  url?: string
  referrer?: string
  name?: string
  data?: Record<string, unknown>
}

// ---------------------------------------------------------------------------
// Generic Webhook
// ---------------------------------------------------------------------------

export interface WebhookMeta {
  user_agent?: string | undefined
  request_id?: string | undefined
}

export interface WebhookEnrichedPayload {
  payload: unknown
  _received_at: string
  _meta: WebhookMeta
}

// ---------------------------------------------------------------------------
// Shared snippet error type (replaces catch(err: any))
// ---------------------------------------------------------------------------

export interface SnippetError extends Error {
  code?: string
}
