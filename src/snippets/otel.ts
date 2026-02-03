/** OpenTelemetry snippet - ingests OTLP JSON traces, metrics, and logs */
import type { AnalyticsSnippetEnv, SnippetRequest, SnippetHandler } from './types.js'
import type { OTLPPayload, OTLPResourceSpans, OTLPScopeSpans, OTLPSpan, OTLPResourceMetrics, OTLPScopeMetrics, OTLPMetric, OTLPResourceLogs, OTLPScopeLogs, OTLPLogRecord, SnippetError } from './types.js'
export default (async (req: SnippetRequest, env: AnalyticsSnippetEnv) => {
  try {
    const body = await req.json() as OTLPPayload
    if (body.resourceSpans) await env.KAFKALAKE.produceMany('otel-traces', body.resourceSpans.flatMap((rs: OTLPResourceSpans) => rs.scopeSpans?.flatMap((ss: OTLPScopeSpans) => ss.spans || []) || []).map((s: OTLPSpan) => ({ value: s, key: s.traceId })))
    else if (body.resourceMetrics) await env.KAFKALAKE.produceMany('otel-metrics', body.resourceMetrics.flatMap((rm: OTLPResourceMetrics) => rm.scopeMetrics?.flatMap((sm: OTLPScopeMetrics) => sm.metrics || []) || []).map((m: OTLPMetric) => ({ value: m, key: m.name })))
    else if (body.resourceLogs) await env.KAFKALAKE.produceMany('otel-logs', body.resourceLogs.flatMap((rl: OTLPResourceLogs) => rl.scopeLogs?.flatMap((sl: OTLPScopeLogs) => sl.logRecords || []) || []).map((l: OTLPLogRecord) => ({ value: l, key: l.traceId })))
    return new Response(JSON.stringify({ status: 'ok' }), { status: 200 })
  } catch (err: unknown) {
    const e = err as SnippetError
    if (e.message?.includes('JSON')) return new Response(JSON.stringify({ error: 'Invalid JSON' }), { status: 400 })
    return new Response(JSON.stringify({ error: 'Service unavailable' }), { status: 503, headers: { 'Retry-After': '30' } })
  }
}) satisfies SnippetHandler
export const lineCount = 12
