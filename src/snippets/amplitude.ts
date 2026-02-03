/** Amplitude Analytics snippet - ingests single events and batch upload format */
import type { AnalyticsSnippetEnv, SnippetRequest, SnippetHandler } from './types.js'
import type { AmplitudeEvent, AmplitudeBatchPayload, SnippetError } from './types.js'
export default (async (req: SnippetRequest, env: AnalyticsSnippetEnv) => {
  try {
    const body = await req.json() as AmplitudeEvent & AmplitudeBatchPayload, events: AmplitudeEvent[] = body.events || (body.event_type ? [body] : [])
    if (events.length > 10000) return new Response(JSON.stringify({ error: 'Batch too large' }), { status: 413 })
    const messages = events.map((e: AmplitudeEvent) => ({ value: e, key: e.user_id || e.device_id }))
    const firstMsg = messages[0]
    if (events.length === 1 && !body.events && firstMsg) {
      await env.KAFKALAKE.produce('amplitude-events', firstMsg.value, firstMsg.key)
    } else {
      await env.KAFKALAKE.produceMany('amplitude-events', messages)
    }
    return new Response(JSON.stringify({ status: 'ok' }), { status: 200 })
  } catch (err: unknown) {
    const e = err as SnippetError
    if (e.message?.includes('JSON')) return new Response(JSON.stringify({ error: 'Invalid JSON' }), { status: 400 })
    if (e.code === 'RATE_LIMITED') return new Response(JSON.stringify({ error: 'Rate limited' }), { status: 429, headers: { 'Retry-After': '60' } })
    if (e.message?.includes('Timeout')) return new Response(JSON.stringify({ error: 'Timeout' }), { status: 504 })
    return new Response(JSON.stringify({ error: 'Service unavailable' }), { status: 503, headers: { 'Retry-After': '30' } })
  }
}) satisfies SnippetHandler
export const lineCount = 14
