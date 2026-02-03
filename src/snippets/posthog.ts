/** PostHog Analytics snippet - ingests capture events, identify, and group analytics */
import type { AnalyticsSnippetEnv, SnippetRequest, SnippetHandler } from './types.js'
import type { PostHogEvent, PostHogBatchPayload, SnippetError } from './types.js'
export default (async (req: SnippetRequest, env: AnalyticsSnippetEnv) => {
  try {
    const body = await req.json() as PostHogEvent & PostHogBatchPayload, events = (body.batch || [body]) as PostHogEvent[]
    const topic = events[0]?.event === '$groupidentify' ? 'posthog-groups' : 'posthog-events'
    const msgs = events.map((e: PostHogEvent) => ({ value: e.event === '$groupidentify' ? { ...e.properties } : e, key: e.event === '$groupidentify' ? (e.properties as Record<string, string> | undefined)?.$group_key : e.distinct_id }))
    const firstMsg = msgs[0]
    if (events.length === 1 && firstMsg) {
      await env.KAFKALAKE.produce(topic, firstMsg.value, firstMsg.key)
    } else {
      await env.KAFKALAKE.produceMany(topic, msgs)
    }
    return new Response(JSON.stringify({ status: 'ok' }), { status: 200 })
  } catch (err: unknown) {
    const e = err as SnippetError
    if (e.message?.includes('Partial failure')) return new Response(JSON.stringify({ status: 'partial', errors: [e.message] }), { status: 207 })
    if (e.message?.includes('JSON')) return new Response(JSON.stringify({ error: 'Invalid JSON' }), { status: 400 })
    if (e.code === 'RATE_LIMITED') return new Response(JSON.stringify({ error: 'Rate limited' }), { status: 429, headers: { 'Retry-After': '60' } })
    if (e.message?.includes('Timeout')) return new Response(JSON.stringify({ error: 'Timeout' }), { status: 504 })
    return new Response(JSON.stringify({ error: 'Service unavailable' }), { status: 503, headers: { 'Retry-After': '30' } })
  }
}) satisfies SnippetHandler
export const lineCount = 15
