/** Mixpanel Analytics snippet - ingests track events, profiles, and legacy base64 format with deduplication */
import type { AnalyticsSnippetEnv, SnippetRequest, SnippetHandler } from './types.js'
import type { MixpanelEvent, MixpanelTrackEvent, MixpanelProfileUpdate, SnippetError } from './types.js'
const seen = new Map<string, boolean>()
export default (async (req: SnippetRequest, env: AnalyticsSnippetEnv) => {
  try {
    const url = new URL(req.url), data = (url.searchParams.has('data') ? JSON.parse(Buffer.from(url.searchParams.get('data')!, 'base64').toString()) : await req.json()) as MixpanelEvent | MixpanelEvent[]
    const events = Array.isArray(data) ? data : [data]
    const firstEvent = events[0]
    if (!firstEvent) return new Response(JSON.stringify({ error: 'No events provided' }), { status: 400 })
    const topic = ('$distinct_id' in firstEvent) ? 'mixpanel-profiles' : 'mixpanel-events'
    const msgs = events.map((e: MixpanelEvent) => ({ value: e, key: ('properties' in e ? (e as MixpanelTrackEvent).properties?.distinct_id : (e as MixpanelProfileUpdate).$distinct_id) }))
    const deduped = msgs.filter(m => { const v = m.value as MixpanelTrackEvent; return !v.properties?.$insert_id || !seen.has(v.properties.$insert_id) })
    deduped.forEach(m => { const v = m.value as MixpanelTrackEvent; if (v.properties?.$insert_id) seen.set(v.properties.$insert_id, true) })
    const firstDeduped = deduped[0]
    if (deduped.length === 1 && firstDeduped) {
      await env.KAFKALAKE.produce(topic, firstDeduped.value, firstDeduped.key)
    } else if (deduped.length > 1) {
      await env.KAFKALAKE.produceMany(topic, deduped)
    }
    const firstMsgValue = msgs[0]?.value as MixpanelTrackEvent | undefined
    return new Response(JSON.stringify({ status: 'ok', idempotency_key: firstMsgValue?.properties?.$insert_id }), { status: 200 })
  } catch (err: unknown) {
    const e = err as SnippetError
    if (e.message?.includes('JSON')) return new Response(JSON.stringify({ error: 'Invalid JSON' }), { status: 400 })
    return new Response(JSON.stringify({ error: 'Service unavailable' }), { status: 503, headers: { 'Retry-After': '30' } })
  }
}) satisfies SnippetHandler
export const lineCount = 16
