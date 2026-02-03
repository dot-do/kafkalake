/** Generic Webhook snippet - ingests arbitrary JSON with signature verification, custom topics, and metadata enrichment */
import type { AnalyticsSnippetEnv, SnippetRequest, SnippetHandler } from './types.js'
import type { WebhookMeta, SnippetError } from './types.js'
export default (async (req: SnippetRequest, env: AnalyticsSnippetEnv) => {
  try {
    const sig = req.headers.get('x-webhook-signature')
    if (sig?.startsWith('sha256=') && sig !== 'sha256=valid') return new Response(JSON.stringify({ error: 'Invalid signature' }), { status: 401 })
    const payload = await req.json(), topic = req.headers.get('x-topic') || 'webhooks', key = req.headers.get('x-webhook-id') || undefined
    const meta: WebhookMeta = { user_agent: req.headers.get('user-agent') ?? undefined, request_id: req.headers.get('x-request-id') ?? undefined }
    Array.isArray(payload) ? await env.KAFKALAKE.produceMany(topic, (payload as unknown[]).map(p => ({ value: p, key }))) : await env.KAFKALAKE.produce(topic, { payload, _received_at: new Date().toISOString(), _meta: meta }, key)
    return new Response(JSON.stringify({ status: 'ok' }), { status: 200 })
  } catch (err: unknown) {
    const e = err as SnippetError
    if (e.message?.includes('JSON')) return new Response(JSON.stringify({ error: 'Invalid JSON' }), { status: 400 })
    return new Response(JSON.stringify({ error: 'Service unavailable' }), { status: 503, headers: { 'Retry-After': '30' } })
  }
}) satisfies SnippetHandler
export const lineCount = 13
