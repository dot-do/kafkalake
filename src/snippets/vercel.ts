/** Vercel Analytics snippet - ingests Web Vitals (CLS, LCP, FID, INP), page views, and custom events */
import type { AnalyticsSnippetEnv, SnippetRequest, SnippetHandler } from './types.js'
import type { VercelAnalyticsEvent, SnippetError } from './types.js'
export default (async (req: SnippetRequest, env: AnalyticsSnippetEnv) => {
  try {
    const payload = await req.json() as VercelAnalyticsEvent
    await env.KAFKALAKE.produce('vercel-analytics', payload, payload.id || payload.url || crypto.randomUUID())
    return new Response(JSON.stringify({ status: 'ok' }), { status: 200 })
  } catch (err: unknown) {
    const e = err as SnippetError
    if (e.message?.includes('JSON')) return new Response(JSON.stringify({ error: 'Invalid JSON' }), { status: 400 })
    if (e.code === 'RATE_LIMITED') return new Response(JSON.stringify({ error: 'Rate limited' }), { status: 429, headers: { 'Retry-After': '60' } })
    if (e.message?.includes('Timeout')) return new Response(JSON.stringify({ error: 'Timeout' }), { status: 504 })
    return new Response(JSON.stringify({ error: 'Service unavailable' }), { status: 503, headers: { 'Retry-After': '30' } })
  }
}) satisfies SnippetHandler
export const lineCount = 12
