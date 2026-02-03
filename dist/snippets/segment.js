const VALID_TYPES = ['track', 'identify', 'page', 'screen', 'group', 'alias'];
export default (async (req, env) => {
    try {
        if (parseInt(req.headers.get('Content-Length') || '0', 10) > 10485760)
            return new Response(JSON.stringify({ error: 'Request too large' }), { status: 413 });
        const body = await req.json(), events = (body.batch || [body]);
        if (events.length > 10000)
            return new Response(JSON.stringify({ error: 'Batch too large' }), { status: 413 });
        for (const e of events)
            if (!VALID_TYPES.includes(e.type))
                return new Response(JSON.stringify({ error: 'Invalid event type' }), { status: 400 });
        const messages = events.map(e => ({ value: e, key: e.userId || e.anonymousId }));
        events.length === 1 ? await env.KAFKALAKE.produce('segment-events', messages[0].value, messages[0].key) : await env.KAFKALAKE.produceMany('segment-events', messages);
        return new Response(JSON.stringify({ status: 'ok' }), { status: 200 });
    }
    catch (err) {
        const e = err;
        if (e.message?.includes('JSON'))
            return new Response(JSON.stringify({ error: 'Invalid JSON' }), { status: 400 });
        if (e.code === 'RATE_LIMITED')
            return new Response(JSON.stringify({ error: 'Rate limited' }), { status: 429, headers: { 'Retry-After': '60' } });
        if (e.message?.includes('Timeout'))
            return new Response(JSON.stringify({ error: 'Timeout' }), { status: 504 });
        return new Response(JSON.stringify({ error: 'Service unavailable' }), { status: 503, headers: { 'Retry-After': '30' } });
    }
});
export const lineCount = 18;
//# sourceMappingURL=segment.js.map