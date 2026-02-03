export default (async (req, env) => {
    try {
        const body = await req.json(), events = body.events || (body.event_type ? [body] : []);
        if (events.length > 10000)
            return new Response(JSON.stringify({ error: 'Batch too large' }), { status: 413 });
        const messages = events.map((e) => ({ value: e, key: e.user_id || e.device_id }));
        events.length === 1 && !body.events ? await env.KAFKALAKE.produce('amplitude-events', messages[0].value, messages[0].key) : await env.KAFKALAKE.produceMany('amplitude-events', messages);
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
export const lineCount = 14;
//# sourceMappingURL=amplitude.js.map