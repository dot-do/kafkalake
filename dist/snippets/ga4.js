export default (async (req, env) => {
    try {
        const body = await req.json();
        if (!body.client_id)
            return new Response(JSON.stringify({ error: 'client_id is required' }), { status: 400 });
        const msgs = (body.events || []).map((e) => ({ value: { ...e, client_id: body.client_id, user_id: body.user_id, user_properties: body.user_properties, timestamp_micros: body.timestamp_micros, consent: body.consent }, key: body.user_id || body.client_id }));
        await env.KAFKALAKE.produceMany('ga4-events', msgs);
        return new Response(null, { status: 204 });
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
//# sourceMappingURL=ga4.js.map