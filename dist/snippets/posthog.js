export default (async (req, env) => {
    try {
        const body = await req.json(), events = (body.batch || [body]);
        const topic = events[0]?.event === '$groupidentify' ? 'posthog-groups' : 'posthog-events';
        const msgs = events.map((e) => ({ value: e.event === '$groupidentify' ? { ...e.properties } : e, key: e.event === '$groupidentify' ? e.properties?.$group_key : e.distinct_id }));
        events.length === 1 ? await env.KAFKALAKE.produce(topic, msgs[0].value, msgs[0].key) : await env.KAFKALAKE.produceMany(topic, msgs);
        return new Response(JSON.stringify({ status: 'ok' }), { status: 200 });
    }
    catch (err) {
        const e = err;
        if (e.message?.includes('Partial failure'))
            return new Response(JSON.stringify({ status: 'partial', errors: [e.message] }), { status: 207 });
        if (e.message?.includes('JSON'))
            return new Response(JSON.stringify({ error: 'Invalid JSON' }), { status: 400 });
        if (e.code === 'RATE_LIMITED')
            return new Response(JSON.stringify({ error: 'Rate limited' }), { status: 429, headers: { 'Retry-After': '60' } });
        if (e.message?.includes('Timeout'))
            return new Response(JSON.stringify({ error: 'Timeout' }), { status: 504 });
        return new Response(JSON.stringify({ error: 'Service unavailable' }), { status: 503, headers: { 'Retry-After': '30' } });
    }
});
export const lineCount = 15;
//# sourceMappingURL=posthog.js.map