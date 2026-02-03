const seen = new Map();
export default (async (req, env) => {
    try {
        const url = new URL(req.url), data = (url.searchParams.has('data') ? JSON.parse(Buffer.from(url.searchParams.get('data'), 'base64').toString()) : await req.json());
        const events = Array.isArray(data) ? data : [data], topic = ('$distinct_id' in events[0]) ? 'mixpanel-profiles' : 'mixpanel-events';
        const msgs = events.map((e) => ({ value: e, key: ('properties' in e ? e.properties?.distinct_id : e.$distinct_id) }));
        const deduped = msgs.filter(m => { const v = m.value; return !v.properties?.$insert_id || !seen.has(v.properties.$insert_id); });
        deduped.forEach(m => { const v = m.value; if (v.properties?.$insert_id)
            seen.set(v.properties.$insert_id, true); });
        if (deduped.length === 1)
            await env.KAFKALAKE.produce(topic, deduped[0].value, deduped[0].key);
        else if (deduped.length > 1)
            await env.KAFKALAKE.produceMany(topic, deduped);
        return new Response(JSON.stringify({ status: 'ok', idempotency_key: msgs[0].value.properties?.$insert_id }), { status: 200 });
    }
    catch (err) {
        const e = err;
        if (e.message?.includes('JSON'))
            return new Response(JSON.stringify({ error: 'Invalid JSON' }), { status: 400 });
        return new Response(JSON.stringify({ error: 'Service unavailable' }), { status: 503, headers: { 'Retry-After': '30' } });
    }
});
export const lineCount = 16;
//# sourceMappingURL=mixpanel.js.map