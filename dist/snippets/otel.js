export default (async (req, env) => {
    try {
        const body = await req.json();
        if (body.resourceSpans)
            await env.KAFKALAKE.produceMany('otel-traces', body.resourceSpans.flatMap((rs) => rs.scopeSpans?.flatMap((ss) => ss.spans || []) || []).map((s) => ({ value: s, key: s.traceId })));
        else if (body.resourceMetrics)
            await env.KAFKALAKE.produceMany('otel-metrics', body.resourceMetrics.flatMap((rm) => rm.scopeMetrics?.flatMap((sm) => sm.metrics || []) || []).map((m) => ({ value: m, key: m.name })));
        else if (body.resourceLogs)
            await env.KAFKALAKE.produceMany('otel-logs', body.resourceLogs.flatMap((rl) => rl.scopeLogs?.flatMap((sl) => sl.logRecords || []) || []).map((l) => ({ value: l, key: l.traceId })));
        return new Response(JSON.stringify({ status: 'ok' }), { status: 200 });
    }
    catch (err) {
        const e = err;
        if (e.message?.includes('JSON'))
            return new Response(JSON.stringify({ error: 'Invalid JSON' }), { status: 400 });
        return new Response(JSON.stringify({ error: 'Service unavailable' }), { status: 503, headers: { 'Retry-After': '30' } });
    }
});
export const lineCount = 12;
//# sourceMappingURL=otel.js.map