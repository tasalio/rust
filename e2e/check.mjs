// Usage: node e2e/check.mjs axum|actix <mock ingest url>
// Asserts what one e2e run (see run.sh) delivered to the spec's mock ingest.
const [app, ingest] = process.argv.slice(2);
const requests = await (await fetch(`${ingest}/__requests`)).json();

const flat = (attributes = []) => Object.fromEntries(attributes.map(({ key, value }) => [key, Object.values(value)[0]]));
const of = (path) => requests.filter((r) => r.path === path);
const events = of('/v1/batch').flatMap((r) => r.body.batch ?? []);
const errors = of('/v1/errors').flatMap((r) => r.body.errors ?? []);
const logs = of('/v1/logs').flatMap((r) => r.body.resourceLogs.flatMap((rl) => rl.scopeLogs.flatMap((s) => s.logRecords.map((l) => ({ ...l, attributes: flat(l.attributes) })))));
const spans = of('/v1/traces').flatMap((r) => r.body.resourceSpans.flatMap((rs) => rs.scopeSpans.flatMap((s) => s.spans.map((sp) => ({ ...sp, attributes: flat(sp.attributes) })))));
const checkIns = requests.filter((r) => r.path.startsWith('/v1/check-ins/'));
const downstream = of('/downstream')[0];

const trace = '4bf92f3577b34da6a3ce929d0e0e4736';
const route = '/users/{id}';
const viewed = events.find((e) => e.name === 'user_viewed');
const server = spans.find((s) => s.kind === 2 && s.name === `GET ${route}`);
const panic = errors.find((e) => e.mechanism?.type === 'panic');
const logged = errors.find((e) => e.mechanism?.type === 'logger');
const line = logs.find((l) => l.body?.stringValue === 'loading user');
const inner = spans.find((s) => s.name === 'load_user');

const checks = {
  'the event carries the user, the device and session from baggage and the route': viewed?.user_id === '7' && viewed?.device_id === 'd-e2e' && viewed?.session_id === 's-e2e' && viewed?.payload?.$route === route,
  'the request has a SERVER span named by its route, continuing traceparent': server?.traceId === trace && server?.parentSpanId === '00f067aa0ba902b7' && server?.attributes['http.route'] === route && server?.attributes['user.id'] === '7',
  'a panicking handler is reported as an unhandled panic with the request trace and device': panic?.mechanism?.handled === false && panic?.exceptions?.[0]?.value === 'the e2e handler panicked' && panic?.trace_id === trace && panic?.device_id === 'd-e2e',
  'the panicking request span is an error': spans.some((s) => s.kind === 2 && s.name === 'GET /boom' && s.status?.code === 2),
  'a tracing error event with an error field becomes an error': logged?.exceptions?.[0]?.value === 'cache offline' && logged?.user_id === '7',
  'frames are crash-last and the last in-app frame is in main.rs with source': (() => { const st = (panic?.exceptions?.[0]?.stack ?? []).filter((f) => f.in_app); const f = st[st.length - 1]; return f?.file?.endsWith('main.rs') && typeof f?.context_line === 'string'; })(),
  'a tracing event becomes an OTLP log with identity in the request trace': line?.traceId === trace && line?.attributes['device.id'] === 'd-e2e' && line?.attributes['user.id'] === '7' && line?.severityText === 'info',
  'a tracing span becomes an INTERNAL span under the request': inner?.kind === 1 && inner?.parentSpanId === server?.spanId,
  'the scheduled job pings start then ok with one run id': checkIns.length === 2 && checkIns[0].path.endsWith('/start') && checkIns[1].path === `/v1/check-ins/${process.env.E2E_HEARTBEAT}` && checkIns[1].query.rid === checkIns[0].query.rid,
  'the resource names the service and release': JSON.stringify(of('/v1/traces')[0]?.body.resourceSpans[0].resource).includes(`e2e-${app}@0.1.0`),
  'every ingest request carries the key': requests.filter((r) => r.path.startsWith('/v1/') && !r.path.startsWith('/v1/check-ins/')).every((r) => r.headers['x-tasalio-key'] === 'tsl_sk_e2e'),
};
if (app === 'axum') {
  checks['the outgoing reqwest call carries traceparent and baggage'] = downstream?.headers.traceparent?.includes(trace) && downstream?.headers.baggage?.includes('tasalio.device_id=d-e2e');
  checks['the outgoing call is a CLIENT span under the request'] = spans.some((s) => s.kind === 3 && s.parentSpanId === server?.spanId);
  checks['anyhow errors are captured with their chain and the route'] = errors.some((e) => e.mechanism?.type === 'manual' && e.exceptions?.[0]?.value === 'user 7 has no profile' && e.context?.$route === route);
} else {
  checks['an error a handler returns is reported by the framework middleware'] = errors.some((e) => e.mechanism?.type === 'framework' && e.mechanism?.handled === false && e.exceptions?.[0]?.type === 'NoProfile');
  checks['the 500 request span is an error'] = server?.status?.code === 2 && server?.attributes['http.response.status_code'] === '500';
}

let failed = 0;
for (const [name, ok] of Object.entries(checks)) {
  console.log(`${ok ? 'ok  ' : 'FAIL'} ${app}: ${name}`);
  if (!ok) failed++;
}
if (failed > 0) console.log(JSON.stringify({ events, errors: errors.map((e) => ({ ...e, exceptions: e.exceptions?.map((x) => x.value) })), logs, spans, checkIns: checkIns.map((c) => c.path + ' ' + JSON.stringify(c.query)), downstream: downstream?.headers }, null, 1));
process.exit(failed > 0 ? 1 : 0);
