import { runnerSchema } from './helpers/runner-schema.mjs';
import test from 'node:test';
import assert from 'node:assert/strict';
import { createBridge, createProvider } from '@fayegram-ai/decision-bridge';
import { CloudflareExtractionProvider, OpenRouterExtractionProvider } from '@fayegram-ai/decision-bridge/extraction';
import { createDecisionRouter } from '@fayegram-ai/decision-bridge/routing';
import { createLiveDecisions } from '@fayegram-ai/decision-bridge/live';
import { decisionEvaluator, extractionEvaluator, routedDecisionEvaluator } from '../src/index.mjs';
import { createRunner, createConfiguredRunner } from './helpers/runner.mjs';
import { attachLiveController, createLiveSource, validateLiveDecisionNotification } from '../src/integrations/live.mjs';
import { setTimeout as sleep } from 'node:timers/promises';

const json = body => new Response(JSON.stringify(body), { headers: { 'content-type': 'application/json' } });
const request = { state: 'Synthetic evidence.', questions: { ready: { type: 'noul', instructions: 'Ready?' } } };
const runnerFor = (evaluator, operation = 'decision') => createRunner({ evaluators: { e: evaluator },
    flows: { main: { revision: '1', inputs: ['request', ...(evaluator.validateSaved ? ['result'] : [])], evaluator: 'e', operation } } });

test('configured native decisions retain provider rounding policy during saved admission', async t => {
    const criteria = Object.fromEntries(Array.from({ length: 32 }, (_, i) => ['option_' + i, 'Option ' + i]));
    t.mock.method(globalThis, 'fetch', async () => json({ model: 'served', usage: { input_tokens: 1, output_tokens: 0 },
        answers: { pick: { type: 'choice', choice: 'option_0', probabilities: Object.fromEntries(Object.keys(criteria).map(k => [k, 0.0313])) } } }));
    const runner = await createConfiguredRunner({ schemaVersion: 4,
        evaluators: { native: { type: 'decision', options: { provider: { type: 'openrouter-decisions', model: 'vendor/model', apiKey: 'fixture' } } } },
        flows: { main: { revision: '1', inputs: ['request', 'result'], evaluator: 'native', connections: [] } } });
    const request = { state: 'Evidence', questions: { pick: { type: 'choice', instructions: 'Choose', criteria } } };
    try {
        const first = await runner.run({ flow: 'main', kind: 'request', request });
        assert.equal(first.status, 'completed');
        const saved = await runner.run({ flow: 'main', kind: 'result', result: first.evaluation.result, validation: { request } });
        assert.equal(saved.status, 'completed');
    } finally { await runner.close(); }
});

for (const [origin, options, protocol] of [
    ['official', {}, 'v1'],
    ['explicit alpha', { protocol: 'alpha' }, 'alpha'],
    ['custom', { baseURL: 'https://provider.example' }, 'alpha'],
    ['custom v1', { baseURL: 'https://provider.example', protocol: 'v1' }, 'v1'],
]) test(`OpenRouter extraction preserves public fields and replays offline (${origin})`, async () => {
    let calls = 0;
    const v1 = protocol === 'v1';
    const provider = new OpenRouterExtractionProvider({ ...options, model: 'vendor/extract', apiKey: 'fixture', fetchImpl: async (url, init) => {
        calls++;
        assert.equal(url, (options.baseURL ?? 'https://openrouter.ai') + (v1 ? '/api/v1/decisions' : '/api/alpha/extractions'));
        const body = JSON.parse(init.body);
        if (v1) {
            assert.equal(body.fields, undefined);
            assert.equal(body.questions.name.type, 'extract_text');
            assert.deepEqual(body.questions.future, { type: 'extract_forecast', criteria: { min: 0, max: 10, horizon: 2, interval: 'day' } });
        } else {
            assert.equal(body.questions, undefined);
            assert.deepEqual(body.fields, request.fields);
        }
        return json({ model: 'served', answers: { name: { type: v1 ? 'extract_text' : 'text', value: 'Ada' },
            future: { type: v1 ? 'extract_forecast' : 'forecast', value: [1, 2] } },
            usage: { input_tokens: 1, output_tokens: 0 }, state_text: null });
    } });
    const evaluator = extractionEvaluator(provider);
    const runner = runnerFor(evaluator, 'extraction');
    const request = { model: ' vendor/extract ', state: 'Ada', fields: { name: { type: 'text' },
        future: { type: 'forecast', min: 0, max: 10, horizon: 2, interval: 'day' } } };
    try {
        const first = await runner.run({ flow: 'main', kind: 'request', request });
        assert.equal(first.status, 'completed');
        assert.equal(first.evaluation.result.extraction.answers.name.type, 'text');
        assert.equal(first.evaluation.result.extraction.answers.future.type, 'forecast');
        assert.equal(first.evaluation.result.meta.requestedModel, request.model);
        assert.equal(first.evaluation.result.meta.resolvedModel, 'vendor/extract');
        assert.equal(first.evaluation.result.meta.reportedModel, 'served');
        assert.equal(first.evaluation.result.extraction.truncated, undefined);
        assert.equal(first.evaluation.result.extraction.state_text, null);
        const saved = await runner.run({ flow: 'main', kind: 'result', result: first.evaluation.result, validation: { request } });
        assert.equal(saved.status, 'completed');
        await runner.reprocess(first.taskId); assert.equal(calls, 1);
        const wrong = structuredClone(first.evaluation.result); wrong.meta.provider = 'cloudflare-extraction';
        assert.throws(() => evaluator.validateSaved(wrong, request), { code: 'INVALID_SAVED_OUTPUT' });
        const incomplete = structuredClone(first.evaluation.result);
        delete incomplete.meta.modelOrigin;
        assert.throws(() => evaluator.validateSaved(incomplete, request), { code: 'INVALID_SAVED_OUTPUT' });
        const incompatible = extractionEvaluator(new OpenRouterExtractionProvider({
            model: 'vendor/other', apiKey: 'fixture', fetchImpl: assert.fail }));
        assert.throws(() => incompatible.validateSaved(first.evaluation.result, request), { code: 'INVALID_SAVED_OUTPUT' });
        const malformed = structuredClone(first.evaluation.result); malformed.extraction.answers.future.value = 'invalid forecast';
        assert.throws(() => evaluator.validateSaved(malformed, request), { code: 'INVALID_SAVED_OUTPUT' });
        assert.equal(calls, 1);
    } finally { await runner.close(); }
});

test('saved extraction honors fallback permission and wrapped bindings without dispatch', async () => {
    let calls = 0;
    const model = 'vendor/extract';
    const provider = options => new OpenRouterExtractionProvider({ apiKey: 'fixture', ...options,
        fetchImpl: async () => {
            calls++;
            return json({ model: 'served', answers: { name: { type: 'extract_text', value: 'Ada' } },
                usage: { input_tokens: 1, output_tokens: 0 } });
        } });
    const source = provider({ fallbackModel: model, allowModelFallback: true });
    const implicit = { state: 'Ada', fields: { name: { type: 'text' } } };
    const explicit = { ...implicit, model };
    const fallback = await source.extract(implicit);
    const selected = await source.extract(explicit);
    const disabled = extractionEvaluator(provider({ fallbackModel: model, allowModelFallback: false }));
    for (const request of [implicit, source.validate(implicit)]) {
        assert.throws(() => disabled.validateSaved(fallback, request), { code: 'INVALID_SAVED_OUTPUT' });
    }
    assert.deepEqual(disabled.validateSaved(selected, explicit), selected);
    const bound = provider({ model, allowModelFallback: false });
    assert.deepEqual(extractionEvaluator(bound).validateSaved(fallback, implicit), fallback);
    const claimedDefault = { ...fallback, meta: { ...fallback.meta, modelOrigin: 'default' } };
    assert.throws(() => extractionEvaluator(bound).validateSaved(claimedDefault, implicit), { code: 'INVALID_SAVED_OUTPUT' });
    const other = provider({ model: 'vendor/other' });
    const wrap = client => extractionEvaluator({ validate: client.validate.bind(client),
        extract: client.extract.bind(client), validateResult: client.validateResult.bind(client) });
    assert.throws(() => wrap(other).validateSaved(selected, explicit), { code: 'INVALID_SAVED_OUTPUT' });
    assert.deepEqual(wrap(bound).validateSaved(selected, explicit), selected);
    assert.equal(calls, 2);
});

test('a malformed OpenRouter v1 reply leaves dispatch uncertain without probing alpha', async () => {
    const calls = [];
    const evaluator = extractionEvaluator(new OpenRouterExtractionProvider({
        model: 'vendor/extract', apiKey: 'fixture', fetchImpl: async url => {
            calls.push(url);
            return json({ model: 'served', answers: { name: { type: 'text', value: 'Ada' } },
                usage: { input_tokens: 1, output_tokens: 0 } });
        },
    }));
    const runner = runnerFor(evaluator, 'extraction');
    try {
        const result = await runner.run({ flow: 'main', kind: 'request',
            request: { state: 'Ada', fields: { name: { type: 'text' } } } });
        assert.equal(result.status, 'unknown');
        assert.deepEqual(calls, ['https://openrouter.ai/api/v1/decisions']);
    } finally { await runner.close(); }
});

test('unbound Jev and Cloudflare decisions keep defaults, selectors and outgoing models distinct', async t => {
    const calls = [];
    t.mock.method(globalThis, 'fetch', async (url, init) => {
        const { model } = JSON.parse(init.body);
        calls.push([new URL(url).pathname, model]);
        const result = { model, answers: { ready: { type: 'noul', noul: 0.7 } }, usage: { input_tokens: 1, output_tokens: 0 } };
        return json(model.startsWith('clef') ? { success: true, result } : result);
    });
    for (const [type, intrinsic, selector, outgoing] of [
        ['jev', 'jev-latest', 'jev-1.16.0', 'jev-1.16.0'],
        ['cloudflare-decisions', 'clef-2', '@cf/cloudflare/clef', 'clef'],
    ]) {
        const runner = await createConfiguredRunner({ schemaVersion: 4,
            evaluators: { d: { type: 'decision', options: { provider: { type } } } },
            flows: { review: { revision: '1', inputs: ['request', 'result'], evaluator: 'd' } } },
        { env: { CLOUDFLARE_ACCOUNT_ID: 'fixture', CLOUDFLARE_API_TOKEN: 'fixture', TYPESAFE_API_KEY: 'fixture' } });
        try {
            for (const model of [undefined, selector]) {
                const expected = model ? outgoing : intrinsic;
                const report = await runner.run({ flow: 'review', kind: 'request', request: model ? { ...request, model } : request });
                assert.equal(report.status, 'completed', JSON.stringify(report.errors));
                const { meta } = report.evaluation.result;
                assert.equal(meta.requestedModel, model ?? intrinsic);
                assert.equal(meta.resolvedModel, expected);
                assert.equal(meta.modelOrigin, model ? 'request' : 'default');
                assert.equal(meta.reportedModel, expected);
                assert.equal(calls.at(-1)[1], expected);
                const altered = structuredClone(report.evaluation.result);
                altered.meta.resolvedModel = model ? intrinsic : outgoing;
                const validation = { request: model ? { ...request, model } : request };
                const submit = result => runner.submit({ flow: 'review', kind: 'result', result, validation });
                await assert.rejects(submit(altered), { code: 'INVALID_SAVED_OUTPUT' });
                const reported = structuredClone(report.evaluation.result);
                reported.model = reported.meta.reportedModel = type === 'jev' ? 'jev-1.15.0' : '@cf/cloudflare/' + (model ? intrinsic : outgoing);
                // A rolling Jev selector can report a concrete version. A pin cannot change versions.
                if (type === 'jev' && !model) await submit(reported);
                else await assert.rejects(submit(reported), { code: 'INVALID_SAVED_OUTPUT' });
                const replay = await runner.reprocess(report.taskId);
                assert.equal((await runner.execute(replay.taskId)).status, 'completed');
            }
        } finally { await runner.close(); }
    }
    assert.deepEqual(calls.map(([path]) => path), ['/v1/systemone', '/v1/systemone',
        '/client/v4/accounts/fixture/ai/run/@cf/cloudflare/clef-2', '/client/v4/accounts/fixture/ai/run/@cf/cloudflare/clef']);
});

test('the decision adapter preserves model provenance and validates saved decisions offline', async () => {
    let calls = 0;
    const bridge = createBridge({ provider: createProvider({ type: 'openai-decisions', apiKey: 'test-only', fetchImpl: async (_url, init) => {
        calls++; const input = JSON.parse(init.body);
        return json({ model: input.model, answers: [{ type: 'predicate', name: 'ready', probability: 0.7 }],
            usage: { input_tokens: 2, output_tokens: 0, total_tokens: 2, input_tokens_details: { cached_tokens: 0, cache_write_tokens: 0 }, output_tokens_details: { reasoning_tokens: 0 } } });
    } }) });
    const runner = runnerFor(decisionEvaluator(bridge));
    try {
        const input = { flow: 'main', kind: 'request', request: { ...request, model: 'default' } };
        await runner.preview(input); assert.equal(calls, 0);
        const first = await runner.run(input); assert.equal(first.status, 'completed');
        assert.equal(first.evaluation.result.meta.requestedModel, 'default');
        assert.equal(first.evaluation.result.answers.ready.noul, 0.7);
        const submit = result => runner.submit({ flow: 'main', kind: 'result', result, validation: { request: input.request } });
        for (const id of ['unsupported-selector', 'default', 'luna']) {
            const altered = structuredClone(first.evaluation.result);
            altered.meta.resolvedModel = id;
            await assert.rejects(submit(altered), { code: 'INVALID_SAVED_OUTPUT' });
        }
        const missingOrigin = structuredClone(first.evaluation.result);
        delete missingOrigin.meta.modelOrigin;
        await assert.rejects(submit(missingOrigin), { code: 'INVALID_SAVED_OUTPUT' });
        const reported = structuredClone(first.evaluation.result);
        for (const id of ['jev-1.16.0', '@cf/cloudflare/clef', 'clairic', 'models/gemini-decision-2']) {
            reported.model = reported.meta.reportedModel = id;
            await assert.rejects(submit(reported), { code: 'INVALID_SAVED_OUTPUT' });
        }
        reported.model = reported.meta.reportedModel = 'served-build';
        await submit(reported);
        await runner.reprocess(first.taskId); assert.equal(calls, 1);
        const saved = await runner.run({ flow: 'main', kind: 'result', result: first.evaluation.result, validation: { request: input.request } });
        const imported = await runner.importTask(await runner.exportTask(saved.taskId), { flow: 'main' });
        assert.equal((await runner.execute(imported.taskId)).status, 'completed'); assert.equal(calls, 1);
    } finally { await runner.close(); }
});

test('a Bridge preflight may fill the selected model without changing its origin', async () => {
    const provider = createProvider({ type: 'jev', apiKey: 'fixture', fetchImpl: async (_, init) =>
        json({ model: JSON.parse(init.body).model, answers: { ready: { type: 'noul', noul: 0.7 } },
            usage: { input_tokens: 1, output_tokens: 0 } }) });
    const bridge = createBridge({ provider });
    const evaluator = decisionEvaluator(bridge);
    const preflight = bridge.validate(request);
    const result = await evaluator.execute(preflight, {});
    assert.equal(result.meta.modelOrigin, 'default');
    assert.deepEqual(evaluator.validateSaved(result, preflight), result);
    const explicit = { ...request, model: 'jev-1.16.0' };
    const altered = structuredClone(await evaluator.execute(explicit, {}));
    altered.meta.modelOrigin = 'default';
    assert.throws(() => evaluator.validateSaved(altered, explicit), { code: 'INVALID_SAVED_OUTPUT' });
});

test('the extraction adapter preserves native fields and validates saved results without inference', async () => {
    let calls = 0;
    const native = { model: 'clairic', answers: { total: { type: 'number', value: 4, confidence: 0.8 } },
        truncated: false, usage: { input_tokens: 1, output_tokens: 0 }, vendor_extra: { retained: true } };
    const provider = new CloudflareExtractionProvider({ apiKey: 'test-only', accountId: 'test-only', fetchImpl: async () => { calls++; return json({ success: true, result: native }); } });
    const runner = runnerFor(extractionEvaluator(provider), 'extraction');
    try {
        const request = { state: 'total 4', fields: { total: { type: 'number' } } };
        const first = await runner.run({ flow: 'main', kind: 'request', request });
        assert.equal(first.status, 'completed'); assert.deepEqual(first.evaluation.result.extraction, native);
        const wrapped = extractionEvaluator({
            validate: provider.validate.bind(provider), extract: provider.extract.bind(provider),
            validateResult: provider.validateResult.bind(provider),
        });
        const result = structuredClone(first.evaluation.result);
        assert.deepEqual(wrapped.validateSaved(result, request), result);
        delete result.meta.modelOrigin;
        assert.throws(() => wrapped.validateSaved(result, request), { code: 'INVALID_SAVED_OUTPUT' });
        await runner.reprocess(first.taskId); assert.equal(calls, 1);
    } finally { await runner.close(); }
});

test('routed decisions retain the selected route and probability source', async () => {
    const provider = name => ({ name, kind: 'decision', defaultModel: 'test', probabilitySource: 'native',
        async evaluate() { return { model: 'test', answers: { ready: { type: 'noul', noul: 0.9 } }, usage: { input_tokens: 1, output_tokens: 0 } }; } });
    const router = createDecisionRouter({ defaultRoute: 'default', policyRevision: 'r1', routes: { default: { provider: provider('default') }, selected: { provider: provider('selected') } } });
    assert.throws(() => routedDecisionEvaluator(router, { callOptions: { timeoutMs: 0 } }), { code: 'CONFIGURATION_ERROR' });
    assert.throws(() => routedDecisionEvaluator(router, { callOptions: { unexpected: undefined } }), { code: 'CONFIGURATION_ERROR' });
    const runner = runnerFor(routedDecisionEvaluator(router, { callOptions: { route: 'selected', candidates: undefined, labels: undefined, timeoutMs: undefined } }));
    try {
        const result = await runner.run({ flow: 'main', kind: 'request', request });
        assert.equal(result.status, 'completed'); assert.equal(result.evaluation.result.meta.routing.selectedRoute, 'selected');
        assert.equal(result.evaluation.result.meta.probabilitySource, 'native');
    } finally { await runner.close(); }
});

function liveFixture() {
    let listener; let disposed = false;
    const controller = createLiveDecisions({ transport: { send() {}, subscribe(fn) { listener = fn; return () => { disposed = true; }; } },
        configuration: { triggers: [{ type: 'decisions', event_type: 'session.input_transcript.delta', decisions: { questions: [{ type: 'predicate', name: 'ready', instructions: 'Ready?' }] } }] } });
    return { controller, emit(event) { listener({ kind: 'event', event }); }, disposed: () => disposed };
}

test('Live correlation, native refusal and borrowed ownership survive result admission', async () => {
    const f = liveFixture(); const reports = [];
    const runner = createRunner({ validators: { live: { revision: '1', validate: value => ({ notification: validateLiveDecisionNotification(value.notification) }) } },
        flows: { main: { revision: '1', operation: 'live', inputs: ['result'], validator: 'live' } } });
    const attachment = attachLiveController({ controller: f.controller, runner, flow: 'main', sessionId: 'stable', onOutcome: value => reports.push(value) });
    const decision = { model: 'gpt-6-luna', future: { absent: null }, answers: [{ type: 'refusal', name: 'ready', future: [0, null] }],
        usage: { input_tokens: 1, output_tokens: 0, total_tokens: 1,
            input_tokens_details: { cached_tokens: 0, cache_write_tokens: 0,
                cache_write_tokens_details: { ttl_30m_tokens: 0, ttl_12h_tokens: 0, future: null } },
            output_tokens_details: { reasoning_tokens: 0 }, future: { zero: 0 } } };
    try {
        f.emit({ type: 'session.input_transcript.delta', event_id: 'source', delta: 'hello', start_ms: 0, end_ms: 1 });
        const event = { type: 'decision.event', event_id: 'answer', delegation_id: null, trigger_id: 'trigger', source_event_id: 'source', source_event_type: 'session.input_transcript.delta', event: { type: 'decision.completed', decision } };
        f.emit(event); f.emit(event); await attachment.drain();
        assert.equal(reports.length, 1); assert.equal(reports[0].report.status, 'completed');
        assert.deepEqual(reports[0].report.evaluation.result.notification.decision, decision);
        assert.equal(reports[0].report.evaluation.result.notification.correlation.matched, true);
        await attachment.stop(); assert.equal(f.disposed(), false);
    } finally { await attachment.stop(); f.controller.dispose(); await runner.close(); }
});

test('Live reconnects owned controllers within a finite retry budget', async () => {
    let calls = 0; let closed = 0;
    const source = createLiveSource({ flow: 'main', sessionId: 'stable', reconnect: { maxAttempts: 2, delayMs: 1 },
        async connect() { calls++; return { controller: liveFixture().controller, closed: Promise.resolve(), close() { closed++; } }; } });
    await source.start({ runner: { ...runnerSchema, ready: Promise.resolve({ main: { inputs: ['result'] } }), run() {} } });
    for (let i = 0; i < 100 && source.status().state !== 'exhausted'; i++) await sleep(10);
    assert.equal(calls, 2); assert.equal(closed, 2); assert.equal(source.status().state, 'exhausted'); await source.close();
});
