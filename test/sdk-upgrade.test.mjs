import { runnerSchema } from './helpers/runner-schema.mjs';
import test from 'node:test';
import assert from 'node:assert/strict';
import { createConfiguredRunner } from './helpers/runner.mjs';
import { createSQLiteStore } from '../src/storage/sqlite.mjs';
import { createBridge, createProvider } from '@fayegram-ai/decision-bridge';
import { defineDecisionProvider } from '@fayegram-ai/decision-bridge/custom/decision';
import { createGenerativeProvider, defineGenerativeProvider } from '@fayegram-ai/decision-bridge/custom/generative';
import { createLiveDecisions } from '@fayegram-ai/decision-bridge/live';
import { attachLiveController } from '../src/integrations/live.mjs';
import { decisionEvaluator } from '../src/index.mjs';
import { createRunner, collectExport } from './helpers/runner.mjs';

const request = { state: 'Fixture evidence', questions: { ready: { type: 'noul', instructions: 'Ready?' } } };
const config = (type, provider = {}) => ({ schemaVersion: 4,
    evaluators: { e: { type: type.endsWith('-extraction') ? 'extraction' : 'decision',
        options: { provider: { type, ...provider } } } },
    flows: { a: { revision: '1', inputs: ['request', 'result'], evaluator: 'e',
        operation: type.endsWith('-extraction') ? 'extraction' : 'decision' } },
});
const types = [
    ['jev', 'TYPESAFE_API_KEY'], ['openai-decisions', 'OPENAI_API_KEY'],
    ['gemini-decisions', 'GEMINI_API_KEY'], ['openrouter-decisions', 'OPENROUTER_API_KEY'],
    ['openrouter-extraction', 'OPENROUTER_API_KEY'], ['cloudflare-decisions', 'CLOUDFLARE_API_TOKEN'],
    ['cloudflare-extraction', 'CLOUDFLARE_API_TOKEN'], ['openai-compatible', 'OPENAI_API_KEY'],
    ['openrouter', 'OPENROUTER_API_KEY'], ['anthropic', 'ANTHROPIC_API_KEY'],
];

test('configured providers resolve aliases within the supplied environment and retain exact references', async t => {
    for (const [type, name] of types) await t.test(type, async () => {
        const provider = { model: type.startsWith('openrouter') ? 'vendor/model'
            : type === 'anthropic' ? 'claude-sonnet-4-5' : type === 'openai-compatible' ? 'fixture-model' : undefined };
        // Configuration is JSON: genuinely unset options must be omitted.
        if (provider.model === undefined) delete provider.model;
        const accounts = type.startsWith('cloudflare-') ? { DECISION_BRIDGE_CLOUDFLARE_ACCOUNT_ID: 'fixture-account' } : {};
        const start = async (options, env) => {
            const runner = await createConfiguredRunner(config(type, { ...provider, ...options }), { env });
            await runner.close();
        };
        await start({}, { ...accounts, [name]: '', [`DECISION_BRIDGE_${name}`]: 'scoped-fixture' });
        await start({}, { ...accounts, [name]: 'conventional-fixture' });
        await assert.rejects(start({}, { ...accounts, [name]: 'conventional-fixture', [`DECISION_BRIDGE_${name}`]: '' }));
        await start({ apiKey: 'explicit-fixture' }, { ...accounts, [`DECISION_BRIDGE_${name}`]: '' });
        await start({ apiKey: { $env: name } }, { ...accounts, [name]: 'selected-fixture', [`DECISION_BRIDGE_${name}`]: '' });
        await assert.rejects(start({ apiKey: { $env: name } }, { ...accounts, [`DECISION_BRIDGE_${name}`]: 'scoped-fixture' }),
            { code: 'CREDENTIAL_UNAVAILABLE' });
        await assert.rejects(start({ baseURL: 'https://third-party.invalid' }, { ...accounts, [name]: 'conventional-fixture' }));
    });
});

test('injected environments cannot borrow ambient provider credentials or partial Cloudflare pairs', async t => {
    for (const name of ['OPENAI_API_KEY', 'DECISION_BRIDGE_OPENAI_API_KEY', 'OPENROUTER_API_KEY', 'DECISION_BRIDGE_OPENROUTER_API_KEY']) {
        const before = process.env[name]; process.env[name] = 'ambient-fixture';
        t.after(() => { if (before === undefined) delete process.env[name]; else process.env[name] = before; });
    }
    await assert.rejects(createConfiguredRunner(config('openai-decisions'), { env: {} }));
    await assert.rejects(createConfiguredRunner(config('gemini-decisions'), { env: { GOOGLE_API_KEY: 'not-an-alias' } }));
    for (const type of ['cloudflare-decisions', 'cloudflare-extraction']) {
        await assert.rejects(createConfiguredRunner(config(type), { env: { CLOUDFLARE_API_TOKEN: 'fixture' } }));
        await assert.rejects(createConfiguredRunner(config(type), { env: { CLOUDFLARE_ACCOUNT_ID: 'fixture' } }));
        await assert.rejects(createConfiguredRunner(config(type), { env: { CLOUDFLARE_API_TOKEN: 'fixture',
            CLOUDFLARE_ACCOUNT_ID: 'valid-fixture', DECISION_BRIDGE_CLOUDFLARE_ACCOUNT_ID: '' } }));
        const runner = await createConfiguredRunner(config(type, { accountId: { $env: 'CHOSEN_ACCOUNT' } }), {
            env: { CLOUDFLARE_API_TOKEN: 'fixture', CHOSEN_ACCOUNT: 'fixture', DECISION_BRIDGE_CLOUDFLARE_ACCOUNT_ID: '' },
        });
        await runner.close();
    }
});

test('lazy decision and extraction routes capture aliases without consulting later ambient state', async t => {
    for (const name of ['OPENROUTER_API_KEY', 'DECISION_BRIDGE_OPENROUTER_API_KEY']) {
        const before = process.env[name]; process.env[name] = 'ambient-route-fixture';
        t.after(() => { if (before === undefined) delete process.env[name]; else process.env[name] = before; });
    }
    const headers = [];
    const extractionRequest = { images: ['data:image/webp;base64,UklGRiIAAABXRUJQVlA4IBYAAAAwAQCdASoBAAEADsD+JaQAA3AAAAAA'],
        fields: { name: { type: 'text' } } };
    t.mock.method(globalThis, 'fetch', async (url, init) => {
        assert.equal(new URL(url).pathname, '/api/v1/decisions');
        headers.push(init.headers);
        const extraction = JSON.parse(init.body).questions.name?.type === 'extract_text';
        return Response.json({ model: 'served', answers: extraction ? { name: { type: 'extract_text', value: 'Ada', spans: [null, [0, 3]] } }
            : { ready: { type: 'noul', noul: 0, confidence: 0, future: { value: null } } },
        usage: { input_tokens: 0, output_tokens: 0, future: { zero: 0 } }, ...(extraction ? { state_text: null } : {}) });
    });
    for (const operation of ['decision', 'extraction']) {
        const settings = { schemaVersion: 4, evaluators: { e: { type: 'routing', options: { operation,
            routing: { defaultRoute: 'r', routes: { r: { model: 'vendor/model', config: {
                type: `openrouter-${operation === 'decision' ? 'decisions' : 'extraction'}`,
            } } } } } } }, flows: { a: { revision: '1', inputs: ['request'], evaluator: 'e', operation } } };
        const env = { OPENROUTER_API_KEY: 'old-fixture', DECISION_BRIDGE_OPENROUTER_API_KEY: 'captured-fixture' };
        const runner = await createConfiguredRunner(settings, { env });
        try {
            env.DECISION_BRIDGE_OPENROUTER_API_KEY = 'changed-fixture';
            const result = await runner.run({ flow: 'a', kind: 'request', request: operation === 'decision' ? request : extractionRequest });
            assert.equal(result.status, 'completed', JSON.stringify(result.errors));
            assert.equal(new Headers(headers.at(-1)).get('authorization'), 'Bearer captured-fixture');
            if (operation === 'decision') {
                assert.deepEqual(result.evaluation.result.meta.openRouter.usage.future, { zero: 0 });
                assert.equal(result.evaluation.result.meta.openRouter.answers.ready.confidence, 0);
            }
            const saved = await runner.store.get(result.taskId, runner.namespace);
            assert.equal(JSON.stringify(saved).includes('captured-fixture'), false);
        } finally { await runner.close(); }
        const isolated = await createConfiguredRunner(settings, { env: {} });
        try {
            const result = await isolated.run({ flow: 'a', kind: 'request', request: operation === 'decision' ? request : extractionRequest });
            assert.notEqual(result.status, 'completed');
        } finally { await isolated.close(); }
    }
    assert.equal(headers.length, 2);
});

test('configured OpenRouter discovery runs at dispatch and reuses the endpoint catalog', async t => {
    for (const operation of ['decision', 'extraction']) await t.test(operation, async t => {
        const extraction = operation === 'extraction';
        const modality = extraction ? 'image' : 'audio';
        const catalog = extraction ? '?endpoints=%2Fapi%2Falpha%2Fextractions' : '?output_modalities=decisions';
        const models = ['vendor/text-only', 'vendor/multimodal'];
        const calls = [];
        let compatible = true;
        t.mock.method(globalThis, 'fetch', async (url, init) => {
            if (init.method === 'GET') {
                assert.equal(new URL(url).pathname, '/api/v1/models');
                calls.push(new URL(url).search);
                return Response.json({ data: models.map((id, index) => ({ id, architecture: { input_modalities: [index && compatible ? modality : 'text'] } })) });
            }
            assert.equal(new URL(url).pathname, '/api/v1/decisions');
            const { model, questions } = JSON.parse(init.body);
            if (extraction) assert.equal(questions.value.type, 'extract_text');
            calls.push(model);
            return Response.json({ model, usage: { input_tokens: 1, output_tokens: 0 }, answers: extraction
                ? { value: { type: 'extract_text', value: 'Ada' } } : { ready: { type: 'noul', noul: 0.8 } } });
        });
        const route = model => ({ model, config: { type: extraction ? 'openrouter-extraction' : 'openrouter-decisions' } });
        const routing = { defaultRoute: 'auto', routes: {
            auto: { policy: 'deterministic', candidates: ['text', 'media'], priority: ['text', 'media'], openRouterCatalog: { ttlMs: 60000 } },
            text: route(models[0]), media: route(models[1]),
        } };
        const settings = { schemaVersion: 4,
            evaluators: { e: { type: 'routing', options: { operation, routing } } },
            flows: { a: { revision: '1', inputs: ['request'], evaluator: 'e', operation } } };
        const runtime = { env: { OPENROUTER_API_KEY: 'fixture' } };
        const input = { flow: 'a', kind: 'request', request: extraction
            ? { images: ['data:image/webp;base64,UklGRiIAAABXRUJQVlA4IBYAAAAwAQCdASoBAAEADsD+JaQAA3AAAAAA'], fields: { value: { type: 'text' } } }
            : { input: [{ type: 'audio', dataUrl: 'data:audio/wav;base64,YQ==' }], questions: request.questions } };
        const runner = await createConfiguredRunner(settings, runtime);
        try {
            const preview = await runner.preview(input);
            assert.equal(preview.inference, false);
            assert.equal(preview.delivery, false);
            assert.deepEqual(calls, []);
            const explicit = await runner.run({ ...input, request: { ...input.request, model: models[0] } });
            assert.equal(explicit.status, 'completed', JSON.stringify(explicit.errors));
            assert.deepEqual(calls, [models[0]]);
            for (let index = 0; index < 2; index++) {
                const report = await runner.run(input);
                assert.equal(report.status, 'completed', JSON.stringify(report.errors));
                const { task } = await runner.store.get(report.taskId, runner.namespace);
                assert.equal(task.result.meta.routing.selectedRoute, 'media');
            }
            assert.deepEqual(calls, [models[0], catalog, models[1], models[1]]);
        } finally { await runner.close(); }
        compatible = false;
        calls.length = 0;
        const incompatible = await createConfiguredRunner(settings, runtime);
        try {
            const report = await incompatible.run(input);
            const { task } = await incompatible.store.get(report.taskId, incompatible.namespace);
            assert.equal(report.status, 'failed');
            assert.equal(task.errors[0].code, 'NO_ELIGIBLE_ROUTE');
            assert.equal(task.errors[0].ambiguous, false);
            assert.deepEqual(task.errors[0].routing.attempts, []);
            assert.deepEqual(calls, [catalog]);
        } finally { await incompatible.close(); }
    });
});

test('configured routing rejects an invalid operation or absent default route at startup', async () => {
    const routing = { defaultRoute: 'primary', routes: { primary: { model: 'vendor/model', config: {
        type: 'openrouter-decisions', apiKey: 'fixture',
    } } } };
    const start = options => createConfiguredRunner({ schemaVersion: 4,
        evaluators: { e: { type: 'routing', options } },
        flows: { a: { revision: '1', inputs: ['request'], evaluator: 'e' } } });
    await assert.rejects(start({ operation: 'extracton', routing }), /operation must be decision or extraction/);
    await assert.rejects(start({ routing: { routes: routing.routes } }), /requires a defaultRoute/);
    const runner = await start({ routing, revision: null });
    await runner.close();
});

test('Live item acknowledgements retain additive native fields through the attachment', async () => {
    let receive; const notifications = [];
    const item = { id: 'fixture-item', role: 'user', content: 'Fixture', future: { zero: 0, absent: null } };
    const controller = createLiveDecisions({ transport: {
        subscribe(callback) { receive = callback; return () => {}; },
        send(command) { receive({ kind: 'event', event: { type: 'decision.item.created', event_id: 'fixture-ack',
            client_event_id: command.event_id, item, future: [] } }); },
    } });
    const attachment = attachLiveController({ controller, flow: 'a', runner: { ...runnerSchema, run() { throw Error('Acknowledgements must not evaluate'); } },
        onNotification: value => notifications.push(value) });
    try {
        const ack = await attachment.controller.createItem({ id: item.id, role: item.role, content: item.content });
        await attachment.drain();
        assert.deepEqual(ack.item, item); assert.deepEqual(notifications[0].item, item);
        assert.equal(attachment.status().decisions, 0);
    } finally { await attachment.stop(); controller.dispose(); }
});

test('native additive usage survives SQLite, saved admission, reprocess and transfer without inference', async () => {
    let calls = 0;
    const usage = { input_tokens: 2, output_tokens: 0, total_tokens: 2,
        input_tokens_details: { cached_tokens: 0, cache_write_tokens: 2,
            cache_write_tokens_details: { ttl_30m_tokens: 0, ttl_12h_tokens: 2, future: null } },
        output_tokens_details: { reasoning_tokens: 0 }, future: { zero: 0, absent: null } };
    const provider = createProvider({ type: 'openai-decisions', apiKey: 'fixture', fetchImpl: async () => {
        calls++;
        return Response.json({ model: 'served', future: { retained: true }, usage,
            answers: [{ type: 'predicate', name: 'ready', probability: 0.812345678901234,
                probabilities: { opaque: true }, confidence: null, future: [0, null] }] });
    } });
    const store = createSQLiteStore(':memory:');
    const evaluator = decisionEvaluator(createBridge({ provider }));
    const runner = createRunner({ store, evaluators: { e: evaluator },
        flows: { a: { revision: '1', inputs: ['request', 'result'], evaluator: 'e' } } });
    try {
        const first = await runner.run({ flow: 'a', kind: 'request', request });
        assert.equal(first.status, 'completed');
        const result = first.evaluation.result;
        assert.deepEqual(result.meta.openaiDecisions.usage, usage);
        assert.equal(result.answers.ready.noul, 0.812345678901234);
        assert.equal(Object.hasOwn(result.answers.ready, 'confidence'), false);
        assert.equal(Object.hasOwn(result.answers.ready, 'probabilities'), false);
        assert.equal((await runner.run({ flow: 'a', kind: 'result', result, validation: { request } })).status, 'completed');
        const replay = await runner.reprocess(first.taskId);
        assert.equal((await runner.execute(replay.taskId)).status, 'completed');
        const imported = await runner.importTask(await collectExport(runner, first.taskId), { flow: 'a' });
        assert.deepEqual((await runner.execute(imported.taskId)).evaluation.result.meta.openaiDecisions.usage, usage);
        const invalid = structuredClone(result); invalid.answers.ready.noul = -1;
        assert.throws(() => evaluator.validateSaved(invalid, request));
        assert.equal(first.schemaVersion, 4); assert.equal(calls, 1);
    } finally { await runner.close(); await store.close(); }
});

test('a custom provider can delegate without replacing its application model in saved results', async () => {
    const gemini = createProvider({ type: 'gemini-decisions', model: 'gemini-decision-2', apiKey: 'fixture',
        fetchImpl: async (_, init) => Response.json({
            answers: Object.fromEntries(Object.keys(JSON.parse(init.body).questions)
                .map(key => [key, { type: 'noul', noul: 0.8, confidence: 0.8 }])),
            usage: { total_input_tokens: 1, total_output_tokens: 0 },
        }) });
    const chat = createGenerativeProvider({ type: 'openai-compatible', model: 'vendor/chat', apiKey: 'fixture',
        fetchImpl: async () => Response.json({ choices: [{ finish_reason: 'stop',
            message: { role: 'assistant', content: JSON.stringify({ answers: { ready: { noul: 0.8 } } }) } }] }) });
    for (const [define, backend] of [[defineDecisionProvider, gemini], [defineGenerativeProvider, chat]]) {
        const provider = define({ name: 'project-adapter', defaultModel: 'project/choice',
            probabilitySource: backend.probabilitySource,
            evaluate: (input, options) => backend.evaluate({ ...input, model: backend.defaultModel }, options) });
        const evaluator = decisionEvaluator(createBridge({ provider }));
        const result = await evaluator.execute(request, {});
        assert.equal(result.model, backend.defaultModel);
        assert.equal(result.meta.resolvedModel, provider.defaultModel);
        assert.deepEqual(evaluator.validateSaved(result, request), result);
        const altered = structuredClone(result);
        altered.meta.resolvedModel = backend.defaultModel;
        assert.throws(() => evaluator.validateSaved(altered, request), { code: 'INVALID_SAVED_OUTPUT' });
    }
});

test('generative presets preserve dispatch identity with or without a service model label', async () => {
    const content = JSON.stringify({ answers: { ready: { noul: 0.8 } } });
    for (const type of ['openai-compatible', 'openrouter', 'anthropic']) {
        const model = type === 'anthropic' ? 'claude-opus-5-5' : 'vendor/generative';
        const input = { ...request, model: ' ' + model + ' ' };
        for (const reported of [undefined, 'served-build']) {
            const provider = createGenerativeProvider({ type, apiKey: 'fixture', fetchImpl: async (_, init) => {
                assert.equal(JSON.parse(init.body).model, model);
                if (type === 'anthropic') return Response.json({ id: 'fixture', type: 'message', role: 'assistant',
                    model: reported, content: [{ type: 'text', text: content }], stop_reason: 'end_turn',
                    usage: { input_tokens: 1, output_tokens: 0 } });
                return Response.json({ model: reported, choices: [{ index: 0, finish_reason: 'stop',
                    message: { role: 'assistant', content } }] });
            } });
            const evaluator = decisionEvaluator(createBridge({ provider }));
            const result = await evaluator.execute(input, {});
            assert.equal(result.model, reported ?? model);
            assert.deepEqual(evaluator.validateSaved(result, input), result);
            for (const key of ['resolvedModel', 'modelSource', 'reportedModel']) {
                const changed = structuredClone(result);
                if (key === 'resolvedModel' || changed.meta[key] === undefined) changed.meta[key] = 'another-model';
                else delete changed.meta[key];
                assert.throws(() => evaluator.validateSaved(changed, input), { code: 'INVALID_SAVED_OUTPUT' });
            }
        }
    }
});

test('Anthropic effective model chooses schema output while retaining explicit tool validation and API version', async t => {
    const wires = [];
    t.mock.method(globalThis, 'fetch', async (_url, init) => {
        wires.push({ body: JSON.parse(init.body), headers: new Headers(init.headers) });
        return Response.json({ id: 'fixture', type: 'message', role: 'assistant', model: 'claude-opus-5-5',
            content: [{ type: 'text', text: JSON.stringify({ answers: { ready: { noul: 0, future: null } }, future: [] }) }],
            stop_reason: 'end_turn', usage: { input_tokens: 1, output_tokens: 0 } });
    });
    const env = { DECISION_BRIDGE_ANTHROPIC_API_KEY: 'anthropic-fixture' };
    const input = { ...request, model: 'claude-opus-5-5' };
    const fixed = await createConfiguredRunner(config('anthropic', { model: 'claude-sonnet-4-5' }), { env });
    try {
        await assert.rejects(fixed.submit({ flow: 'a', kind: 'request', request: input }), { code: 'VALIDATION_ERROR' });
        assert.equal(wires.length, 0);
    } finally { await fixed.close(); }
    const runner = await createConfiguredRunner(config('anthropic'), { env });
    try {
        const result = await runner.run({ flow: 'a', kind: 'request', request: input });
        assert.equal(result.status, 'completed'); assert.equal(result.evaluation.result.answers.ready.noul, 0);
        assert.equal(wires[0].body.output_config.format.type, 'json_schema');
        assert.equal(Object.hasOwn(wires[0].body, 'tools'), false);
        assert.equal(wires[0].headers.get('anthropic-version'), '2023-06-01');
        assert.equal(wires[0].headers.get('x-api-key'), 'anthropic-fixture');
        await runner.reprocess(result.taskId); assert.equal(wires.length, 1);
        const explicit = createGenerativeProvider({ type: 'anthropic', apiKey: 'fixture', model: input.model, responseFormat: 'tool' });
        await assert.rejects(explicit.evaluate(input)); assert.equal(wires.length, 1);
    } finally { await runner.close(); }
});
