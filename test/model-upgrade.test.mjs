// Exercise configured worker selection and result validation through package exports.
import test from 'node:test';
import assert from 'node:assert/strict';
import { createConfiguredRunner } from '@fayegram-ai/decision-bridge-connectors/node';

const env = { GEMINI_API_KEY: 'fixture', CLOUDFLARE_ACCOUNT_ID: 'fixture',
    CLOUDFLARE_API_TOKEN: 'fixture', OPENROUTER_API_KEY: 'fixture' };
const evaluators = {
    gemini: { type: 'decision', options: { provider: { type: 'gemini-decisions' } } },
    cf: { type: 'extraction', options: { provider: { type: 'cloudflare-extraction' } } },
    or: { type: 'decision', options: { provider: { type: 'openrouter-decisions', model: 'vendor/decision' } } },
    ore: { type: 'extraction', options: { provider: { type: 'openrouter-extraction', model: 'vendor/extract' } } },
    routed: { type: 'routing', options: { routing: { defaultRoute: 'p', routes: {
        p: { model: 'vendor/decision', config: { type: 'openrouter-decisions' } },
    } } } },
};
const config = { schemaVersion: 4, evaluators, flows: Object.fromEntries(
    Object.entries(evaluators).map(([name, { type }]) => [name, {
        revision: '1', evaluator: name, operation: type === 'extraction' ? 'extraction' : 'decision',
        inputs: type === 'routing' ? ['request'] : ['request', 'result'],
    }]),
) };

async function revisionsFor(settings, environment) {
    const runner = await createConfiguredRunner(settings, { env: environment });
    try {
        const ready = await runner.ready;
        return Object.fromEntries(Object.entries(ready).map(([name, flow]) => [name, flow.runtimeRevision]));
    } finally { await runner.close(); }
}

test('changing a referenced model, fallback or native protocol isolates existing work', async () => {
    const settings = structuredClone(config);
    settings.evaluators.gemini.options.provider.model = { $env: 'MODEL' };
    settings.evaluators.routed.options.routing.routes.p = { model: { $env: 'MODEL' }, config: { type: 'gemini-decisions' } };
    settings.evaluators.ore.options.provider.protocol = { $env: 'PROTOCOL' };
    const provider = settings.evaluators.or.options.provider;
    delete provider.model;
    provider.fallbackModel = { $env: 'FALLBACK' };
    const before = await revisionsFor(settings, { ...env, MODEL: 'gemini-decision-1', PROTOCOL: 'alpha', FALLBACK: 'vendor/a' });
    const after = await revisionsFor(settings, { ...env, MODEL: 'gemini-decision-2', PROTOCOL: 'v1', FALLBACK: 'vendor/b' });
    for (const name of Object.keys(before)) {
        if (['gemini', 'routed', 'ore', 'or'].includes(name)) assert.notEqual(after[name], before[name], name);
        else assert.equal(after[name], before[name], name);
    }
});

test('automatic selection and upstream routing controls participate in the worker revision', async () => {
    const settings = structuredClone(config);
    const first = settings.evaluators.routed.options.routing.routes.p;
    first.config.providerPreferences = { only: [{ $env: 'UPSTREAM' }], sort: { $env: 'SORT' } };
    settings.evaluators.chat = { type: 'decision', options: { provider: { type: 'openrouter', model: 'vendor/chat',
        parameters: { provider: structuredClone(first.config.providerPreferences) } } } };
    settings.flows.chat = { revision: '1', evaluator: 'chat', inputs: ['request'] };
    const second = { model: 'vendor/second', config: { type: 'openrouter-decisions' } };
    settings.evaluators.routed.options.routing = { defaultRoute: 'auto', routes: {
        first, second, auto: { policy: 'deterministic', candidates: ['first', 'second'], priority: [{ $env: 'PRIORITY' }] },
    } };
    const original = { ...env, PRIORITY: 'first', UPSTREAM: 'one', SORT: 'price' };
    const before = await revisionsFor(settings, original);
    for (const change of [{ PRIORITY: 'second' }, { UPSTREAM: 'two' }, { SORT: 'latency' }]) {
        const after = await revisionsFor(settings, { ...original, ...change });
        const changed = Object.keys(before).filter(name => after[name] !== before[name]).sort();
        assert.deepEqual(changed, change.PRIORITY ? ['routed'] : ['chat', 'routed']);
    }
    assert.deepEqual(await revisionsFor(settings, { ...original, OPENROUTER_API_KEY: 'rotated' }), before);
});

test('worker eligibility follows the effective fallback policy without depending on credential values', async t => {
    const fetch = t.mock.method(globalThis, 'fetch', assert.fail);
    const settings = structuredClone(config);
    settings.store = { type: 'sqlite', options: { path: ':memory:' } };
    const provider = settings.evaluators.or.options.provider;
    delete provider.model;
    provider.fallbackModel = 'vendor/decision';
    const route = settings.evaluators.routed.options.routing.routes.p;
    delete route.model;
    route.fallbackModel = provider.fallbackModel;
    const enabled = await revisionsFor(settings, env);
    const rotated = await revisionsFor(settings, { ...env, OPENROUTER_API_KEY: 'rotated-fixture' });
    const disabled = await revisionsFor(settings, { ...env, DECISION_ALLOW_MODEL_FALLBACK: 'false' });
    assert.deepEqual(rotated, enabled);
    for (const name of Object.keys(enabled)) {
        if (['or', 'routed'].includes(name)) assert.notEqual(disabled[name], enabled[name]);
        else assert.equal(disabled[name], enabled[name]);
    }
    assert.equal(fetch.mock.callCount(), 0);
});

test('unbound Cloudflare extraction tracks the resolved fallback policy', async () => {
    const settings = structuredClone(config);
    settings.evaluators.cf.options.provider.fallbackModel = 'clairic-flash';
    const before = await revisionsFor(settings, env);
    const after = await revisionsFor(settings, { ...env, DECISION_ALLOW_MODEL_FALLBACK: 'false' });
    assert.notEqual(before.cf, after.cf);
});

test('current model evidence rejects conflicting fields and permits an upstream build label', async t => {
    const fetch = t.mock.method(globalThis, 'fetch', async () => Response.json({ model: 'served-build',
        answers: { ready: { type: 'noul', noul: 0.8 } }, usage: { input_tokens: 1, output_tokens: 0 } }));
    const runner = await createConfiguredRunner(config, { env });
    const request = { state: 'Ada', questions: { ready: { type: 'noul', instructions: 'Ready?' } } };
    try {
        const first = await runner.run({ flow: 'or', kind: 'request', request });
        assert.equal(first.status, 'completed');
        const { task: { result } } = await runner.store.get(first.taskId, runner.namespace);
        assert.equal(result.meta.reportedModel, 'served-build');
        assert.equal(result.meta.resolvedModel, 'vendor/decision');
        const saved = { flow: 'or', kind: 'result', result, validation: { request } };
        const accepted = await runner.run(saved);
        assert.equal(accepted.status, 'completed');
        const replay = await runner.reprocess(accepted.taskId);
        const imported = await runner.importTask(runner.exportTask(accepted.taskId), { flow: 'or' });
        for (const item of [replay, imported]) {
            assert.equal((await runner.execute(item.taskId)).status, 'completed');
            const { task } = await runner.store.get(item.taskId, runner.namespace);
            assert.deepEqual(task.result, result);
            assert.deepEqual(task.input.validation.request, request);
        }
        for (const change of [{ modelOrigin: 'request' }, { modelOrigin: 'default' }, { modelOrigin: 'unknown' }, { modelSource: 'unknown' },
            { provider: 'jev' }, { requestedModel: 'wrong' }, { resolvedModel: 'other' }, { reportedModel: 'other' }]) {
            const altered = { ...result, meta: { ...result.meta, ...change } };
            await assert.rejects(runner.submit({ ...saved, result: altered }), { code: 'INVALID_SAVED_OUTPUT' });
        }
        for (const key of ['modelOrigin', 'resolvedModel', 'modelSource', 'reportedModel']) {
            const missing = structuredClone(result);
            delete missing.meta[key];
            await assert.rejects(runner.submit({ ...saved, result: missing }), { code: 'INVALID_SAVED_OUTPUT' });
        }
        assert.equal(fetch.mock.callCount(), 1);
    } finally { await runner.close(); }
});
