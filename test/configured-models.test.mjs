// Configured runners own credential discovery and the environment used by lazy routes.
import test from 'node:test';
import assert from 'node:assert/strict';
import { createConfiguredRunner } from './helpers/runner.mjs';

const request = { flow: 'review', kind: 'request',
    request: { state: 'Ada', questions: { ready: { type: 'noul', instructions: 'Ready?' } } } };
const extraction = { ...request, request: { state: 'Ada', fields: { name: { type: 'text' } } } };
const config = (evaluator, operation = 'decision') => ({ schemaVersion: 4, evaluators: { e: evaluator },
    flows: { review: { revision: '1', operation, evaluator: 'e', inputs: ['request'] } } });
const direct = (provider, operation = 'decision') => config({ type: operation, options: { provider } }, operation);
const routed = (route, settings = {}, operation = 'decision') => config({ type: 'routing', options: { operation,
    routing: { defaultRoute: 'p', routes: { p: route }, ...settings } } }, operation);

function ambient(t, name, value) {
    const before = process.env[name];
    process.env[name] = value;
    t.after(() => { if (before === undefined) delete process.env[name]; else process.env[name] = before; });
}

function capture(t) {
    const wires = [];
    t.mock.method(globalThis, 'fetch', async (_url, init) => {
        const body = JSON.parse(init.body);
        wires.push(body);
        return Response.json({ model: 'served', usage: { input_tokens: 1, output_tokens: 0 },
            answers: body.questions.name ? { name: { type: 'extract_text', value: 'Ada' } }
                : { ready: { type: 'noul', noul: 0.8 } } });
    });
    return wires;
}

test('model-only configurations cannot cause credential inference outside an isolated environment', async t => {
    ambient(t, 'DECISION_BRIDGE_GEMINI_API_KEY', 'ambient-fixture');
    ambient(t, 'DECISION_BRIDGE_CLOUDFLARE_API_TOKEN', 'ambient-fixture');
    ambient(t, 'DECISION_BRIDGE_CLOUDFLARE_ACCOUNT_ID', 'ambient-fixture');
    const wires = capture(t);
    for (const settings of [direct({ model: 'gemini-decision-1' }), routed({ model: 'gemini-decision-1', config: {} }),
        routed({ model: 'clairic', config: {} }, {}, 'extraction')]) {
        await assert.rejects(createConfiguredRunner(settings, { env: {} }), /explicit supported provider type/);
    }
    await assert.rejects(createConfiguredRunner(direct({ model: 'clairic' }, 'extraction'), {
        env: { CLOUDFLARE_ACCOUNT_ID: 'fixture', CLOUDFLARE_API_TOKEN: 'fixture' },
    }), /explicit supported provider type/);
    assert.equal(wires.length, 0);
});

test('direct evaluators reject model settings outside options.provider at startup', async t => {
    const wires = capture(t);
    for (const operation of ['decision', 'extraction']) {
        const type = operation === 'decision' ? 'openrouter-decisions' : 'openrouter-extraction';
        const provider = { type, apiKey: 'fixture', fallbackModel: 'vendor/fallback' };
        for (const misplaced of [{ model: 'vendor/bound' }, { fallbackModel: 'vendor/other' }, { allowModelFallback: false }]) {
            const settings = config({ type: operation, options: { provider, ...misplaced } }, operation);
            await assert.rejects(createConfiguredRunner(settings, { env: {} }), /Direct evaluator options/);
        }
    }
    assert.equal(wires.length, 0);
});

test('a concrete route selects its model without changing the descriptor', async t => {
    const wires = capture(t);
    const provider = { type: 'openrouter-decisions', apiKey: 'fixture' };
    const model = 'vendor/model';
    const settings = routed({ model, config: provider });
    const original = structuredClone(settings);
    const runner = await createConfiguredRunner(settings, { env: {} });
    try {
        const report = await runner.run(request);
        assert.equal(report.status, 'completed');
        assert.equal(report.evaluation.result.meta.modelOrigin, 'route');
        assert.equal(report.evaluation.result.meta.routing.selectedModel, model);
        assert.equal(wires.length, 1);
        assert.equal(wires[0].model, model);
        assert.deepEqual(settings, original);
        assert.deepEqual(runner.config.evaluators, original.evaluators);
    } finally { await runner.close(); }
});

test('direct and routed fallback permissions are captured from the runner and respect explicit false', async t => {
    ambient(t, 'DECISION_ALLOW_MODEL_FALLBACK', 'false');
    const wires = capture(t);
    const fallbackModel = 'vendor/fallback';
    for (const operation of ['decision', 'extraction']) {
        const provider = { type: operation === 'decision' ? 'openrouter-decisions' : 'openrouter-extraction', apiKey: 'fixture' };
        const task = operation === 'decision' ? request : extraction;
        for (const routing of [false, true]) {
            const settings = permission => routing
                ? routed({ config: provider, fallbackModel }, permission, operation)
                : direct({ ...provider, fallbackModel, ...permission }, operation);
            const env = {};
            const runner = await createConfiguredRunner(settings({}), { env });
            try {
                env.DECISION_ALLOW_MODEL_FALLBACK = 'false';
                const report = await runner.run(task);
                assert.equal(report.status, 'completed', JSON.stringify(report.errors));
                assert.equal(report.evaluation.result.meta.modelOrigin, 'user-fallback');
                assert.equal(wires.at(-1).model, fallbackModel);
            } finally { await runner.close(); }
            const before = wires.length;
            const denied = await createConfiguredRunner(settings({ allowModelFallback: false }),
                { env: { DECISION_ALLOW_MODEL_FALLBACK: 'true' } });
            try {
                if (routing) {
                    const result = await denied.run(task);
                    assert.equal(result.status, 'failed');
                } else await assert.rejects(denied.submit(task), /Supply a model/);
                assert.equal(wires.length, before);
                const explicit = await denied.run({ ...task, request: { ...task.request, model: 'vendor/explicit' } });
                assert.equal(explicit.status, 'completed');
                assert.equal(wires.at(-1).model, 'vendor/explicit');
            } finally { await denied.close(); }
        }
    }
    const provider = { type: 'openrouter-decisions', apiKey: 'fixture', fallbackModel };
    await assert.rejects(createConfiguredRunner(direct(provider),
        { env: { DECISION_ALLOW_MODEL_FALLBACK: '0' } }), /must be true or false/);
    const disabled = await createConfiguredRunner(direct(provider), { env: { DECISION_ALLOW_MODEL_FALLBACK: 'false' } });
    try { await assert.rejects(disabled.submit(request), /Supply a model/); } finally { await disabled.close(); }
});

test('automatic recovery keeps a requested model on authorized connections and records both attempts', async t => {
    const calls = [];
    const model = 'vendor/one';
    const target = (name, model) => ({ model, config: { type: 'openrouter-decisions', apiKey: 'fixture',
        baseURL: 'https://' + name + '.example', protocol: 'v1' } });
    const candidates = ['primary', 'other', 'backup'];
    const routing = { defaultRoute: 'auto', routes: {
        auto: { policy: 'deterministic', candidates, priority: candidates,
            failover: { routes: ['other', 'backup'], maxAttempts: 2 } },
        primary: target('primary', model), other: target('other', 'vendor/two'), backup: target('backup', model),
    } };
    t.mock.method(globalThis, 'fetch', async (url, init) => {
        calls.push([new URL(url).hostname, JSON.parse(init.body).model]);
        if (calls.length === 1) return Response.json({ error: { code: 429, message: 'Busy' } }, { status: 429 });
        return Response.json({ model: 'served', usage: { input_tokens: 1, output_tokens: 0 },
            answers: { ready: { type: 'noul', noul: 0.8 } } });
    });
    const runner = await createConfiguredRunner(config({ type: 'routing', options: { routing } }), { env: {} });
    try {
        const report = await runner.run({ ...request, request: { ...request.request, model } });
        assert.equal(report.status, 'completed', JSON.stringify(report.errors));
        assert.deepEqual(calls, [['primary.example', model], ['backup.example', model]]);
        const { attempts, selectedRoute } = report.evaluation.result.meta.routing;
        assert.equal(selectedRoute, 'backup');
        assert.deepEqual(attempts.map(a => [a.route, a.requestedModel, a.resolvedModel, a.modelOrigin]),
            [['primary', model, model, 'request'], ['backup', model, model, 'request']]);
    } finally { await runner.close(); }
});
