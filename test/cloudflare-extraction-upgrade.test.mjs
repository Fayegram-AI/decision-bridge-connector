import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { CloudflareExtractionProvider } from '@fayegram-ai/decision-bridge/extraction';
import { consumeSource, createCallbackConnector, createRunner, extractionEvaluator, routedExtractionEvaluator } from '@fayegram-ai/decision-bridge-connectors';
import { createConfiguredRunner, createSpoolSource } from '@fayegram-ai/decision-bridge-connectors/node';
import { createSQLiteStore } from '@fayegram-ai/decision-bridge-connectors/sqlite';

const config = {
    schemaVersion: 4,
    evaluators: { cf: { type: 'extraction', options: { provider: { type: 'cloudflare-extraction' } } } },
    flows: { extract: { revision: '1', operation: 'extraction', inputs: ['request', 'result'], evaluator: 'cf' } },
};
const fields = { name: { type: 'text' } };
const validRequest = { model: '@cf/cloudflare/clairic', state: 'Ada', fields };
const invalidRequest = { ...validRequest, fields: { ['x'.repeat(65)]: { type: 'text' } } };
const env = { CLOUDFLARE_API_TOKEN: 'fixture', CLOUDFLARE_ACCOUNT_ID: 'fixture' };
const flow = { revision: '1', operation: 'extraction', inputs: ['request'], evaluator: 'cf' };
const pdf = { content_type: 'application/pdf', base64: 'JVBERi0xLjQKJSVFT0Y=' };
function native(model) {
    return { model, answers: { name: { type: 'text', value: 'Ada', span: null } }, truncated: false,
        usage: { input_tokens: 1, output_tokens: 0 } };
}
function direct(fetchImpl) {
    return extractionEvaluator(new CloudflareExtractionProvider({ accountId: 'fixture', apiKey: 'fixture', fetchImpl }));
}

test('spool intake quarantines a PDF exceeding the Cloudflare evaluator request limit before admission', async t => {
    const directory = await mkdtemp(join(tmpdir(), 'dbc-extraction-budget-'));
    const calls = t.mock.method(globalThis, 'fetch', assert.fail);
    const settings = structuredClone(config);
    settings.store = { type: 'sqlite', options: { path: 'state.sqlite' } };
    settings.evaluators.cf.options.provider.maxRequestBytes = 64;
    const controller = new AbortController();
    let runner;
    try {
        runner = await createConfiguredRunner(settings, { baseDir: directory, env });
        const source = createSpoolSource({ directory, flow: 'extract', inputMode: 'request' });
        const input = JSON.stringify({ documents: [pdf], fields });
        await writeFile(join(directory, 'input.json'), input);
        let failure;
        const summary = await consumeSource(runner, source, { concurrency: 1, acknowledge: 'admitted',
            signal: AbortSignal.any([controller.signal, AbortSignal.timeout(5000)]),
            onOutcome(outcome) { failure = outcome.error; controller.abort(); } });
        assert.equal(summary.admitted, 0);
        assert.equal(summary.rejected, 1);
        assert.equal(failure.code, 'REQUEST_TOO_LARGE');
        assert.equal(failure.source, 'client');
        assert.equal(calls.mock.callCount(), 0);
        const claims = await readdir(join(directory, '.quarantine'));
        assert.equal(claims.length, 1);
        assert.equal(await readFile(join(directory, '.quarantine', claims[0], 'input.json'), 'utf8'), input);
        assert.equal(failure.inputInvalid, true);
    } finally { await runner?.close(); await rm(directory, { recursive: true, force: true }); }
});

test('a configured worker validates queued requests and executes matching work once', async t => {
    const calls = t.mock.method(globalThis, 'fetch', async () => Response.json({ success: true, result: native('clairic') }));
    const runner = await createConfiguredRunner(config, { env });
    try {
        await assert.rejects(runner.submit({ flow: 'extract', kind: 'request', request: invalidRequest }), { code: 'VALIDATION_ERROR' });
        const { taskId } = await runner.submit({ flow: 'extract', kind: 'request', request: validRequest });
        assert.equal(calls.mock.callCount(), 0);
        assert.equal((await runner.execute(taskId)).status, 'completed');
        const { task } = await runner.store.get(taskId, runner.namespace);
        assert.deepEqual(task.request, validRequest);
        assert.equal(task.result.meta.requestedModel, '@cf/cloudflare/clairic');
        assert.equal(task.result.meta.resolvedModel, 'clairic');
        assert.equal((await runner.execute(taskId)).status, 'completed');
        assert.equal(calls.mock.callCount(), 1);
    } finally { await runner.close(); }
});

test('an extraction export can be replayed offline with a lower dispatch budget', async t => {
    const calls = t.mock.method(globalThis, 'fetch', assert.fail);
    const source = createRunner({
        evaluators: { cf: direct(async () => Response.json({ success: true, result: native('clairic') })) },
        flows: { extract: flow },
    });
    const settings = structuredClone(config);
    settings.evaluators.cf.options.provider.maxRequestBytes = 64;
    settings.evaluators.flash = structuredClone(settings.evaluators.cf);
    settings.evaluators.flash.options.provider.model = 'clairic-flash';
    settings.flows.flash = { ...settings.flows.extract, evaluator: 'flash' };
    const runner = await createConfiguredRunner(settings, { env });
    try {
        const input = { flow: 'extract', kind: 'request', request: validRequest };
        const { taskId } = await source.run(input);
        await assert.rejects(runner.preview(input), { code: 'REQUEST_TOO_LARGE' });
        await assert.rejects(runner.importTask(source.exportTask(taskId), { flow: 'flash' }), { code: 'INVALID_SAVED_OUTPUT' });
        const imported = await runner.importTask(source.exportTask(taskId), { flow: 'extract' });
        const completed = await runner.execute(imported.taskId);
        const replay = await runner.reprocess(imported.taskId);
        for (const report of [completed, await runner.execute(replay.taskId)]) {
            assert.equal(report.status, 'completed');
            assert.equal(report.schemaVersion, 4);
            const { task } = await runner.store.get(report.taskId, runner.namespace);
            assert.equal(task.result.meta.requestedModel, '@cf/cloudflare/clairic');
            assert.equal(task.result.meta.resolvedModel, 'clairic');
            assert.equal(task.result.extraction.answers.name.value, 'Ada');
        }
        assert.equal(calls.mock.callCount(), 0);
    } finally { await runner.close(); await source.close(); }
});

test('saved Clairic forecasts require the original horizon', async () => {
    const request = { state: 'Forecast', fields: { future: { type: 'forecast', min: 0, max: 10, horizon: 2, interval: 'day' } } };
    const result = { ...native('clairic'), answers: { future: { type: 'forecast', value: [1, 2] } } };
    const evaluator = direct(async () => Response.json({ success: true, result }));
    const saved = await evaluator.execute(request, {});
    assert.deepEqual(evaluator.validateSaved(saved, request), saved);
    const incomplete = structuredClone(request);
    delete incomplete.fields.future.horizon;
    assert.throws(() => evaluator.validateSaved(saved, incomplete), { code: 'INVALID_SAVED_OUTPUT' });
});

test('structured Clairic results survive delivery and policy-only replay', async () => {
    const request = { state: 'Service: 4', fields: {
        total: { type: 'compute', decimals: 2 },
        rows: { type: 'list', items: { type: 'object', properties: { label: { type: 'text' }, amount: { type: 'number' } } } },
    } };
    const result = { ...native('clairic'), answers: {
        total: { type: 'compute', value: 4 },
        rows: { type: 'list', value: [{ label: 'Service', amount: 4 }], property_spans: [{ label: [0, 7], amount: null }] },
    } };
    const deliveries = [];
    let calls = 0;
    const runner = createRunner({
        evaluators: { cf: direct(async (_url, init) => {
            calls++;
            assert.deepEqual(JSON.parse(init.body).fields, request.fields);
            return Response.json({ success: true, result });
        }) },
        connectors: { audit: createCallbackConnector(value => {
            deliveries.push(value);
            return { status: 'acknowledged' };
        }) },
        flows: { extract: { ...flow, inputs: ['request', 'result'], connections: [
            { id: 'audit', connector: 'audit', when: 'evaluation.succeeded', payload: 'raw-result' },
        ] } },
    });
    try {
        const input = { flow: 'extract', kind: 'request', request };
        const preview = await runner.preview(input);
        assert.equal(preview.inference, false);
        assert.equal(preview.delivery, false);
        assert.equal(calls, 0);
        assert.deepEqual(deliveries, []);
        const report = await runner.run(input);
        assert.equal(report.status, 'completed');
        assert.equal(report.deliveryCounts.acknowledged, 1);
        assert.deepEqual(deliveries[0].extraction.answers, result.answers);
        const replay = await runner.reprocess(report.taskId);
        const completed = await runner.execute(replay.taskId);
        assert.equal(completed.status, 'completed');
        const { task } = await runner.store.get(completed.taskId, runner.namespace);
        assert.deepEqual(task.result.extraction.answers, result.answers);
        assert.equal(calls, 1);
        assert.equal(deliveries.length, 1);
    } finally { await runner.close(); }
});

test('embedded direct preflight plans failure output and preserves uncertainty after a genuine dispatch', async () => {
    const backing = createSQLiteStore(':memory:');
    let markers = 0; let calls = 0; const notices = [];
    const store = { ...backing, async commit(job, update) {
        await backing.commit(job, update);
        if (job.kind === 'evaluation' && update.job?.stage === 'invoked') markers++;
    } };
    const options = { store, flows: { extract: { ...flow, connections: [
        { id: 'errors', connector: 'alerts', when: 'failure', payload: 'failure' },
    ] } }, connectors: { alerts: createCallbackConnector(payload => { notices.push(payload); return { status: 'acknowledged' }; }) } };
    const producer = createRunner({ ...options, evaluators: { cf: { operation: 'extraction', revision: '1', execute: assert.fail } } });
    const worker = createRunner({ ...options, evaluators: { cf: direct(async () => {
        calls++;
        return calls === 1 ? Response.json({ success: true, result: {} })
            : Response.json({ success: false, errors: [{ code: 3006 }] }, { status: 413 });
    }) } });
    try {
        const { taskId } = await producer.submit({ flow: 'extract', kind: 'request', request: invalidRequest });
        const failed = await worker.execute(taskId);
        assert.equal(failed.status, 'failed'); assert.equal(failed.deliveryCounts.acknowledged, 1);
        assert.equal(notices.length, 1); assert.equal(notices[0].errors[0].code, 'VALIDATION_ERROR');
        assert.equal(markers, 0); assert.equal(calls, 0);

        const ambiguous = await worker.run({ flow: 'extract', kind: 'request', request: validRequest });
        assert.equal(ambiguous.status, 'unknown');
        assert.equal(markers, 1); assert.equal(calls, 1);

        const upstream = await worker.run({ flow: 'extract', kind: 'request', request: validRequest });
        assert.equal(upstream.status, 'unknown');
        const [failure] = (await store.get(upstream.taskId, worker.namespace)).task.errors;
        assert.equal(failure.code, 'REQUEST_TOO_LARGE'); assert.equal(failure.inputInvalid, undefined);
        assert.equal(markers, 2); assert.equal(calls, 2);
    } finally { await producer.close(); await worker.close(); await backing.close(); }
});

for (const action of ['cancel', 'expire']) {
    test(`SQLite fences a direct worker when its claim is lost before the invocation marker (${action})`, async t => {
        const backing = createSQLiteStore(':memory:');
        const fenced = Promise.withResolvers();
        let calls = 0; let first = true;
        const store = { ...backing, async commit(job, update) {
            if (first && update.job?.stage === 'invoked') {
                first = false;
                let clock;
                try {
                    if (action === 'cancel') await worker.cancel(job.taskId);
                    else {
                        clock = t.mock.method(Date, 'now', () => job.leaseUntil + 1);
                        await backing.recover(worker.namespace);
                    }
                    await backing.commit(job, update);
                    fenced.resolve('marker committed');
                } catch (error) { fenced.resolve(error.code); throw error; }
                finally { clock?.mock.restore(); }
                return;
            }
            return backing.commit(job, update);
        } };
        const worker = createRunner({ store, flows: { extract: flow }, evaluators: { cf: direct(async () => {
            calls++; return Response.json({ success: true, result: native('clairic') });
        }) } });
        try {
            const { taskId } = await worker.submit({ flow: 'extract', kind: 'request', request: validRequest });
            await worker.tick({ taskId });
            assert.equal(await fenced.promise, 'STALE_LEASE');
            assert.equal(calls, 0);
            const { jobs } = await backing.get(taskId, worker.namespace);
            assert.equal(jobs[0].stage, 'prepared');
            assert.equal(jobs[0].state, action === 'cancel' ? 'cancelled' : 'pending');
            if (action === 'expire') {
                assert.equal((await worker.execute(taskId)).status, 'completed');
                assert.equal(calls, 1);
            }
        } finally { await worker.close(); await backing.close(); }
    });
}

test('a direct Workers AI binding preserves the inline PDF, Flash selector and nullable span', async () => {
    const documents = [pdf];
    const calls = [];
    const defaultProfile = direct(assert.fail);
    const bound = extractionEvaluator(new CloudflareExtractionProvider({ model: 'clairic',
        apiKey: 'fixture', accountId: 'fixture', maxRequestBytes: 64, fetchImpl: assert.fail }));
    const provider = new CloudflareExtractionProvider({ transport: 'binding', model: 'clairic-flash', ai: { async run(model, body) {
        calls.push({ model, body }); return Response.json(native('clairic-flash'));
    } } });
    const evaluator = extractionEvaluator(provider);
    const runner = createRunner({ flows: { extract: { ...flow, inputs: ['request', 'result'] } }, evaluators: { cf: evaluator } });
    try {
        for (const model of [undefined, '@cf/cloudflare/clairic-flash']) {
            const request = { fields, documents, ...(model ? { model } : {}) };
            const report = await runner.run({ flow: 'extract', kind: 'request', request });
            assert.equal(report.status, 'completed');
            const { task } = await runner.store.get(report.taskId, runner.namespace);
            assert.equal(task.result.meta.requestedModel, model ?? 'clairic-flash');
            assert.equal(task.result.meta.resolvedModel, 'clairic-flash');
            assert.equal(task.result.extraction.answers.name.span, null);
            assert.deepEqual(task.request, request);
            assert.equal(calls.at(-1).model, '@cf/cloudflare/clairic-flash');
            assert.deepEqual(calls.at(-1).body.documents, documents);
            if (model === undefined) {
                assert.throws(() => defaultProfile.validateSaved(task.result, request), { code: 'INVALID_SAVED_OUTPUT' });
                const altered = structuredClone(task.result);
                altered.meta.modelOrigin = 'default';
                assert.throws(() => evaluator.validateSaved(altered, request), { code: 'INVALID_SAVED_OUTPUT' });
            } else {
                assert.deepEqual(defaultProfile.validateSaved(task.result, request), task.result);
                assert.throws(() => bound.validateSaved(task.result, request), { code: 'INVALID_SAVED_OUTPUT' });
            }
            for (const key of ['modelOrigin', 'modelSource', 'reportedModel', 'resolvedModel']) {
                const changed = structuredClone(task.result);
                delete changed.meta[key];
                assert.throws(() => evaluator.validateSaved(changed, request), { code: 'INVALID_SAVED_OUTPUT' });
            }
            const replay = await runner.reprocess(report.taskId);
            assert.equal((await runner.execute(replay.taskId)).status, 'completed');
        }
        assert.equal(calls.length, 2);
    } finally { await runner.close(); }
});

test('Clairic admits up to 32 combined attachments and preserves rotation through direct execution', async t => {
    const image = { content_type: 'image/webp', rotation: 90,
        base64: 'UklGRiIAAABXRUJQVlA4IBYAAAAwAQCdASoBAAEADsD+JaQAA3AAAAAA' };
    const request = { images: [image], documents: Array(31).fill(pdf), fields };
    const calls = t.mock.method(globalThis, 'fetch', async () => Response.json({ success: true, result: native('clairic') }));
    const runner = await createConfiguredRunner(config, { env });
    try {
        const input = { flow: 'extract', kind: 'request', request };
        const first = await runner.run(input);
        assert.equal(first.status, 'completed');
        const body = JSON.parse(calls.mock.calls[0].arguments[1].body);
        assert.deepEqual(body.images, [image]);
        assert.equal(body.documents.length, 31);
        await assert.rejects(runner.submit({ ...input, request: { ...request, images: [image, image] } }),
            { code: 'VALIDATION_ERROR' });
        assert.equal(calls.mock.callCount(), 1);
    } finally { await runner.close(); }
});

test('configured routing selects its Flash route for an inline PDF data URL', async t => {
    const documents = ['data:application/pdf;base64,' + pdf.base64];
    const calls = t.mock.method(globalThis, 'fetch', async () => Response.json({ success: true, result: native('clairic-flash') }));
    const runner = await createConfiguredRunner({ schemaVersion: 4, flows: { extract: flow },
        evaluators: { cf: { type: 'routing', options: { operation: 'extraction', routing: { defaultRoute: 'primary',
            routes: { primary: { model: 'clairic-flash', config: { type: 'cloudflare-extraction' } } } } } } } }, { env });
    try {
        const report = await runner.run({ flow: 'extract', kind: 'request', request: { documents, fields } });
        assert.equal(report.status, 'completed');
        const { task } = await runner.store.get(report.taskId, runner.namespace);
        assert.equal(task.result.meta.routing.selectedRoute, 'primary');
        assert.equal(task.result.meta.resolvedModel, 'clairic-flash');
        assert.equal(calls.mock.callCount(), 1);
        assert.deepEqual(JSON.parse(calls.mock.calls[0].arguments[1].body).documents, documents);
    } finally { await runner.close(); }
});

test('preflight cannot classify work for a proxy or a provider decorated after registration', async () => {
    const provider = new CloudflareExtractionProvider({ accountId: 'fixture', apiKey: 'fixture', fetchImpl: assert.fail });
    const proxy = extractionEvaluator(new Proxy(provider, {}));
    const decorated = extractionEvaluator(provider);
    let calls = 0;
    Object.defineProperty(provider, 'extract', { get() {
        calls++;
        return async () => { throw new Error('Unconfirmed custom dispatch'); };
    } });
    const store = createSQLiteStore(':memory:');
    const options = { store, flows: { extract: flow } };
    const producer = createRunner({ ...options, evaluators: { cf: { operation: 'extraction', revision: '1', execute: assert.fail } } });
    try {
        for (const evaluator of [proxy, decorated]) {
            const worker = createRunner({ ...options, evaluators: { cf: evaluator } });
            try {
                const { taskId } = await producer.submit({ flow: 'extract', kind: 'request', request: invalidRequest });
                assert.equal((await worker.execute(taskId)).status, 'unknown');
            } finally { await worker.close(); }
        }
        assert.equal(calls, 2, 'The custom getter runs once per dispatch, after preflight');
    } finally { await producer.close(); await store.close(); }
});

test('custom and routed extraction adapters retain their own admission and dispatch semantics', async () => {
    let validations = 0; let executions = 0;
    class Custom extends CloudflareExtractionProvider {
        validate(value) { validations++; return value; }
        async extract() { executions++; throw new Error('Unconfirmed provider response'); }
    }
    const router = { inspect() { validations++; }, async extract() { executions++; throw new Error('Unconfirmed route response'); } };
    for (const evaluator of [extractionEvaluator(new Custom({ accountId: 'fixture', apiKey: 'fixture' })), routedExtractionEvaluator(router)]) {
        const runner = createRunner({ flows: { extract: flow }, evaluators: { cf: evaluator } });
        try {
            const report = await runner.run({ flow: 'extract', kind: 'request', request: invalidRequest });
            assert.equal(report.status, 'unknown');
        } finally { await runner.close(); }
    }
    assert.equal(validations, 2);
    assert.equal(executions, 2);
});
