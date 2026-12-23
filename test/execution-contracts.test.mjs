import test from 'node:test';
import assert from 'node:assert/strict';
import { createMemoryStore, createRunner, createCallbackConnector, ConnectorError, transform } from '../src/index.mjs';
import { createSQLiteStore } from '../src/storage/sqlite.mjs';
import { createPostgresStore } from '../src/storage/postgres.mjs';
import { bounded, delay } from '../src/util.mjs';
import { rootTask } from './helpers/root-task.mjs';

const input = { flow: 'a', kind: 'result', result: 1 };
const validator = { revision: '1', validate: value => value };
const flow = { revision: '1', inputs: ['result'], validator: 'v' };
const connection = { id: 'out', connector: 'sink', when: 'always', payload: 'raw-result' };
const stores = [['memory', createMemoryStore], ['sqlite', settings => createSQLiteStore(':memory:', settings)],
    ...(process.env.DBC_POSTGRES_URL ? [['postgres', settings => createPostgresStore({
        connectionString: process.env.DBC_POSTGRES_URL, ...settings })]] : [])];

for (const [name, createStore] of stores) {
    test(`${name} retirement during validation cannot renew an exhausted lineage`, async () => {
        const store = await createStore({ retentionMs: 10 }); let retire = false;
        const runner = createRunner({ store, namespace: crypto.randomUUID(), flows: { a: { ...flow, maxExecutions: 2 } },
            validators: { v: { revision: '1', async validate(value) {
                if (retire) await runner.maintain();
                return value;
            } } } });
        try {
            const root = await runner.run(input);
            const child = await runner.redeliver(root.taskId, { flow: 'a' });
            await runner.execute(child.taskId);
            await assert.rejects(runner.redeliver(root.taskId, { flow: 'a' }), { code: 'RESOURCE_LIMIT' });
            await delay(25); retire = true;
            await assert.rejects(runner.redeliver(root.taskId, { flow: 'a' }), { code: 'EXECUTION_RETIRED' });
            assert.deepEqual((await runner.list()).items, []);
        } finally { await runner.close(); await store.close(); }
    });

    test(`${name} ordered successors control whether an earlier failure blocks dispatch`, async () => {
        const store = await createStore({ retentionMs: 10 }); let sends = 0;
        const ordered = onFailure => ({ ...flow, connections: [{ ...connection, ordering: { key: 'shared', onFailure } }] });
        const runner = createRunner({ store, namespace: crypto.randomUUID(), validators: { v: validator },
            flows: { a: ordered('continue'), b: ordered('block') }, connectors: { sink: createCallbackConnector(() => {
                sends++; throw new ConnectorError('REJECTED', 'Rejected.', { ambiguous: false, retryable: false });
            }) } });
        try {
            const first = await runner.run(input);
            assert.equal(first.status, 'partial');
            const second = await runner.submit({ ...input, flow: 'b' });
            await delay(25); await runner.maintain();
            assert.ok(await store.get(first.taskId, runner.namespace));
            await runner.tick({ taskId: second.taskId });
            await bounded(async signal => {
                while (!(await runner.get(second.taskId)).deliveryCounts.pending) await delay(5, signal);
            }, { timeoutMs: 5000 });
            assert.equal(await runner.tick({ taskId: second.taskId }), 0);
            assert.equal(sends, 1);
            await runner.cancel(second.taskId);
            // Either task can sort first. Let both expire and allow the cursor to wrap.
            await delay(25); await runner.maintain(); await runner.maintain();
            assert.ok(!await store.get(first.taskId, runner.namespace));
            assert.ok(!await store.get(second.taskId, runner.namespace));
        } finally { await runner.close(); await store.close(); }
    });
}

test('a tick skips repeated empty scans while still filling available delivery slots', async () => {
    const backing = createMemoryStore(); let scans = 0; let started = 0;
    const release = Promise.withResolvers();
    const store = { ...backing, claim(namespace, kind, query) {
        if (kind === 'delivery') scans++;
        return backing.claim(namespace, kind, query);
    } };
    const connections = Array.from({ length: 8 }, (_, i) => ({ ...connection, id: 'out-' + i }));
    const runner = createRunner({ store, validators: { v: validator }, flows: { a: { ...flow, connections } },
        connectors: { sink: createCallbackConnector(async () => {
            started++; await release.promise; return { status: 'acknowledged' };
        }) } });
    try {
        await runner.tick(); assert.equal(scans, 1);
        const { taskId } = await runner.submit(input);
        const deadline = Date.now() + 5000;
        while (started < 4 && Date.now() < deadline) { await runner.tick({ taskId }); await delay(5); }
        assert.equal(started, 4);
        scans = 0; await runner.tick({ taskId }); assert.equal(scans, 1);
        release.resolve();
        assert.equal((await runner.execute(taskId)).deliveryCounts.acknowledged, 8);
    } finally { release.resolve(); await runner.close(); await backing.close(); }
});

test('recovered evaluation must run normal policies after failure notification', async () => {
    let calls = 0; let notices = 0;
    const runner = createRunner({ evaluators: { e: { revision: '1', execute() { throw Error('Uncertain'); }, validateSaved: value => value } },
        policies: { p: { revision: '1', execute() { calls++; throw Error('Invalid result'); } } },
        connectors: { sink: createCallbackConnector(() => { notices++; return { status: 'acknowledged' }; }) },
        flows: { a: { revision: '1', inputs: ['request'], evaluator: 'e', policies: { test: { type: 'module', name: 'p' } },
            connections: [{ ...connection, when: 'failure', payload: 'failure' }] } } });
    try {
        const first = await runner.run({ flow: 'a', kind: 'request', request: {} });
        assert.equal(first.status, 'unknown'); assert.equal(notices, 1);
        const recovered = await runner.resolveEvaluation(first.taskId, { status: 'succeeded', result: {}, reason: 'Verified' });
        assert.equal(recovered.status, 'running'); assert.equal(recovered.requiredSettled, false);
        assert.equal((await runner.execute(first.taskId)).status, 'partial');
        assert.equal(calls, 1); assert.equal(notices, 1);
    } finally { await runner.close(); }
});

test('submission and redelivery bind the requested flow before returning control', async () => {
    const runner = createRunner({ validators: { v: validator }, flows: { a: flow, b: flow } });
    try {
        const mutable = { ...input }; const first = runner.run(mutable); mutable.flow = 'b';
        const original = await first; assert.equal(original.flow, 'a');
        const target = { flow: 'b' }; const pending = runner.redeliver(original.taskId, target); delete target.flow;
        assert.equal((await pending).flow, 'b');
    } finally { await runner.close(); }
});

test('evaluator failure codes do not control the storage lease', async () => {
    const runner = createRunner({ evaluators: { e: { revision: '1', execute() {
        throw new ConnectorError('STALE_LEASE', 'Rejected.', { ambiguous: false });
    } } }, flows: { a: { revision: '1', inputs: ['request'], evaluator: 'e' } } });
    try {
        const report = await runner.run({ flow: 'a', kind: 'request', request: 1 }, { waitMs: 1000 });
        assert.equal(report.status, 'failed'); assert.equal(report.settled, true);
    } finally { await runner.close(); }
});

test('cancellation closes the active attempt independently of a later operator decision', async () => {
    const runner = createRunner({ validators: { v: validator }, flows: { a: { ...flow, connections: [connection] } },
        connectors: { sink: createCallbackConnector(async (_, context) => {
            await runner.cancel(context.taskId); return { status: 'acknowledged' };
        }) } });
    try {
        const task = await runner.run(input);
        const id = task.taskId + ':delivery:out';
        await runner.resolveDelivery(id, { status: 'acknowledged' });
        const job = await runner.store.getJob(runner.namespace, id);
        assert.equal(job.attempts[0].status, 'unknown');
        assert.ok(job.attempts[0].finishedAt >= job.attempts[0].startedAt);
        assert.equal(job.token, null); assert.equal(job.leaseUntil, null);
    } finally { await runner.close(); }
});

test('module calls preserve explicit null options and use the registrations selected at startup', async () => {
    const step = { type: 'module', name: 'second', options: null };
    const second = { revision: '1', execute: (_value, options) => options };
    const modules = { first: { revision: '1', execute(value) {
        modules.second = { revision: '2', execute: () => 'replacement' };
        return value;
    } }, second };
    await assert.rejects(transform(1, [step], Object.create({ second })), { code: 'CONFIGURATION_ERROR' });
    assert.equal(await transform(1, [{ type: 'module', name: 'first' }, step], modules), null);

    let received;
    const runner = createRunner({ validators: { v: validator }, policies: { p: { revision: '1', execute(_result, options) {
        received = options; return { status: 'accepted', policyRevision: '1', reasons: [] };
    } } }, flows: { a: { ...flow, policies: { test: { type: 'module', name: 'p', options: null } } } } });
    try {
        assert.equal((await runner.run(input)).status, 'completed');
        assert.equal(received, null);
    } finally { await runner.close(); }
});

test('invalid policy decisions cannot route a delivery', async () => {
    let sends = 0;
    const runner = createRunner({ validators: { v: validator }, connectors: { sink: createCallbackConnector(() => {
        sends++; return { status: 'acknowledged' };
    }) }, policies: { p: { revision: '1', execute: result => result } }, flows: { a: { ...flow,
        policies: { test: { type: 'module', name: 'p' } }, connections: [{ ...connection, policy: 'test',
            when: 'decision.accepted', payload: 'final-decision' }] } } });
    try {
        for (const result of [{ status: 'accepted' }, { status: 'accepted', reasons: 'ok', policyRevision: '1' },
            { status: 'review', reasons: [], policyRevision: '1', outcome: false }]) {
            const report = await runner.run({ ...input, result });
            assert.equal(report.status, 'partial'); assert.equal(report.policyCounts.failed, 1);
        }
        assert.equal(sends, 0);
    } finally { await runner.close(); }
});

for (const [name, createStore] of stores) {
    test(`${name} worker commits preserve the leased job and delivery identities`, async () => {
        const store = await createStore({});
        const namespace = crypto.randomUUID();
        const runner = createRunner({ store, namespace, validators: { v: validator },
            flows: { a: { ...flow, connections: [connection] } },
            connectors: { sink: createCallbackConnector(() => ({ status: 'acknowledged' })) } });
        try {
            const { taskId } = await runner.submit(input);
            const other = await runner.submit(input);
            const { job } = await store.claim(namespace, 'evaluation', { taskId, worker: 'one' });
            const delivery = `${taskId}:delivery:out`;
            const target = `${other.taskId}:evaluation`;
            const before = await store.get(other.taskId, namespace);
            const id = crypto.randomUUID();
            const task = { ...rootTask(id), namespace, flow: 'a', state: 'active' };
            const misplaced = { ...job, id: `${id}:evaluation`, revision: task.plan.runtimeRevision };
            await assert.rejects(store.admit(task, [misplaced], null), { code: 'INVALID_RECORD' });
            assert.equal(await store.get(id, namespace), null);
            await assert.rejects(store.commit({ ...job, taskId: other.taskId }, {}), { code: 'STALE_LEASE' });
            for (const update of [
                { job: { id: target, state: 'acknowledged' } },
                { job: { taskId: other.taskId } }, { task: { namespace: 'elsewhere' } },
                { task: { admissionKey: 'replacement' } },
                { jobs: [{ id: delivery, taskId: other.taskId }] },
                { jobs: [{ id: delivery, plan: {} }] },
                { jobs: [{ id: `${other.taskId}:delivery:out`, state: 'skipped' }] },
            ]) await assert.rejects(store.commit(job, update), { code: 'INVALID_RECORD' });
            assert.equal(await store.releaseClaim(job), true);

            const next = await store.claim(namespace, 'evaluation', { taskId, worker: 'two' });
            const update = { job: { state: 'acknowledged' }, jobs: [{ id: delivery, state: 'skipped' }] };
            const writing = store.commit(next.job, update);
            await Promise.resolve();
            update.job.id = target;
            update.jobs[0].taskId = other.taskId;
            await writing;
            assert.equal((await store.getJob(namespace, job.id)).state, 'acknowledged');
            assert.equal((await store.getJob(namespace, delivery)).taskId, taskId);
            assert.deepEqual(await store.get(other.taskId, namespace), before);
        } finally { await runner.close(); await store.close(); }
    });
}
