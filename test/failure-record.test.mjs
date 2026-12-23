import test from 'node:test';
import { rootTask } from './helpers/root-task.mjs';
import assert from 'node:assert/strict';
import { createRunner, createCallbackConnector, createMemoryStore } from '../src/index.mjs';
import { createMemoryRepository } from '../src/storage/memory.mjs';
import { createExecutionStore } from '../src/storage/store.mjs';

test('reports and reconciliation require indexed task diagnostics', async () => {
    const raw = createMemoryRepository(); const store = createExecutionStore(raw);
    const runner = createRunner({ store, evaluators: { e: { revision: '1', execute: value => value } },
        flows: { a: { revision: '1', inputs: ['request'], evaluator: 'e' } } });
    const { namespace } = runner;
    try {
        const { taskId } = await runner.submit({ flow: 'a', kind: 'request', request: { state: 'demo' } });
        const claim = await store.claim(namespace, 'evaluation', { taskId, worker: 'setup' });
        await store.commit(claim.job, { job: { state: 'unknown', stage: 'failed', token: null, leaseUntil: null } });
        const errors = [{ stage: 'evaluation', code: 'TIMEOUT', message: 'No response.' }];
        await raw.transaction(async tx => tx.put('tasks', { ...await tx.get('tasks', taskId), errors }));
        await assert.rejects(store.resolveEvaluation(namespace, taskId, { status: 'failed', reason: 'Confirmed' }),
            { code: 'INVALID_RECORD' });
        await assert.rejects(runner.get(taskId), { code: 'INVALID_RECORD' });
        assert.deepEqual((await raw.transaction(tx => tx.get('tasks', taskId))).errors, errors);
        assert.equal((await store.getJob(namespace, claim.job.id)).state, 'unknown');
    } finally { await runner.close(); await store.close(); }
});

test('committing a task cannot convert inline diagnostic history to an index', async () => {
    const raw = createMemoryRepository(); const store = createExecutionStore(raw);
    const runner = createRunner({ store, validators: { v: { revision: '1', validate: value => value } },
        flows: { a: { revision: '1', inputs: ['result'], validator: 'v' } } });
    try {
        const { taskId } = await runner.submit({ flow: 'a', kind: 'result', result: 1 });
        const claim = await store.claim(runner.namespace, 'evaluation', { taskId, worker: 'check' });
        const errors = [{ code: 'REJECTED', stage: 'delivery', message: 'Rejected.' }];
        await raw.transaction(async tx => tx.put('tasks', { ...await tx.get('tasks', taskId), errors }));
        await assert.rejects(store.commit(claim.job, { task: { errors: [] } }), { code: 'INVALID_RECORD' });
        assert.deepEqual((await raw.transaction(tx => tx.get('tasks', taskId))).errors, errors);
    } finally { await runner.close(); await store.close(); }
});

test('claiming a notification cannot invent a missing delivery window', async () => {
    const store = createExecutionStore(createMemoryRepository());
    const task = { ...rootTask('t', { concurrency: 1, deliveryTtlMs: 60000 }), namespace: 'default', flow: 'a', state: 'active' };
    const job = { id: 'notice', namespace: task.namespace, taskId: task.id, flow: task.flow, kind: 'delivery',
        state: 'pending', required: 1, priority: 0, runAt: 0, attempts: [], plan: { when: 'failure' } };
    try {
        await store.admit(task, [job], null);
        await assert.rejects(store.claim(task.namespace, 'delivery', { taskId: task.id, worker: 'check' }), { code: 'INVALID_RECORD' });
        const [stored] = (await store.get(task.id, task.namespace)).jobs;
        assert.equal(stored.eligibleAt, undefined);
        assert.equal(stored.expiresAt, undefined);
        assert.equal(stored.state, 'pending');
    } finally { await store.close(); }
});

function notificationRunner(store, notices, onEvent) {
    return createRunner({ store, onEvent, validators: { v: { revision: '1', validate: value => value } }, connectors: {
        sink: createCallbackConnector(value => { notices.push(value); return { status: 'acknowledged' }; }) },
    flows: { a: { revision: '1', inputs: ['result'], validator: 'v', connections: [
        { id: 'out', connector: 'sink', when: 'always', payload: 'raw-result' },
        { id: 'notice', connector: 'sink', when: 'failure', payload: 'failure' },
    ] } } });
}

async function failedDelivery(runner) {
    const { taskId } = await runner.submit({ flow: 'a', kind: 'result', result: 1 });
    const claim = await runner.store.claim(runner.namespace, 'evaluation', { taskId, worker: 'setup' });
    await runner.store.commit(claim.job, { task: { plannedAt: Date.now() }, job: { state: 'acknowledged' }, jobs: [
        { id: `${taskId}:delivery:out`, state: 'failed', error: { code: 'REJECTED', message: 'Rejected.', stage: 'delivery' } },
        { id: `${taskId}:delivery:notice`, state: 'skipped' },
    ] });
    return taskId;
}

test('failure planning releases the claim if the refreshed task has no schema', async () => {
    const store = createMemoryStore(); const notices = []; const events = [];
    const runner = notificationRunner({ ...store, async get(id, namespace, options) {
        const record = await store.get(id, namespace, options);
        if (options?.jobData !== false) return record;
        const { schemaVersion, ...task } = record.task;
        return { ...record, task };
    } }, notices, event => events.push(event));
    try {
        const taskId = await failedDelivery(runner);
        await runner.tick({ taskId });
        await runner.close();
        assert.equal(events.find(event => event.type === 'worker.error')?.error.code, 'UNSUPPORTED_SCHEMA');
        assert.equal((await store.getJob(runner.namespace, `${taskId}:failure`)).state, 'pending');
        assert.equal((await store.getJob(runner.namespace, `${taskId}:delivery:notice`)).state, 'skipped');
        assert.deepEqual(notices, []);
    } finally { await runner.close(); await store.close(); }
});

test('retrying failure planning sends the task diagnostics exactly once', async () => {
    const store = createMemoryStore(); const notices = [];
    const runner = notificationRunner(store, notices);
    try {
        const taskId = await failedDelivery(runner);
        // A worker can return the planning job to the queue after an interruption.
        const planning = await store.claim(runner.namespace, 'failure', { taskId, worker: 'first' });
        await store.commit(planning.job, { job: { state: 'pending', token: null, leaseUntil: null,
            error: { code: 'INTERRUPTED', message: 'Planning interrupted.', stage: 'planning' } } });
        const before = (await store.get(taskId, runner.namespace)).task.errors;
        assert.deepEqual(before.map(error => error.code), ['REJECTED']);
        const report = await runner.execute(taskId, { waitFor: 'settled', waitMs: 3000 });
        assert.equal(report.settled, true);
        assert.deepEqual(notices, [{ taskId, errors: before }]);
        assert.deepEqual((await store.get(taskId, runner.namespace)).task.errors, before);
    } finally { await runner.close(); await store.close(); }
});
