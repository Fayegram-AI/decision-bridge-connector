import test from 'node:test';
import assert from 'node:assert/strict';
import { createMemoryStore, createRunner, consumeSource, createIterableSource, createDurableAggregator } from '../src/index.mjs';
import { createHost, createHttpHandler, invoke } from '../src/node/index.mjs';
import { createMcpServer } from '../src/integrations/mcp-entry.mjs';
import { attachLiveController, createLiveSource } from '../src/integrations/live.mjs';
import { checkStore } from '../src/testing.mjs';
import { createMemoryRepository } from '../src/storage/memory.mjs';
import { createExecutionStore } from '../src/storage/store.mjs';

const settings = { validators: { v: { revision: '1', validate: value => value } },
    flows: { a: { revision: '1', inputs: ['result'], validator: 'v' } } };
const input = { flow: 'a', kind: 'result', result: 42 };
const unsupported = { code: 'UNSUPPORTED_SCHEMA' };
const withoutSchema = ({ schemaVersion, ...record }) => record;
const header = { type: 'header', seq: 0, kind: 'execution-export', schemaVersion: '4' };

test('outgoing capabilities must authorize the direction, placement and retry policy', async () => {
    const sink = { name: 'sink', revision: '1', send() { assert.fail('Unexpected delivery'); } };
    const capabilities = { direction: 'outgoing', runtime: 'node', acknowledgement: 'accepted' };
    for (const [flags, retry] of [[{ idempotent: 'false' }, { ambiguous: 'retry' }], [{ local: 'true' }],
        [{ direction: 'incoming' }], [{ runtime: 'unknown' }], [{ ordered: 1 }]]) {
        const connector = { ...sink, capabilities: { ...capabilities, ...flags } };
        const runner = createRunner({ ...settings, connectors: { sink: connector }, flows: { a: { ...settings.flows.a,
            connections: [{ id: 'out', connector: 'sink', when: 'always', payload: 'raw-result', ...(retry && { retry }) }] } } });
        try { await assert.rejects(runner.ready, { code: 'CONFIGURATION_ERROR' }); }
        finally { await runner.close(); }
    }
});

test('invalid lineage cannot authorize a more permissive destination or a misleading report', async () => {
    const store = createMemoryStore();
    let change;
    const runner = createRunner({ ...settings, store: { ...store, async get(...args) {
        const record = await store.get(...args);
        if (!change) return record;
        const lineage = { ...record.task.lineage };
        change(lineage);
        return { ...record, task: { ...record.task, lineage } };
    } }, flows: { a: { ...settings.flows.a, maxDepth: 1, maxExecutions: 1 }, wide: settings.flows.a } });
    try {
        const { taskId } = await runner.submit(input);
        for (const field of ['maxDepth', 'maxExecutions', 'depth', 'rootId', 'parentId', 'path']) {
            change = lineage => { delete lineage[field]; };
            await assert.rejects(runner.redeliver(taskId, { flow: 'wide' }), { code: 'INVALID_RECORD' });
            await assert.rejects(runner.get(taskId), { code: 'INVALID_RECORD' });
        }
        for (const patch of [{ maxDepth: 5, maxExecutions: 5 }, { path: ['extra'] }, { path: {} }]) {
            change = lineage => Object.assign(lineage, patch);
            await assert.rejects(runner.redeliver(taskId, { flow: 'wide' }), { code: 'INVALID_RECORD' });
        }
        assert.equal((await store.list(runner.namespace)).items.length, 1);
    } finally { await runner.close(); await store.close(); }
});

test('a worker commit cannot replace the admission root or expand its limits', async () => {
    const runner = createRunner(settings);
    try {
        const { taskId } = await runner.submit(input);
        const { task, job } = await runner.store.claim(runner.namespace, 'evaluation', { taskId, worker: 'worker' });
        for (const patch of [{ id: 'other' }, { rootId: 'other' }, { lineage: { ...task.lineage, maxExecutions: 1000 } }, { plan: task.plan }]) {
            await assert.rejects(runner.store.commit(job, { task: patch }), { code: 'INVALID_RECORD' });
        }
        const update = { plannedAt: Date.now() };
        const writing = runner.store.commit(job, { task: update, job: { state: 'pending', token: null, leaseUntil: null } });
        await Promise.resolve();
        update.lineage = { ...task.lineage, maxExecutions: 1000 };
        await writing;
        const saved = await runner.store.get(taskId, runner.namespace);
        assert.equal(saved.task.plannedAt, update.plannedAt);
        assert.deepEqual(saved.task.lineage, task.lineage);
    } finally { await runner.close(); }
});

test('store capabilities require boolean guarantees before admission', async () => {
    const store = createMemoryStore();
    try {
        for (const name of ['dataParts', 'snapshots', 'fencing', 'atomicDeduplication', 'distributed', 'durable']) {
            const capabilities = { ...store.capabilities, [name]: 'false' };
            assert.throws(() => createRunner({ ...settings, store: { ...store, capabilities } }),
                { code: 'CONFIGURATION_ERROR' }, name);
        }
    } finally { await store.close(); }
});

test('durable acknowledgements require an explicit store guarantee', async () => {
    const store = createMemoryStore(); const capabilities = { ...store.capabilities };
    const runner = createRunner({ ...settings, store: { ...store, capabilities } });
    let called = false;
    try {
        const { taskId } = await runner.submit(input);
        const borrowed = { ...runner, capabilities: { ...capabilities, durable: true } };
        assert.throws(() => createHttpHandler({ runner: borrowed, flow: 'a', reply: 'admitted' }),
            { code: 'CONFIGURATION_ERROR' });
        capabilities.durable = 'false';
        await assert.rejects(runner.acknowledge(taskId, () => { called = true; }), { code: 'CONFIGURATION_ERROR' });
        assert.equal(called, false);
    } finally { await runner.close(); await store.close(); }
});

test('report projection requires bounded diagnostic counts from a custom store', async () => {
    const store = createMemoryStore();
    let errors;
    const runner = createRunner({ ...settings, store: { ...store, async get(...args) {
        const record = await store.get(...args);
        return errors ? { ...record, task: { ...record.task, errors } } : record;
    } } });
    try {
        const { taskId } = await runner.submit(input);
        for (const invalid of [[], { stats: { count: 0, evaluation: 1, requiredOther: 0 } }]) {
            errors = invalid;
            await assert.rejects(runner.get(taskId), { code: 'INVALID_RECORD' });
        }
        errors = { stats: { count: 1, evaluation: 1, requiredOther: 1 } };
        assert.equal((await runner.get(taskId)).status, 'failed');
    } finally { await runner.close(); await store.close(); }
});

test('borrowed runners must use the current schema before any source, host or transport starts', async () => {
    const current = createRunner(settings);
    let effects = 0;
    const runner = { ...current, capabilities: withoutSchema(current.capabilities), recover() { effects++; } };
    const source = createIterableSource((function* () { effects++; yield { input }; })(), { name: 'events' });
    const live = createLiveSource({ flow: 'a', sessionId: 'session', connect() { effects++; } });
    try {
        await assert.rejects(createHost({ runner, role: 'worker' }), unsupported);
        await assert.rejects(invoke(runner, 'submit', { input }), unsupported);
        assert.throws(() => createHttpHandler({ runner, flow: 'a', reply: 'complete' }), unsupported);
        await assert.rejects(createMcpServer({ runner, flows: ['a'] }), unsupported);
        await assert.rejects(consumeSource(runner, source), unsupported);
        assert.throws(() => createDurableAggregator({ runner, rule: { id: 'one', revision: '1', flow: 'a',
            sources: ['s'], windowMs: 1000 } }), unsupported);
        assert.throws(() => attachLiveController({ runner, flow: 'a', controller: {} }), unsupported);
        await assert.rejects(live.start({ runner }), unsupported);
        await assert.rejects(invoke({ ...current, store: undefined }, 'inspect', {}), unsupported);
        const store = { ...current.store, capabilities: withoutSchema(current.capabilities) };
        await assert.rejects(invoke({ ...current, store }, 'inspect', {}), unsupported);
        assert.equal(effects, 0);
        assert.deepEqual((await current.list()).items, []);
    } finally { await live.close(); await source.close(); await current.close(); }
});

test('a task without a schema cannot trigger writes or callbacks through a custom store', async () => {
    const store = createMemoryStore();
    let effects = 0;
    let incompatible = false;
    const effect = () => { effects++; };
    const runner = createRunner({ ...settings, store: { ...store, capabilities: { ...store.capabilities, durable: true },
        async get(...args) {
            const saved = await store.get(...args);
            return incompatible ? { ...saved, task: withoutSchema(saved.task) } : saved;
        },
        recordAcknowledgement: effect, recordReply: effect, mutateJob: effect, cancel: effect,
    } });
    try {
        const { taskId } = await runner.submit(input);
        incompatible = true;
        const deliveryId = `${taskId}:delivery:out`;
        await assert.rejects(runner.acknowledge(taskId, effect), unsupported);
        await assert.rejects(runner.reply(taskId, effect), unsupported);
        await assert.rejects(runner.cancel(taskId), unsupported);
        await assert.rejects(runner.retryDelivery(deliveryId), unsupported);
        await assert.rejects(runner.resolveDelivery(deliveryId, { status: 'failed' }), unsupported);
        await assert.rejects(runner.recordCompletion(deliveryId, { status: 'completed' }), unsupported);
        assert.equal(effects, 0);
        assert.equal((await store.get(taskId, runner.namespace)).task.state, 'active');
    } finally { await runner.close(); await store.close(); }
});

test('persisted tasks and resumable leases require a schema', async () => {
    const raw = createMemoryRepository();
    const store = createExecutionStore(raw);
    const runner = createRunner({ ...settings, store });
    const { namespace } = runner;
    try {
        const { taskId } = await runner.submit(input);
        const snapshot = await runner.openSnapshot(taskId);
        const lease = await runner.openImport({ flow: 'a' });
        try {
            await raw.transaction(async tx => {
                for (const [table, id] of [['tasks', taskId], ['owners', snapshot.id], ['owners', lease.id]]) {
                    await tx.put(table, withoutSchema(await tx.get(table, id)));
                }
            });
            await assert.rejects(store.get(taskId, namespace), unsupported);
            await assert.rejects(store.list(namespace), unsupported);
            await assert.rejects(store.cancel(namespace, taskId), unsupported);
            await assert.rejects(runner.describeSnapshot(snapshot.id), unsupported);
            await assert.rejects(runner.describeImport(lease.id), unsupported);
            assert.equal((await raw.transaction(tx => tx.get('tasks', taskId))).state, 'active');
        } finally { await runner.closeSnapshot(snapshot.id); await runner.closeImport(lease.id); }
    } finally { await runner.close(); await store.close(); }
});

test('incompatible snapshot and import leases are released before any data is consumed', async () => {
    const store = createMemoryStore({ maxTransfers: 1 });
    const runner = createRunner({ ...settings, store: { ...store,
        async openSnapshot(...args) { return withoutSchema(await store.openSnapshot(...args)); },
        async openPreview(...args) { return withoutSchema(await store.openPreview(...args)); },
        async openImport(...args) { return withoutSchema(await store.openImport(...args)); },
    } });
    try {
        const { taskId } = await runner.run(input);
        await assert.rejects(runner.openSnapshot(taskId), unsupported);
        await assert.rejects(runner.get(taskId, { includeData: true }), unsupported);
        await assert.rejects(runner.preview(input), unsupported);
        await assert.rejects(runner.exportTask(taskId).next(), unsupported);
        await assert.rejects(runner.openImport({ flow: 'a' }), unsupported);
        await assert.rejects(runner.importTask([], { flow: 'a' }), unsupported);
        const lease = await store.openSnapshot(runner.namespace, taskId);
        await store.closeSnapshot(runner.namespace, lease.id);
    } finally { await runner.close(); await store.close(); }
});

test('resuming a transfer checks the saved lease and verified task before using a custom store', async () => {
    const store = createMemoryStore();
    let incompatible = true;
    const runner = createRunner({ ...settings, store: { ...store,
        async describeSnapshot(...args) { return withoutSchema(await store.describeSnapshot(...args)); },
        async describeImport(...args) {
            const lease = await store.describeImport(...args);
            return incompatible ? withoutSchema(lease) : lease;
        },
        async importedTask() { return { taskId: 'incomplete' }; },
    } });
    try {
        const { taskId } = await runner.run(input);
        const snapshot = await runner.openSnapshot(taskId);
        const lease = await runner.openImport({ flow: 'a' });
        try {
            await assert.rejects(runner.listSnapshot(snapshot.id), unsupported);
            await assert.rejects(runner.readExportFrames(snapshot.id), unsupported);
            await assert.rejects(runner.appendImport(lease.id, { ...header, schemaVersion: 4 }), unsupported);
            await assert.rejects(runner.finishImport(lease.id), unsupported);
            incompatible = false;
            await assert.rejects(runner.finishImport(lease.id), unsupported);
        } finally { await runner.closeSnapshot(snapshot.id); await runner.closeImport(lease.id); }
    } finally { await runner.close(); await store.close(); }
});

test('store conformance checks the snapshot and import on a single transfer slot', async () => {
    const store = createMemoryStore({ maxTransfers: 1 });
    try {
        await assert.rejects(checkStore({ ...store, async importedTask(...args) {
            return withoutSchema(await store.importedTask(...args));
        } }), unsupported);
        await assert.rejects(checkStore({ ...store, async describeSnapshot(...args) {
            return withoutSchema(await store.describeSnapshot(...args));
        } }), unsupported);
        // A conforming store can require a well-formed task and frame on every call.
        const result = await checkStore({ ...store,
            admit(task, ...args) {
                assert.equal(task.schemaVersion, 4);
                return store.admit(task, ...args);
            },
            appendImport(namespace, id, frame) {
                if (frame.type === 'header') assert.equal(frame.schemaVersion, 4);
                return store.appendImport(namespace, id, frame);
            },
        });
        assert.equal(result.passed, true);
    } finally { await store.close(); }
});

test('stream and session headers are validated even when a store advertises the current schema', async () => {
    const store = createMemoryStore();
    let appends = 0;
    const adapter = { ...store, async appendImport(...args) {
        appends++;
        return store.appendImport(...args);
    } };
    const runner = createRunner({ ...settings, store: { ...adapter,
        async readExportFrames() { return { frames: [header], next: null }; },
    } });
    try {
        const { taskId } = await runner.run(input);
        const snapshot = await runner.openSnapshot(taskId);
        const lease = await runner.openImport({ flow: 'a' });
        try {
            await assert.rejects(runner.readExportFrames(snapshot.id), unsupported);
            await assert.rejects(runner.exportTask(taskId).next(), unsupported);
            await assert.rejects(runner.appendImport(lease.id, header), unsupported);
            await assert.rejects(runner.importTask([Buffer.from(JSON.stringify(header) + '\n')], { flow: 'a' }), unsupported);
            assert.equal(appends, 0);
        } finally { await runner.closeSnapshot(snapshot.id); await runner.closeImport(lease.id); }
    } finally { await runner.close(); await store.close(); }
});
