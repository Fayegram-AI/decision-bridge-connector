import test from 'node:test';
import assert from 'node:assert/strict';
import { setTimeout as sleep } from 'node:timers/promises';
import { createRunner, createMemoryStore, ConnectorError } from '../src/index.mjs';
import { createSQLiteStore } from '../src/storage/sqlite.mjs';
import { createPostgresStore } from '../src/storage/postgres.mjs';
import { createMemoryRepository } from '../src/storage/memory.mjs';
import { createExecutionStore } from '../src/storage/store.mjs';
import { bounded } from '../src/util.mjs';

const stores = [['memory', options => createMemoryStore(options)],
    ['sqlite', options => createSQLiteStore(':memory:', options)],
    ...(process.env.DBC_POSTGRES_URL ? [['postgres', options => createPostgresStore({ connectionString: process.env.DBC_POSTGRES_URL, ...options })]] : [])];

async function archive(runner) {
    const task = await runner.run({ flow: 'a', kind: 'result', result: { original: true } });
    const frames = [];
    for await (const bytes of runner.exportTask(task.taskId)) frames.push(JSON.parse(new TextDecoder().decode(bytes)));
    return { taskId: task.taskId, frames };
}

async function open(runner, frames) {
    const session = await runner.openImport({ flow: 'a' });
    for (const frame of frames) await runner.appendImport(session.id, frame);
    return session;
}

for (const [name, factory] of stores) test(`${name}: completion requires the verified admission and its destination revision`, async () => {
    const store = await factory();
    const options = { store, namespace: `import-binding-${crypto.randomUUID()}`,
        validators: { v: { revision: '1', validate: value => value } } };
    const flow = { revision: '1', inputs: ['result'], validator: 'v' };
    const runner = createRunner({ ...options, flows: { a: flow } });
    const changed = createRunner({ ...options, flows: { a: { ...flow, revision: '2' } } });
    const missing = createRunner({ ...options, flows: { other: flow } });
    let session;
    try {
        const { taskId, frames } = await archive(runner);
        session = await runner.openImport({ flow: 'a' });
        const attachOriginal = () => store.completeImport(runner.namespace, session.id, taskId);
        await assert.rejects(attachOriginal(), { code: 'INVALID_TRANSFER' });
        for (const frame of frames) await runner.appendImport(session.id, frame);
        await assert.rejects(attachOriginal(), { code: 'INVALID_RECORD' });
        await assert.rejects(changed.finishImport(session.id), { code: 'REVISION_UNAVAILABLE' });
        const imported = await runner.finishImport(session.id);
        assert.notEqual(imported.taskId, taskId);
        for (const other of [changed, missing]) {
            await assert.rejects(other.finishImport(session.id), { code: 'REVISION_UNAVAILABLE' });
        }
        assert.equal((await runner.finishImport(session.id)).taskId, imported.taskId);
        assert.equal((await runner.list()).items.length, 2);
    } finally {
        if (session) await runner.closeImport(session.id);
        await runner.close(); await changed.close(); await missing.close(); await store.close();
    }
});

test('a verified import without an admission identity cannot resume or create a task', async () => {
    const raw = createMemoryRepository(); const store = createExecutionStore(raw);
    const runner = createRunner({ store, validators: { v: { revision: '1', validate: value => value } },
        flows: { a: { revision: '1', inputs: ['result'], validator: 'v' } } });
    let session;
    try {
        const original = await archive(runner);
        session = await open(runner, original.frames);
        await raw.transaction(async tx => {
            const owner = await tx.get('owners', session.id);
            assert(owner.verified && owner.rootId);
            delete owner.rootId;
            await tx.put('owners', owner);
        });
        await assert.rejects(runner.finishImport(session.id), { code: 'INVALID_RECORD' });
        assert.equal((await raw.transaction(tx => tx.get('owners', session.id))).rootId, undefined);
        assert.deepEqual((await runner.list()).items.map(item => item.taskId), [original.taskId]);
    } finally { if (session) await runner.closeImport(session.id); await runner.close(); await store.close(); }
});

for (const [name, factory] of stores) test(`${name}: live import sessions retain one execution across finish failures and retention`, async () => {
    const store = await factory({ retentionMs: 1, dedupeMs: 1 }); let fail = true;
    const runner = createRunner({ store: { ...store, async completeImport(...args) {
        if (fail) { fail = false; throw new ConnectorError('WRITE_FAULT', 'Synthetic interrupted import completion.'); }
        return store.completeImport(...args);
    } }, namespace: `import-retention-${crypto.randomUUID()}`,
    validators: { v: { revision: '1', validate: value => value } },
    flows: { a: { revision: '1', inputs: ['result'], validator: 'v' } } });
    let first; let second;
    try {
        const original = await archive(runner); const { frames } = original;
        first = await open(runner, frames); second = await open(runner, frames);
        await assert.rejects(runner.finishImport(first.id), { code: 'WRITE_FAULT' });
        const imported = (await runner.list()).items.find(task => task.taskId !== original.taskId); assert(imported);
        await runner.execute(imported.taskId); await sleep(10); await runner.maintain();
        assert(await runner.get(imported.taskId), 'An unfinished live import must pin its admitted execution.');
        assert.equal((await runner.finishImport(first.id)).taskId, imported.taskId);
        await runner.closeImport(first.id); await runner.maintain();
        assert(await runner.get(imported.taskId), 'Another matching session must retain the shared admission.');
        assert.equal((await runner.finishImport(second.id)).taskId, imported.taskId);
        await runner.maintain();
        assert.equal((await runner.finishImport(second.id)).taskId, imported.taskId,
            'A completed live session must keep its finish response available.');
        await runner.closeImport(second.id); await runner.maintain(); await runner.maintain();
        assert.equal(await runner.get(imported.taskId), null, 'Closing all matching sessions releases retention.');
    } finally {
        if (first) await runner.closeImport(first.id);
        if (second) await runner.closeImport(second.id);
        await runner.close(); await store.close();
    }
});

for (const [name, factory] of stores) for (const disposition of ['closes', 'expires'])
test(`${name}: stale import validation cannot recreate work after its session ${disposition}`, async t => {
    const store = await factory({ retentionMs: 1, dedupeMs: 1 });
    const entered = Promise.withResolvers(); const release = Promise.withResolvers(); let gate = false;
    const runner = createRunner({ store, namespace: `import-stale-${crypto.randomUUID()}`,
        validators: { v: { revision: '1', async validate(value) {
            if (gate) { gate = false; entered.resolve(); await release.promise; }
            return value;
        } } }, flows: { a: { revision: '1', inputs: ['result'], validator: 'v' } } });
    let session; let pending;
    try {
        session = await open(runner, (await archive(runner)).frames); gate = true;
        pending = runner.finishImport(session.id); pending.catch(() => {});
        await bounded(() => entered.promise, { timeoutMs: 5000 });
        const winner = await runner.finishImport(session.id); await runner.execute(winner.taskId);
        if (disposition === 'closes') await runner.closeImport(session.id);
        else {
            const timestamp = Date.now() + 2 * store.limits.transferIdleMs;
            t.mock.method(Date, 'now', () => timestamp);
        }
        await sleep(10); await runner.maintain();
        assert.equal((await runner.list()).items.length, 0);
        release.resolve(); await assert.rejects(pending, { code: 'ADMISSION_OWNER_SETTLED' });
        assert.equal((await runner.list()).items.length, 0, 'A stale finish cannot insert another task.');
    } finally {
        release.resolve(); await pending?.catch(() => {});
        if (session) await runner.closeImport(session.id);
        await runner.close(); await store.close();
    }
});
