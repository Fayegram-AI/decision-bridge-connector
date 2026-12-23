import test from 'node:test';
import assert from 'node:assert/strict';
import { consumeSource, createIterableSource, createMemoryStore, createRunner, createCallbackConnector } from '../src/index.mjs';
import { checkConnector } from '../src/testing.mjs';
import { invoke } from '../src/node/http-service.mjs';

const options = { validators: { v: { revision: '1', validate: value => value } },
    flows: { a: { revision: '1', inputs: ['result'], validator: 'v' } } };
const input = { flow: 'a', kind: 'result', result: 1 };
const source = acknowledge => createIterableSource([{ input, acknowledge }], { name: 'inbound' });
const deep = Array.from({ length: 100 }).reduce(value => [value], 1);

test('HTTP and MCP dispatch require an execution report for each write', async () => {
    const runner = createRunner(options);
    try {
        for (const action of ['submit', 'run']) {
            const custom = { ...runner, [action]: () => ({ status: 'completed' }) };
            await assert.rejects(invoke(custom, action, { input }), { code: 'INVALID_RESPONSE' });
            assert.equal((await invoke(runner, action, { input })).flow, input.flow);
        }
    } finally { await runner.close(); }
});

test('admission and execution require matching reports before source acknowledgement', async () => {
    const backing = createMemoryStore(); let calls = 0;
    const runner = createRunner({ ...options, store: { ...backing, capabilities: { ...backing.capabilities, durable: true } } });
    try {
        const completed = await runner.run(input);
        for (const [phase, change] of [['submit', { flow: 'other' }], ['submit', { status: 'unrecognized' }],
            ['execute', { taskId: 'other' }], ['execute', { evaluation: { ...completed.evaluation, hasResult: false } }],
            ['execute', { requiredSettled: false }], ['execute', { deliveryCounts: { acknowledged: -1 } }]]) {
            const outcomes = [];
            const custom = { ...runner, submit: () => completed, [phase]: () => ({ ...completed, ...change }) };
            const summary = await consumeSource(custom, source(() => { calls++; }), {
                acknowledge: phase === 'submit' ? 'admitted' : 'completed', onOutcome: item => { outcomes.push(item); } });
            assert.equal(summary.unknown, 1); assert.equal(outcomes[0].error.code, 'INVALID_RESPONSE');
        }
        assert.equal(calls, 0);
    } finally { await runner.close(); await backing.close(); }
});

for (const durable of [true, false]) test(`source receipts preserve application depth and require evidence (durable=${durable})`, async () => {
    const backing = createMemoryStore();
    const runner = createRunner({ ...options, store: { ...backing, capabilities: { ...backing.capabilities, durable } } });
    try {
        const good = await consumeSource(runner, source(() => ({ receipt: { response: deep } })));
        assert.equal(good.acknowledged, 1);
        for (const bad of [false, null, { status: 'invalid' }]) {
            const summary = await consumeSource(runner, source(() => bad));
            assert.equal(summary.acknowledged, 0); assert.equal(summary.acknowledgementUnknown, 1);
        }
    } finally { await runner.close(); await backing.close(); }
});

test('connector conformance checks downstream completion and independently bounded evidence', async () => {
    const check = completion => checkConnector(createCallbackConnector(() => ({
        status: 'acknowledged', receipt: { response: deep }, completion,
    })));
    assert.equal((await check({ status: 'completed', evidence: deep })).passed, true);
    await assert.rejects(check({ status: 'invalid' }), { code: 'INVALID_RECEIPT' });
});

test('paged and streaming export reject truncated, misnumbered or corrupt store responses', async () => {
    const backing = createMemoryStore(); let corrupt;
    const runner = createRunner({ ...options, store: { ...backing, async readExportFrames(...args) {
        return corrupt(await backing.readExportFrames(...args));
    } } });
    try {
        const { taskId } = await runner.run(input);
        const lease = await runner.openSnapshot(taskId);
        try {
            for (corrupt of [page => ({ ...page, next: null }), page => ({ ...page,
                frames: [page.frames[0], { ...page.frames[1], seq: 3 }] })]) {
                await assert.rejects(runner.readExportFrames(lease.id, { limit: 2 }), { code: 'INVALID_TRANSFER' });
            }
        } finally { await runner.closeSnapshot(lease.id); }
        for (corrupt of [page => ({ ...page, next: null }), page => ({ ...page, frames: page.frames.map(frame =>
            frame.seq === 2 ? { ...frame, seq: 3 } : frame) }), page => ({ ...page, frames: page.frames.map(frame =>
            frame.type === 'end' ? { ...frame, checksum: '0'.repeat(64) } : frame) })]) {
            await assert.rejects(Array.fromAsync(runner.exportTask(taskId)), { code: 'INVALID_TRANSFER' });
        }
    } finally { await runner.close(); await backing.close(); }
});
