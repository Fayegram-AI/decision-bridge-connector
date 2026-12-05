import test from 'node:test';
import assert from 'node:assert/strict';
import { createHttpConnector, createRunner } from '@fayegram-ai/decision-bridge-connectors';
import { createHttpConnector as nodeHttp } from '@fayegram-ai/decision-bridge-connectors/node';

const url = 'https://example.invalid/hooks';
const input = { kind: 'result', flow: 'a', result: 'é' };

test('HTTP headers protect credentials and preserve the delivery key', async () => {
    assert.throws(() => createHttpConnector({ url, headers: { authorization: 'sample-secret\ninvalid' } }),
        error => error.code === 'CONFIGURATION_ERROR' && !String(error).includes('sample-secret'));
    for (const idempotencyHeader of ['X-Decision-Task-ID', 'HOST', 'Cookie', 'Sec-Key', 'Proxy-Key', 'Content-Type']) {
        assert.throws(() => createHttpConnector({ url, idempotencyHeader }), { code: 'CONFIGURATION_ERROR' });
    }
    const keys = [];
    const sink = createHttpConnector({ url, idempotencyHeader: 'X-Delivery-Key', fetchImpl: async (_, init) => {
        keys.push(init.headers.get('x-delivery-key'));
        return new Response();
    } });
    await assert.rejects(sink.send({}, { idempotencyKey: ' padded ' }), { ambiguous: false, retryable: false });
    await sink.send({}, { idempotencyKey: 'original', taskId: 'task' });
    assert.deepEqual(keys, ['original']);
});

test('cancellation fences a late HTTP response and releases its body', async () => {
    const entered = Promise.withResolvers(), reply = Promise.withResolvers();
    let calls = 0, acknowledgements = 0, discarded = 0;
    const sink = createHttpConnector({ url, fetchImpl() { calls++; entered.resolve(); return reply.promise; } });
    const before = new AbortController();
    const unsent = sink.send({}, { signal: before.signal });
    before.abort();
    await assert.rejects(unsent, { code: 'ABORTED', ambiguous: false, retryable: false });
    assert.equal(calls, 0);

    const after = new AbortController();
    const sent = sink.send({}, { signal: after.signal, onAcceptance() { acknowledgements++; } });
    await entered.promise;
    after.abort();
    await assert.rejects(sent, { code: 'ABORTED', ambiguous: true });
    reply.resolve(new Response(new ReadableStream({ cancel() { discarded++; } })));
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(acknowledgements, 0);
    assert.equal(discarded, 1);
});

test('interrupted acknowledgement retains HTTP acceptance and releases the unread body', async () => {
    const entered = Promise.withResolvers(), finish = Promise.withResolvers();
    const controller = new AbortController();
    let discarded = 0;
    const sink = createHttpConnector({ url, captureResponse: true,
        fetchImpl: async () => new Response(new ReadableStream({ cancel() { discarded++; } })),
    });
    const pending = sink.send({}, { signal: controller.signal,
        onAcceptance() { entered.resolve(); return finish.promise; },
    });
    await entered.promise;
    controller.abort();
    const result = await pending;
    assert.equal(discarded, 1);
    finish.resolve();
    assert.deepEqual(result, { status: 'acknowledged', receipt: { httpStatus: 200, responseUnavailable: true } });
});

test('checkpoint edits and interrupted reads cannot alter confirmed HTTP evidence', async () => {
    const reading = Promise.withResolvers();
    const controller = new AbortController();
    const body = new ReadableStream({
        start(stream) { stream.enqueue(new TextEncoder().encode('42')); },
        pull() { reading.resolve(); },
    }, { highWaterMark: 0 });
    const sink = createHttpConnector({ url, captureResponse: true, fetchImpl: async () => new Response(body) });
    const pending = sink.send({}, { signal: controller.signal,
        onAcceptance(checkpoint) { checkpoint.status = 'unknown'; checkpoint.receipt.httpStatus = 500; },
    });
    await reading.promise;
    controller.abort();
    assert.deepEqual(await pending, { status: 'acknowledged', receipt: { httpStatus: 200, responseUnavailable: true } });
    assert.equal(body.locked, false);
});

test('both SDK imports use portable HTTP delivery and reject visible and opaque redirects', async () => {
    assert.equal(nodeHttp, createHttpConnector);
    for (const status of [301, 302, 303, 307, 308, 0]) {
        const sink = createHttpConnector({ url, fetchImpl: async (_, init) => {
            assert.equal(init.redirect, 'manual');
            assert.equal(new TextDecoder().decode(init.body), '"é"\n');
            if (status) return new Response(null, { status });
            return Object.defineProperty(Response.error(), 'type', { value: 'opaqueredirect' });
        } });
        assert.equal(sink.capabilities.runtime, 'portable');
        await assert.rejects(sink.send(input.result), error => {
            assert.equal(error.code, 'HTTP_DELIVERY_ERROR');
            assert.equal(error.status, status || undefined);
            assert.equal(error.retryable, false);
            assert.equal(error.ambiguous, false);
            return true;
        });
    }
});

test('a redirect stops retries without erasing an earlier unconfirmed attempt', async () => {
    const keys = [];
    const sink = createHttpConnector({ url, idempotent: true, fetchImpl: async (_, init) => {
        keys.push(init.headers.get('idempotency-key'));
        return keys.length === 1 ? Response.error() : new Response(null, { status: 307 });
    } });
    const runner = createRunner({
        validators: { v: { revision: '1', validate: value => value } },
        connectors: { sink },
        flows: { a: { revision: '1', inputs: ['result'], validator: 'v', connections: [
            { id: 'audit', connector: 'sink', when: 'always', payload: 'raw-result',
                retry: { ambiguous: 'retry', delayMs: 1, maxAttempts: 3 } },
        ] } },
    });
    try {
        const preview = await runner.preview(input);
        await runner.closeSnapshot(preview.snapshot.id);
        assert.equal(keys.length, 0);
        const report = await runner.run(input);
        await runner.execute(report.taskId);
        const { jobs } = await runner.store.get(report.taskId, runner.namespace);
        const delivery = jobs.find(job => job.kind === 'delivery');
        assert.equal(delivery.state, 'unknown');
        assert.deepEqual(delivery.attempts.map(a => a.status), ['unknown', 'failed']);
        assert(keys[0]);
        assert.deepEqual(keys, [keys[0], keys[0]]);
    } finally { await runner.close(); }
});
