import { assertStoreSchema, assertExecutionTask, checkedLease } from '../contracts.mjs';
import { abortError, assert, bounded, delay, freeze, id, identifier, keysOnly, publicError, runnerIdentity, validateSignal } from '../util.mjs';
import { createMemoryStore } from '../storage/memory.mjs';
import { compileFlows } from './flows.mjs';
import { captureInput, prepare } from './admission.mjs';
import { captureDeliveryResolution, captureEvaluationResolution, captureFinalCompletion } from './input-capture.mjs';
import { executeClaim } from './worker.mjs';
import { planOutputs } from './planning.mjs';
import { report } from './reports.mjs';
import { validateResolution } from './reconciliation.mjs';
import { runnerTransfers } from './transfers.mjs';
import { acquireLease } from './transfer-contracts.mjs';
import { ADMISSION_OWNER } from './admission-owner.mjs';
import { ADMISSION_LIFETIME, createAdmissionLifetime } from './admission-lifetime.mjs';
import { AGGREGATE_EVENT } from './aggregation-values.mjs';
import { acknowledgementFailure, captureAcknowledgement, captureReply, deliveryTaskId, replyFailure } from './receipts.mjs';

export function validateWait(waitFor, waitMs) {
    assert(Number.isSafeInteger(waitMs) && waitMs > 0 && waitMs <= 2147483647, 'Invalid wait budget.');
    assert(['admitted', 'evaluated', 'required', 'settled'].includes(waitFor), 'Unknown wait milestone.');
}

/** One application service powers embedded, command-line and network hosts. */
export function createRunner(options) {
    const identity = runnerIdentity(options);
    const store = options.store ?? createMemoryStore(options.limits);
    // Reads and administration can run before asynchronous flow compilation finishes.
    assertStoreSchema(store);
    assert(['pendingJobs', 'releaseClaim', 'openSnapshot', 'readSnapshot', 'listSnapshot', 'closeSnapshot', 'readValue',
        'describeSnapshot', 'snapshotRecord', 'openPreview', 'readExportFrames', 'openImport', 'describeImport',
        'appendImport', 'importedTask', 'completeImport', 'closeImport']
        .every(method => typeof store[method] === 'function'),
        'A schema-v4 store with recovery queries, claim release, data parts and snapshots is required.');
    const namespace = identity.namespace;
    const worker = identity.workerId ?? id('worker');
    const controller = new AbortController();
    const pending = new Set();
    let closed = false; let closing; let cursor = 0;
    const ready = compileFlows(options).then(flows => {
        if (Object.values(flows).some(flow => flow.connections.some(connection => connection.nextFlow)))
            assert(typeof store.findChildAdmission === 'function', 'Chaining requires store.findChildAdmission().');
        return flows;
    });
    const notify = async event => {
        if (!options.onEvent) return;
        try { await bounded(signal => options.onEvent(freeze(event), { signal }), { timeoutMs: 1000 }); }
        catch { /* Observers cannot alter execution or delivery outcomes. */ }
    };
    function ensureOpen(internal = false) {
        assert(!closed || internal, 'Runner is closed.', 'RUNNER_CLOSED');
    }
    // Register before the first await so close cannot miss admission or a claim in progress.
    function track(operation, internal = false) {
        ensureOpen(internal);
        const work = Promise.resolve().then(operation);
        pending.add(work);
        work.then(() => pending.delete(work), () => pending.delete(work));
        return work;
    }
    const admissions = createAdmissionLifetime(track);
    // Preparation can be cancelled independently without cancelling admitted work.
    function prepareWork(signal, operation, trackWork = track) {
        validateSignal(signal);
        const combined = signal ? AbortSignal.any([signal, controller.signal]) : controller.signal;
        return trackWork(() => {
            if (combined.aborted) throw abortError('preparation');
            return operation(combined);
        });
    }
    async function submit(input, context = {}, internal = false) {
        ensureOpen(internal);
        context = { ...context, report: reportOptions(context.report) };
        const aggregateField = context[AGGREGATE_EVENT] === true ? 'event'
            : context.aggregateRequest && context.validationRequest === undefined ? 'request' : undefined;
        input = captureInput(input, store.limits.maxBytes, aggregateField);
        return admissions.track(async () => {
            const signal = context.signal ? AbortSignal.any([context.signal, controller.signal]) : controller.signal;
            const flows = await ready;
            const prepared = await prepare(input, { flows, options, namespace, source: context.source ?? 'sdk', lineage: context.lineage,
                evaluationId: context.evaluationId, validationRequest: context.validationRequest, aggregateRequest: context.aggregateRequest,
                aggregateEvent: context[AGGREGATE_EVENT] === true,
                policyOnly: context.policyOnly, admissionOwner: context[ADMISSION_OWNER], signal, maxBytes: store.limits.maxBytes });
            if (signal.aborted) throw abortError('admission');
            const task = await store.admit(prepared.task, prepared.jobs, prepared.dedupKey);
            assertExecutionTask(task);
            await notify({ type: 'task.admitted', taskId: task.id, flow: task.flow });
            return projectReport(task.id, context.report);
        }, internal);
    }
    function reportOptions(requested = options.report ?? {}) {
        keysOnly(requested, ['includeData', 'maxInlineBytes'], 'Report options');
        const { includeData = false, maxInlineBytes = 1048576 } = requested;
        assert(typeof includeData === 'boolean' && Number.isSafeInteger(maxInlineBytes) && maxInlineBytes > 0 && maxInlineBytes <= 67108864, 'Invalid inline report options.');
        return { includeData, maxInlineBytes };
    }
    async function projectReport(taskId, requested, signal) {
        const { includeData, maxInlineBytes } = reportOptions(requested);
        const current = report(await store.get(taskId, namespace, { metadata: true }));
        if (signal?.aborted) throw abortError('wait');
        if (!current || !includeData) return current;
        let lease;
        try {
            lease = await store.openSnapshot(namespace, taskId);
            checkedLease(lease);
            const entries = []; const omitted = []; let omittedCount = 0; let after; let remaining = maxInlineBytes;
            do {
                if (signal?.aborted) throw abortError('wait');
                const page = await store.listSnapshot(namespace, lease.id, { collection: 'data', after });
                for (const part of page.items) {
                    if (signal?.aborted) throw abortError('wait');
                    const cost = part.bytes + new TextEncoder().encode(JSON.stringify(part)).length + 16;
                    if (cost <= remaining) { entries.push({ ...part, value: await store.readValue(namespace, lease.id, part.id) }); remaining -= cost; }
                    else { omittedCount++; if (omitted.length < 25) omitted.push(part); }
                }
                after = page.next;
            } while (after);
            return freeze({ ...report(await store.snapshotRecord(namespace, lease.id, { metadata: true })), data: entries,
                dataComplete: omittedCount === 0, dataOmitted: omitted, omittedCount });
        } catch (error) {
            if (error?.code === 'UNSUPPORTED_SCHEMA') throw error;
            return freeze({ ...current, dataComplete: false, dataError: publicError(error, 'inspection') });
        }
        finally { if (lease) await store.closeSnapshot(namespace, lease.id).catch(() => {}); }
    }
    async function schedule({ taskId, claimSignal, workSignal, deadline }) {
        if (claimSignal?.aborted) throw abortError('claim');
        const stopped = () => closed || claimSignal?.aborted || (deadline !== undefined && performance.now() >= deadline);
        return track(async () => {
            const flows = Object.values(await ready);
            const ordered = [...flows.slice(cursor % flows.length), ...flows.slice(0, cursor % flows.length)]; cursor++;
            const work = [];
            for (const flow of ordered) {
                // Connections can share a destination. Fill its available slots, then
                // defer another scan of an empty or blocked queue to the next tick.
                const unavailable = new Set();
                const candidates = [{ kind: 'evaluation' }, ...(flow.connections.some(connection => connection.nextFlow) ? [{ kind: 'chain' }] : []),
                    ...(flow.connections.some(connection => connection.when === 'failure') ? [{ kind: 'failure' }] : []),
                    ...flow.connections.map(connection => ({ kind: 'delivery', destination: connection.destinationKey }))];
                for (const candidate of candidates) {
                    if (stopped()) return work.length;
                    if (unavailable.has(candidate.destination)) continue;
                    const claim = await store.claim(namespace, candidate.kind, { worker, placements: identity.placements,
                        taskId, flow: flow.id, revision: flow.runtimeRevision, destination: candidate.destination });
                    if (!claim) {
                        if (candidate.kind === 'delivery') unavailable.add(candidate.destination);
                        continue;
                    }
                    try { assertExecutionTask(claim.task, { hydrated: candidate.kind !== 'delivery' }); }
                    catch (error) {
                        // Only the store can restore the original state and release a rate reservation.
                        await store.releaseClaim(claim.job);
                        throw error;
                    }
                    if (stopped()) {
                        await store.releaseClaim(claim.job);
                        return work.length;
                    }
                    const task = executeClaim(claim, { store, options, signal: workSignal ? AbortSignal.any([workSignal, controller.signal]) : controller.signal, onEvent: notify,
                        chain: (flow, event, parent, owner, signal) => submit({ flow, kind: 'event', event, idempotencyKey: owner.id }, {
                            source: 'chain', signal, [ADMISSION_OWNER]: { kind: 'chain', id: owner.id, token: owner.token },
                            lineage: { ...parent.lineage, depth: parent.lineage.depth + 1, path: [...parent.lineage.path, parent.id] } }, true) })
                        .catch(async error => {
                            const failure = publicError(error);
                            if (failure.code !== 'STALE_LEASE') await notify({ type: 'worker.error', taskId: claim.task.id, error: failure });
                        })
                        .finally(() => pending.delete(task));
                    pending.add(task); work.push(task);
                }
            }
            return work.length;
        });
    }
    const transfers = runnerTransfers({ store, namespace, ready, track, trackAdmission: admissions.track, submit, get: projectReport, signal: controller.signal });
    const runner = {
        ready, store, namespace, placements: identity.placements, capabilities: store.capabilities,
        [ADMISSION_LIFETIME]: admissions,
        async submit(input, context = {}) {
            keysOnly(context, ['source', 'signal', 'report'], 'Submission context');
            validateSignal(context.signal);
            if (context.signal?.aborted) throw abortError('admission');
            return submit(input, context);
        },
        async run(input, { signal, waitMs = 60000, waitFor = 'required', source, report } = {}) {
            validateSignal(signal);
            validateWait(waitFor, waitMs);
            const display = reportOptions(report);
            if (signal?.aborted) throw abortError('admission');
            const admitted = await submit(input, { source, signal });
            return runner.execute(admitted.taskId, { signal, waitMs, waitFor, report: display });
        },
        async execute(taskId, { signal, waitMs = 60000, waitFor = 'required', report } = {}) {
            validateSignal(signal);
            validateWait(waitFor, waitMs);
            const display = reportOptions(report);
            const end = performance.now() + waitMs;
            let current;
            let waiter;
            try {
                return await bounded(async child => {
                    waiter = child;
                    while (!child.aborted) {
                        current = await runner.get(taskId, {});
                        if (child.aborted) throw abortError('wait');
                        assert(current, 'Execution not found.', 'NOT_FOUND');
                        if (waitFor === 'admitted' || waitFor === 'evaluated' && current.evaluation.status === 'succeeded' ||
                            waitFor === 'required' && current.requiredSettled || current.settled || performance.now() >= end) {
                            return display.includeData ? projectReport(taskId, display, child) : current;
                        }
                        await schedule({ taskId, claimSignal: child, deadline: end });
                        await delay(Math.max(0, Math.min(10, end - performance.now())), child);
                    }
                    throw abortError('wait');
                }, { signal, timeoutMs: waitMs, stage: 'wait' });
            } catch (error) {
                if (error?.code !== 'TIMEOUT' || signal?.aborted || !waiter?.aborted || !current) throw error;
                return display.includeData ? freeze({ ...current, dataComplete: false, dataError: publicError(error, 'wait') }) : current;
            }
        },
        async tick({ taskId, signal } = {}) {
            validateSignal(signal);
            return schedule({ taskId, claimSignal: signal, workSignal: signal });
        },
        async get(taskId, reportOptions) { return projectReport(taskId, reportOptions); },
        async openSnapshot(taskId) {
            return track(() => acquireLease(store.openSnapshot(namespace, taskId), id => store.closeSnapshot(namespace, id)));
        },
        async listSnapshot(snapshotId, query) {
            await runner.describeSnapshot(snapshotId);
            return store.listSnapshot(namespace, snapshotId, query);
        },
        async readSnapshot(snapshotId, partId, query) {
            await runner.describeSnapshot(snapshotId);
            return store.readSnapshot(namespace, snapshotId, partId, query);
        },
        async readValue(snapshotId, partId) {
            await runner.describeSnapshot(snapshotId);
            return store.readValue(namespace, snapshotId, partId);
        },
        async closeSnapshot(snapshotId) { return store.closeSnapshot(namespace, snapshotId); },
        async describeSnapshot(snapshotId) { return checkedLease(await store.describeSnapshot(namespace, snapshotId)); },
        async list(query) {
            const page = await store.list(namespace, query);
            for (const task of page.items) assertExecutionTask(task);
            const items = await Promise.all(page.items.map(task => runner.get(task.id)));
            // Retirement may remove an execution after the page was selected.
            return { items: items.filter(item => item !== null), next: page.next };
        },
        async preview(input, { signal } = {}) {
            ensureOpen();
            input = captureInput(input, store.limits.maxBytes);
            return prepareWork(signal, async signal => {
                const flows = await ready;
                const { task, jobs } = await prepare(input, { flows, options, namespace, source: 'preview', signal, maxBytes: store.limits.maxBytes });
                const planned = task.result === undefined ? null : await planOutputs(task, options,
                    { currentJobs: jobs, signal, maxBytes: store.limits.maxBytes });
                let snapshot;
                try {
                    if (signal.aborted) throw abortError('preview');
                    snapshot = await store.openPreview(namespace, { ...task, ...planned?.task }, jobs.map(job =>
                        ({ ...job, ...(planned?.jobs.find(update => update.id === job.id) ?? {}) })));
                    checkedLease(snapshot);
                    if (signal.aborted) throw abortError('preview');
                    const value = report(await store.snapshotRecord(namespace, snapshot.id, { metadata: true }));
                    if (signal.aborted) throw abortError('preview');
                    return freeze({ ...value, preview: true, snapshot, inference: false, delivery: false });
                } catch (error) {
                    // A caller that received no preview cannot release its lease.
                    if (snapshot) await store.closeSnapshot(namespace, snapshot.id).catch(() => {});
                    throw error;
                }
            });
        },
        async retryDelivery(deliveryId) { return updateDelivery(deliveryId, 'retry'); },
        async resolveDelivery(deliveryId, resolution) { return updateDelivery(deliveryId, 'resolve', resolution); },
        async resolveEvaluation(taskId, resolution, { signal } = {}) {
            ensureOpen();
            resolution = captureEvaluationResolution(resolution, store.limits.maxBytes);
            return prepareWork(signal, async signal => {
                const saved = await savedTask(taskId);
                const checked = await validateResolution(saved, resolution, options, { signal, maxBytes: store.limits.maxBytes });
                if (signal.aborted) throw abortError('reconciliation');
                await store.resolveEvaluation(namespace, taskId, checked);
                return runner.get(taskId);
            });
        },
        async recordCompletion(deliveryId, completion) {
            return updateDelivery(deliveryId, 'completion', completion);
        },
        async cancel(taskId) {
            return track(async () => {
                await requireCurrentTask(taskId);
                await store.cancel(namespace, taskId);
                return runner.get(taskId);
            });
        },
        recover: async () => track(() => store.recover(namespace)),
        maintain: async () => track(() => store.maintain(namespace)),
        inspect: () => store.inspect(namespace),
        async pending() { return (await Promise.all(Object.values(await ready).map(flow => store.pending(namespace, flow.runtimeRevision)))).reduce((a, b) => a + b, 0); },
        async reply(taskId, callback, { signal, timeoutMs = 10000 } = {}) {
            validateSignal(signal);
            assert(Number.isSafeInteger(timeoutMs) && timeoutMs > 0 && timeoutMs <= 2147483647, 'Invalid reply timeout.');
            return track(async () => {
                const attemptId = id('reply');
                const expiresAt = Date.now() + timeoutMs;
                await requireCurrentTask(taskId);
                await store.recordReply(namespace, taskId, { status: 'in_flight', attemptId, expiresAt });
                let disposition;
                try {
                    const current = await runner.get(taskId);
                    const remaining = expiresAt - Date.now();
                    assert(remaining > 0, 'Reply deadline elapsed before dispatch.', 'EXPIRED');
                    const received = await bounded(child => callback(current, { signal: child }),
                        { signal: signal ? AbortSignal.any([signal, controller.signal]) : controller.signal, timeoutMs: remaining });
                    const receipt = captureReply(received, store.limits.maxBytes);
                    disposition = { status: receipt.status, attemptId,
                        ...(receipt.receipt === undefined ? {} : { receipt: receipt.receipt }) };
                    const failure = replyFailure(receipt);
                    if (failure) disposition.error = publicError(failure);
                } catch (error) { disposition = { status: 'unknown', attemptId, error: publicError(error, 'reply') }; }
                await store.recordReply(namespace, taskId, disposition);
                return disposition;
            });
        },
        async acknowledge(taskId, callback, { signal, timeoutMs = 10000 } = {}) {
            validateSignal(signal);
            assert(Number.isSafeInteger(timeoutMs) && timeoutMs > 0 && timeoutMs <= 2147483647, 'Invalid acknowledgement timeout.');
            return track(async () => {
                assert(store.capabilities.durable === true, 'Source acknowledgement requires durable admission.');
                const attemptId = id('ack');
                const expiresAt = Date.now() + timeoutMs;
                await requireCurrentTask(taskId);
                await store.recordAcknowledgement(namespace, taskId, { status: 'in_flight', attemptId, expiresAt });
                let disposition;
                try {
                    const remaining = expiresAt - Date.now();
                    assert(remaining > 0, 'Acknowledgement deadline elapsed before dispatch.', 'EXPIRED');
                    const received = await bounded(child => callback({ taskId, signal: child }),
                        { signal: signal ? AbortSignal.any([signal, controller.signal]) : controller.signal, timeoutMs: remaining });
                    const receipt = captureAcknowledgement(received, store.limits.maxBytes);
                    disposition = { status: receipt.status, attemptId,
                        ...(receipt.receipt === undefined ? {} : { receipt: receipt.receipt }) };
                    const failure = acknowledgementFailure({ ...disposition, error: receipt.error });
                    if (failure) disposition.error = publicError(failure);
                } catch (error) {
                    const failure = publicError(error, 'source-acknowledgement');
                    disposition = { status: failure.ambiguous === false ? 'failed' : 'unknown', attemptId, error: failure };
                }
                await store.recordAcknowledgement(namespace, taskId, disposition);
                return disposition;
            });
        },
        pause: async (type, name, paused = true) => track(async () => {
            identifier(name, 'Pause target');
            if (type === 'flow') assert(Object.hasOwn(await ready, name), 'Use a configured flow name.');
            if (type === 'destination') {
                const flows = Object.values(await ready);
                assert(flows.some(flow => flow.connections.some(connection => connection.destinationKey === name)),
                    'Use the destinationKey of a configured connection.');
            }
            return store.pause(namespace, type, name, paused);
        }),
        async reprocess(taskId, options = {}) {
            keysOnly(options, ['flow', 'idempotencyKey', 'signal'], 'Reprocessing options');
            const { flow, idempotencyKey, signal } = options;
            return prepareWork(signal, child => reprocess(taskId, { flow, idempotencyKey }, false, child), admissions.track);
        },
        async redeliver(taskId, options = {}) {
            keysOnly(options, ['flow', 'idempotencyKey', 'signal'], 'Redelivery options');
            const { flow, idempotencyKey, signal } = options;
            identifier(flow, 'Redelivery destination flow');
            return prepareWork(signal, child => reprocess(taskId, { flow, idempotencyKey }, true, child), admissions.track);
        },
        async reevaluate(taskId, { flow, signal } = {}) {
            return prepareWork(signal, async signal => {
                const saved = await savedTask(taskId);
                assert(saved?.task.request !== undefined, 'Original evaluation request is unavailable.');
                return submit({ flow: flow ?? saved.task.flow, kind: 'request', request: saved.task.request }, { source: 'reevaluate', signal,
                    aggregateRequest: saved.task.aggregateRequest,
                    lineage: { ...saved.task.lineage, depth: saved.task.lineage.depth + 1, path: [...saved.task.lineage.path, taskId] } }, true);
            }, admissions.track);
        },
        ...transfers.methods,
        async close({ cancel = false } = {}) {
            if (cancel) controller.abort();
            if (closing) return closing;
            closed = true;
            closing = (async () => {
                // Accepted derived operations and active workers can admit work while draining.
                while (pending.size) await Promise.allSettled([...pending]);
                await transfers.close();
                if (!options.store) await store.close();
            })();
            return closing;
        },
    };
    // Reject an incompatible task before a custom store can mutate it or a callback can run.
    async function requireCurrentTask(taskId) {
        const saved = await store.get(taskId, namespace, { metadata: true });
        assert(saved, 'Execution not found.', 'NOT_FOUND');
        assertExecutionTask(saved.task);
    }
    function updateDelivery(deliveryId, operation, value) {
        ensureOpen();
        if (operation === 'completion') value = captureFinalCompletion(value, store.limits.maxBytes);
        if (operation === 'resolve') value = captureDeliveryResolution(value, store.limits.maxBytes);
        return track(async () => {
            await requireCurrentTask(deliveryTaskId(deliveryId));
            return runner.get(await store.mutateJob(namespace, deliveryId, operation, value));
        });
    }
    async function savedTask(taskId) {
        const saved = await store.get(taskId, namespace, { jobData: false });
        if (saved) assertExecutionTask(saved.task, { hydrated: true });
        return saved;
    }
    async function reprocess(taskId, { flow, idempotencyKey }, deliver, signal) {
        const saved = await savedTask(taskId);
        assert(saved?.task.result !== undefined, 'A saved result is required.');
        return submit({ flow: flow ?? saved.task.flow, kind: 'result', result: saved.task.result,
            evidenceAt: saved.task.evidenceAt, ...(saved.task.input?.validation === undefined ? {} : { validation: saved.task.input.validation }),
            ...(idempotencyKey === undefined ? {} : { idempotencyKey }) }, { source: 'reprocess', signal, validationRequest: saved.task.request,
                aggregateRequest: saved.task.aggregateRequest, evaluationId: saved.task.evaluationId, policyOnly: !deliver,
                lineage: { ...saved.task.lineage, depth: saved.task.lineage.depth + 1,
                path: [...saved.task.lineage.path, taskId] } }, true);
    }
    return Object.freeze(runner);
}
