import { assertTaskSchema, checkedLease } from '../contracts.mjs';
import { acquireLease, checkedFrame, exportPage } from './transfer-contracts.mjs';
import { abortError, assert, validateSignal } from '../util.mjs';
import { chainHash, EMPTY_HASH, parseFrames, wireBytes } from '../storage/framing.mjs';
import { ADMISSION_OWNER } from './admission-owner.mjs';

/** Stream ownership is local to the iterator; explicit sessions use renewable leases. */
export function runnerTransfers({ store, namespace, ready, track, trackAdmission, submit, get, signal: lifetime }) {
    const owned = new Set();
    async function importDestination(flow) {
        const flows = await ready;
        assert(typeof flow === 'string' && Object.hasOwn(flows, flow), 'Import requires an explicitly authorized flow.');
        const target = flows[flow];
        assert(target.inputs.includes('result'), 'Import destination must accept result input.');
        return target;
    }

    function ownLease(close, signal) {
        let closing;
        function release() {
            if (!closing) {
                signal?.removeEventListener('abort', release);
                // Close is idempotent. Retry a transient write failure without changing the stream outcome.
                // If the store stays unavailable, the lease expires under its normal TTL.
                closing = Promise.resolve().then(close).catch(() => close()).catch(() => {}).finally(() => owned.delete(release));
            }
            return closing;
        }
        owned.add(release);
        if (signal?.aborted) void release();
        else signal?.addEventListener('abort', release, { once: true });
        return release;
    }
    async function finish(transferId, signal = lifetime) {
        if (signal.aborted) throw abortError('import');
        const lease = checkedLease(await store.describeImport(namespace, transferId));
        if (signal.aborted) throw abortError('import');
        const saved = await store.importedTask(namespace, transferId);
        if (signal.aborted) throw abortError('import');
        assertTaskSchema(saved);
        const flows = await ready;
        assert(saved.flow === lease.flow && Object.hasOwn(flows, saved.flow) &&
            flows[saved.flow].runtimeRevision === saved.runtimeRevision, 'Import destination revision changed.', 'REVISION_UNAVAILABLE');
        if (saved.taskId) {
            const report = await get(saved.taskId);
            assert(report?.flow === saved.flow, 'Completed import does not match its destination.', 'INVALID_RECORD');
            return report;
        }
        const admitted = await submit({ flow: saved.flow, kind: 'result', result: saved.result, evidenceAt: saved.evidenceAt,
            ...(saved.validation === undefined ? {} : { validation: saved.validation }), idempotencyKey: `import:${saved.checksum}` },
        { source: 'import', signal, validationRequest: saved.originalRequest, aggregateRequest: saved.aggregateRequest,
            [ADMISSION_OWNER]: { kind: 'import', id: transferId } }, true);
        await store.completeImport(namespace, transferId, admitted.taskId);
        return admitted;
    }
    const methods = {
        async readExportFrames(snapshotId, { after, limit = 1 } = {}) {
            return track(async () => {
                checkedLease(await store.describeSnapshot(namespace, snapshotId));
                return exportPage(store, namespace, snapshotId, { after, limit });
            });
        },
        async openImport({ flow } = {}) {
            return track(async () => {
                const target = await importDestination(flow);
                return acquireLease(store.openImport(namespace, flow, target.runtimeRevision), id => store.closeImport(namespace, id));
            });
        },
        async appendImport(transferId, frame) {
            const captured = checkedFrame(frame);
            return track(async () => {
                checkedLease(await store.describeImport(namespace, transferId));
                return store.appendImport(namespace, transferId, captured);
            });
        },
        async finishImport(transferId, { signal } = {}) {
            validateSignal(signal);
            return trackAdmission(() => finish(transferId, signal ? AbortSignal.any([signal, lifetime]) : lifetime));
        },
        async closeImport(transferId) { return track(() => store.closeImport(namespace, transferId)); },
        async describeImport(transferId) { return checkedLease(await track(() => store.describeImport(namespace, transferId))); },
        async *exportTask(taskId, { signal } = {}) {
            validateSignal(signal);
            const combined = signal ? AbortSignal.any([signal, lifetime]) : lifetime;
            if (combined.aborted) throw abortError('export');
            const lease = await track(() => store.openSnapshot(namespace, taskId));
            const release = ownLease(() => store.closeSnapshot(namespace, lease.id), combined);
            try {
                checkedLease(lease);
                let after; let sequence = 0; let hash = EMPTY_HASH; let size = 0;
                do {
                    if (combined.aborted) throw abortError('export');
                    const page = await track(() => exportPage(store, namespace, lease.id, { after }));
                    for (const frame of page.frames) {
                        if (combined.aborted) throw abortError('export');
                        assert(frame.seq === sequence++, 'Unexpected export frame sequence.', 'INVALID_TRANSFER');
                        const encoded = wireBytes(frame);
                        size += encoded.length + 1;
                        assert(size <= store.limits.maxTransferBytes, 'Export exceeds its transfer limit.', 'RESOURCE_LIMIT');
                        if (frame.type === 'end') {
                            assert(frame.seq > 1 && frame.checksum === hash, 'Invalid export trailer.', 'INVALID_TRANSFER');
                        } else hash = await chainHash(hash, encoded);
                        if (combined.aborted) throw abortError('export');
                        const line = new Uint8Array(encoded.length + 1);
                        line.set(encoded); line[encoded.length] = 10; yield line;
                    }
                    if (combined.aborted) throw abortError('export');
                    after = page.next;
                } while (after);
            } catch (error) {
                // Cancellation can close the snapshot while a page read is in flight.
                if (combined.aborted) throw abortError('export');
                throw error;
            } finally { await release(); }
        },
        async importTask(chunks, { flow, signal } = {}) {
            validateSignal(signal);
            const combined = signal ? AbortSignal.any([signal, lifetime]) : lifetime;
            if (combined.aborted) throw abortError('import');
            return trackAdmission(async () => {
                const target = await importDestination(flow);
                if (combined.aborted) throw abortError('import');
                const lease = await store.openImport(namespace, flow, target.runtimeRevision);
                const release = ownLease(() => store.closeImport(namespace, lease.id));
                try {
                    checkedLease(lease);
                    // A file contains one ordered archive. Explicit appendImport sessions allow retries.
                    let nextSequence = 0; let ended = false;
                    for await (const frame of parseFrames(chunks, { signal: combined, maxBytes: store.limits.maxTransferBytes, idleMs: store.limits.transferIdleMs })) {
                        if (combined.aborted) throw abortError('import');
                        assert(!ended && frame?.seq === nextSequence, 'Unexpected archive frame sequence.', 'INVALID_TRANSFER');
                        await store.appendImport(namespace, lease.id, checkedFrame(frame));
                        nextSequence++;
                        ended = frame.type === 'end';
                    }
                    if (combined.aborted) throw abortError('import');
                    assert(ended, 'Archive ended without an integrity trailer.', 'INVALID_TRANSFER');
                    return await finish(lease.id, combined);
                } finally { await release(); }
            });
        },
    };
    return { methods, async close() {
        await Promise.all([...owned].map(release => release()));
    } };
}
