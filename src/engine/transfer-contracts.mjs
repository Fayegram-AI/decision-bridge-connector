import { checkedLease } from '../contracts.mjs';
import { assert, freeze, snapshot } from '../util.mjs';
import { FRAME_BYTES, frameShape } from '../storage/framing.mjs';
import { unbase64 } from '../storage/inspection.mjs';
import { CHUNK_BYTES } from '../storage/values.mjs';

/** The caller never receives a rejected lease, so release it here. */
export async function acquireLease(opening, close) {
    const lease = await opening;
    try { return checkedLease(lease); }
    catch (error) {
        if (lease?.id) await Promise.resolve().then(() => close(lease.id)).catch(() => close(lease.id)).catch(() => {});
        throw error;
    }
}

/** Validate both directions at the SDK boundary, including custom store implementations. */
export function checkedFrame(value) {
    const frame = frameShape(snapshot(value, { maxBytes: FRAME_BYTES }));
    assert(frame.seq !== 0 || frame.type === 'header', 'Transfer header is required.', 'INVALID_TRANSFER');
    return frame;
}

export async function exportPage(store, namespace, snapshotId, { after, limit = 1 }) {
    assert(Number.isSafeInteger(limit) && limit >= 1 && limit <= 8, 'Export page size must be 1–8.');
    const first = after === undefined;
    const page = await store.readExportFrames(namespace, snapshotId, { after, limit });
    const received = page?.frames;
    assert(Array.isArray(received) && received.length > 0 && received.length <= limit,
        'Invalid export page size.', 'INVALID_TRANSFER');
    const frames = Array.from(received, checkedFrame);
    assert((frames[0].type === 'header') === first && frames.slice(1).every(frame => frame.type !== 'header'),
        'Invalid export header position.', 'INVALID_TRANSFER');
    const { next } = page;
    const last = frames.at(-1);
    assert(frames.every((frame, index) =>
        frame.seq === frames[0].seq + index && (frame.type !== 'end' || index === frames.length - 1)),
    'Invalid export frame sequence.', 'INVALID_TRANSFER');
    for (const frame of frames) {
        if (frame.seq === 1) assert(frame.type === 'record' && frame.entity === 'task' && frame.index === 0,
            'Export requires task metadata.', 'INVALID_TRANSFER');
        if (frame.type === 'record' || frame.type === 'chunk') {
            const size = unbase64(frame.data).length;
            assert(size > 0 && size <= CHUNK_BYTES, 'Invalid export chunk size.', 'INVALID_TRANSFER');
        }
    }
    assert(last.type === 'end' ? next === null : typeof next === 'string' && next.length > 0 && next !== after,
        'Export continuation must agree with the integrity trailer.', 'INVALID_TRANSFER');
    return freeze({ frames, next });
}
