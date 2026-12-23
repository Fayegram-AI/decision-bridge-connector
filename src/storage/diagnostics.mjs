import { assert, isRecord, snapshot } from '../util.mjs';
import { referenceNode } from './data-ref.mjs';

/** Origin metadata must fit the same budget as the diagnostic it annotates. */
export function captureDiagnostic(value) {
    try { return snapshot(value, { maxBytes: 65536 }); }
    catch {
        const names = ['code', 'stage', 'ambiguous', 'retryable', 'optional', 'originJobId'];
        return { ...Object.fromEntries(names.filter(name => value?.[name] !== undefined).map(name => [name, value[name]])),
            message: 'Error details exceeded the diagnostic retention limit.', detailsUnavailable: true };
    }
}

/** Reports consume counts without loading any diagnostic bodies. */
export function diagnosticStats(errors) {
    const stats = errors?.stats;
    assert(isRecord(errors) && isRecord(stats) &&
        [stats.count, stats.evaluation, stats.requiredOther].every(value =>
            Number.isSafeInteger(value) && value >= 0 && value <= stats.count),
        'Invalid diagnostic counts.', 'INVALID_RECORD');
    return stats;
}

/** Stored task metadata points to one immutable diagnostic history. */
export function diagnosticIndex(errors) {
    assert(referenceNode(errors) && errors.$data.kind === 'index', 'Invalid diagnostic index.', 'INVALID_RECORD');
    diagnosticStats(errors);
    return errors.$data;
}

/** Diagnostic indexes are bounded metadata; update them under the task lock. */
export async function errorEntries(data, tx, task) {
    if (task.errors === undefined) return [];
    const entries = await data.read(tx, task.namespace, diagnosticIndex(task.errors));
    assert(Array.isArray(entries) && entries.length === task.errors.stats.count &&
        entries.every(entry => referenceNode(entry) && entry.$data.kind === 'diagnostic'),
        'Invalid diagnostic reference.', 'INVALID_RECORD');
    return entries;
}

export async function errorIndex(data, tx, namespace, entries) {
    return data.putSmall(tx, namespace, entries, 'index', { stats: { count: entries.length,
        evaluation: entries.filter(error => error.stage === 'evaluation').length,
        requiredOther: entries.filter(error => error.stage !== 'delivery' && !error.optional).length } });
}

/** Keep the multiplicity of equal errors when merging concurrent diagnostic histories. */
export async function mergeErrors(data, tx, task, incoming) {
    const existing = await errorEntries(data, tx, task);
    const received = await errorEntries(data, tx, { ...task, errors: incoming });
    const counts = new Map();
    for (const { $data } of existing) counts.set($data.sha256, (counts.get($data.sha256) ?? 0) + 1);
    const merged = [...existing];
    for (const error of received) {
        const identity = error.$data.sha256; const available = counts.get(identity) ?? 0;
        if (available) counts.set(identity, available - 1); else merged.push(error);
    }
    return errorIndex(data, tx, task.namespace, merged);
}
