import { assert, isRecord } from './util.mjs';

/** Package and persisted record versions have independent lifetimes. */
export const SCHEMA_VERSION = 4;
export const VERSION = '0.1.4';

/** Only an explicit recipient guarantee can authorize replay after an uncertain send. */
export function assertOutgoingCapabilities(capabilities, connection) {
    assert(['outgoing', 'both'].includes(capabilities?.direction), 'Connector must support outgoing deliveries.');
    assert(['portable', 'node'].includes(capabilities.runtime), 'Outgoing connector must declare its runtime.');
    assert(typeof capabilities.acknowledgement === 'string' && capabilities.acknowledgement.length > 0,
        'Outgoing connector must declare its acknowledgement behavior.');
    for (const flag of ['idempotent', 'local', 'ordered']) {
        assert(capabilities[flag] === undefined || typeof capabilities[flag] === 'boolean',
            `Outgoing connector capability ${flag} must be boolean.`);
    }
    if (!connection) return;
    assert(connection.retry.ambiguous !== 'retry' || capabilities.idempotent === true,
        'Ambiguous retry requires recipient idempotency.');
    if (capabilities.local === true) assert(connection.placement, 'Local connectors require a worker placement label.');
}

function assertCapabilities(capabilities) {
    assert(capabilities.dataParts === true && capabilities.snapshots === true &&
        capabilities.atomicDeduplication === true && capabilities.fencing === true,
        'Execution requires data parts, snapshots, atomic deduplication and fencing.');
    assert(typeof capabilities.durable === 'boolean' && typeof capabilities.distributed === 'boolean',
        'Store durability and distribution flags must be booleans.');
}

export function assertStoreSchema(store) {
    assert(store?.capabilities?.schemaVersion === SCHEMA_VERSION, 'Unsupported store schema.', 'UNSUPPORTED_SCHEMA');
    assertCapabilities(store.capabilities);
}

/** Integrations consume reports from the runner and records from its store. */
export function assertRunnerSchema(runner) {
    assert(runner?.capabilities?.schemaVersion === SCHEMA_VERSION, 'Unsupported runner schema.', 'UNSUPPORTED_SCHEMA');
    assertStoreSchema(runner.store);
    assertCapabilities(runner.capabilities);
    assert(runner.capabilities.durable === runner.store.capabilities.durable &&
        runner.capabilities.distributed === runner.store.capabilities.distributed,
        'Runner capabilities must match the execution store.');
}

/** Ingress uses the execution summary as evidence before acknowledging a message. */
export function assertExecutionReport(value, namespace, flow, taskId) {
    const count = number => Number.isSafeInteger(number) && number >= 0;
    const record = item => isRecord(item) && Object.values(Object.getOwnPropertyDescriptors(item)).every(field => 'value' in field);
    const counts = group => record(group) && Object.values(group).every(count);
    const name = field => typeof field === 'string' && field.length > 0;
    assert(record(value) && value.schemaVersion === SCHEMA_VERSION &&
        [value.evaluation, value.lineage, value.reply, value.sourceAcknowledgement].every(record) &&
        name(value.taskId) && (taskId === undefined || taskId === value.taskId) &&
        name(value.namespace) && value.namespace === namespace && name(value.flow) && value.flow === flow && name(value.flowRevision) &&
        ['completed', 'partial', 'failed', 'unknown', 'cancelled', 'running'].includes(value.status) &&
        typeof value.settled === 'boolean' && typeof value.requiredSettled === 'boolean' &&
        (value.status !== 'completed' || value.requiredSettled && value.evaluation.status === 'succeeded' && value.evaluation.hasResult) &&
        count(value.createdAt) && count(value.updatedAt) && count(value.errorCount) &&
        counts(value.deliveryCounts) && counts(value.policyCounts) && counts(value.chainCounts) &&
        name(value.evaluation?.id) && name(value.evaluation.status) && typeof value.evaluation.hasResult === 'boolean' &&
        name(value.lineage?.rootId) && count(value.lineage.depth) &&
        ['maxDepth', 'maxExecutions'].every(key => count(value.lineage[key]) && value.lineage[key] > value.lineage.depth) &&
        name(value.reply?.status) && name(value.sourceAcknowledgement?.status),
    'Runner returned an invalid execution report.', 'INVALID_RESPONSE');
}

/** A store's declared capabilities cannot establish the version of a particular lease. */
export function checkedLease(lease) {
    assert(lease?.schemaVersion === SCHEMA_VERSION, 'Unsupported transfer lease schema.', 'UNSUPPORTED_SCHEMA');
    return lease;
}

/** Validate stored tasks before exposing results or dispatching work. */
export function assertTaskSchema(task) {
    assert(task?.schemaVersion === SCHEMA_VERSION, 'Unsupported task schema.', 'UNSUPPORTED_SCHEMA');
}

/** A retained execution carries its own limits, including any tighter ancestor limits. */
export function assertExecutionTask(task, { hydrated = false } = {}) {
    assertTaskSchema(task);
    const { lineage, plan } = task;
    assert(typeof task.id === 'string' && task.id.length > 0 &&
        typeof task.rootId === 'string' && task.rootId.length > 0 && lineage?.rootId === task.rootId &&
        Number.isSafeInteger(lineage.depth) && lineage.depth >= 0 &&
        (lineage.depth === 0 ? task.rootId === task.id && lineage.parentId === null
            : typeof lineage.parentId === 'string' && lineage.parentId.length > 0 && task.rootId !== task.id),
        'Invalid execution lineage.', 'INVALID_RECORD');
    for (const limit of ['maxDepth', 'maxExecutions']) {
        assert(Number.isSafeInteger(plan?.[limit]) && Number.isSafeInteger(lineage[limit]) &&
            lineage.depth < lineage[limit] && lineage[limit] <= plan[limit],
            'Invalid inherited execution limit.', 'INVALID_RECORD');
    }
    // Metadata reads may keep the ancestor array in a separate data part.
    const { path, depth } = lineage;
    assert(path && typeof path === 'object', 'Missing execution path.', 'INVALID_RECORD');
    if (hydrated || Array.isArray(path)) {
        assert(Array.isArray(path) && path.length === depth &&
            (depth === 0 || path[0] === task.rootId && path.at(-1) === lineage.parentId) &&
            new Set(path).size === depth && Array.from(path).every(id => typeof id === 'string' && id.length > 0 && id !== task.id),
            'Invalid execution path.', 'INVALID_RECORD');
    }
}
