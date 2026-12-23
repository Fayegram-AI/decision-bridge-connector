import { assertExecutionTask, assertTaskSchema } from '../contracts.mjs';
import { validateReceipt } from '../engine/receipts.mjs';
import { assert, isRecord } from '../util.mjs';

/** Bind each job to the execution before staging can yield to another caller. */
export function captureAdmission(record, jobs, dedupKey) {
    const task = { ...record };
    if (task.plan) task.plan = { ...task.plan };
    if (task.lineage) {
        task.lineage = { ...task.lineage };
        if (Array.isArray(task.lineage.path)) task.lineage.path = [...task.lineage.path];
    }
    assertExecutionTask(task, { hydrated: true });
    if (task.admissionOwner) task.admissionOwner = { ...task.admissionOwner };
    if (dedupKey) task.admissionKey = dedupKey;
    else delete task.admissionKey;
    assert(Array.isArray(jobs), 'Expected an array of execution jobs.', 'INVALID_RECORD');
    const bound = Array.from(jobs, value => {
        const job = { ...value };
        assert(typeof job.id === 'string' && job.id.length > 0 && job.taskId === task.id &&
            job.namespace === task.namespace && job.flow === task.flow && job.revision === task.plan.runtimeRevision,
            'Job does not match its execution.', 'INVALID_RECORD');
        return job;
    });
    return { task, jobs: bound };
}

// Workers supply execution outcomes. Admission, settlement and channel ownership stay with the store.
const taskFields = ['schemaVersion', 'result', 'evaluatedAt', 'evidenceAt', 'policies', 'errors', 'plannedAt'];
const jobFields = ['state', 'stage', 'token', 'leaseUntil', 'runAt', 'expiresAt', 'attempts', 'acceptance',
    'receipt', 'completion', 'error', 'exhausted', 'admissionAttempts', 'childTaskId'];
const deliveryFields = ['id', 'state', 'payload', 'error', 'expiresAt', 'attempts'];

function capturePatch(value, fields) {
    assert(isRecord(value), 'Expected a worker update record.', 'INVALID_RECORD');
    const patch = { ...value };
    assert(Object.keys(patch).every(field => fields.includes(field)),
        'Unexpected field in worker update.', 'INVALID_RECORD');
    return patch;
}

/** Capture selectors and patch fields before staging values across asynchronous transactions. */
export function captureWorkerUpdate({ task, jobs = [], job = {} } = {}, maxBytes) {
    const patch = task === undefined ? undefined : capturePatch(task, taskFields);
    if (patch && Object.hasOwn(patch, 'schemaVersion')) assertTaskSchema(patch);
    const disposition = capturePatch(job, jobFields);
    if (disposition.acceptance !== undefined) {
        const acceptance = { ...disposition.acceptance };
        acceptance.receipt = validateReceipt(acceptance.receipt, maxBytes);
        disposition.acceptance = acceptance;
    }
    assert(Array.isArray(jobs), 'Expected an array of delivery updates.', 'INVALID_RECORD');
    const deliveries = Array.from(jobs, value => {
        const update = capturePatch(value, deliveryFields);
        assert(typeof update.id === 'string' && update.id.length > 0, 'A delivery ID is required.', 'INVALID_RECORD');
        return update;
    });
    return { patch, disposition, jobs: deliveries };
}
