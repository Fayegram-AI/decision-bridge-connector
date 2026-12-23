export const unsettled = ['blocked', 'pending', 'retry_pending', 'active', 'unknown', 'held'];

export function hasRetryAllowance(job, timestamp) {
    return job.attempts.length < job.plan.retry.maxAttempts && job.expiresAt > timestamp;
}

/** A failed delivery may still create work through retry or chain reconciliation. */
export async function needsRevision(job, findChain, timestamp) {
    if (unsettled.includes(job.state)) return true;
    if (job.state !== 'failed' || job.kind !== 'delivery') return false;
    if (Object.hasOwn(job, 'payload') && hasRetryAllowance(job, timestamp)) return true;
    if (!job.plan.nextFlow) return false;
    const chain = await findChain(`${job.taskId}:chain:${job.plan.id}`);
    return chain?.state === 'skipped' || unsettled.includes(chain?.state);
}

/** Test recovery and pending work in the same store query during reload. */
export async function hasRevisionWork(store, namespace, flow) {
    return Boolean(await store.pendingJobs(namespace, flow.runtimeRevision, { includeRecoverable: true }));
}
