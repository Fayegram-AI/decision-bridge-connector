# Execution storage, inspection, and transfer

## Store choice and retention

The SDK and configured CLI default to a memory store. Configure persistence when execution
state must survive a process exit or be shared by workers:

| Store | Lifetime and use |
| --- | --- |
| Memory | Current process only; requires no database setup. |
| SQLite file | Persistent local file shared by processes on one host. `:memory:` remains volatile. |
| PostgreSQL | Persistent shared database for workers on one or several hosts; requires the optional `pg` peer. |

The store holds submitted data, normalized results, policy decisions, prepared deliveries,
attempts, receipts, deduplication identities, leases, aggregation state, and inspection/transfer
sessions. For example, a saved result can resume output planning after a restart without
repeating inference. Recovery of an interrupted external call can instead require explicit
reconciliation; see [state and recovery](ARCHITECTURE.md#state-and-recovery).
The error history keeps both planning and delivery failures, even when they occur
concurrently. A failure notification receives its deadline when it becomes
eligible for delivery. Retries keep that deadline.

File-backed SQLite and PostgreSQL provide durability in either embedded or hosted use.
Admission acknowledgements, spool/Redis source consumption, and service reload require
durable storage. Memory supports embedded and one-process execution without restart recovery.
Separate CLI invocations need the same persistent store and namespace to inspect or continue work.

Persistence follows retention rules. `limits.retentionMs` and `limits.dedupeMs` default to
seven days; task retention starts on completion. Unknown/held work, unsettled producer links,
and active verified import sessions can retain records longer. Maintenance removes eligible
records in bounded batches, and reclaims expired sessions and unreferenced values. This is execution state with an
explicit lifetime; applications own any longer-term audit retention and database backups.

## Summaries and data parts

`submit`, `run`, `execute`, `get`, listing, and administrative operations return
schema-v4 summaries. A summary includes execution/evaluation state, timestamps,
policy/delivery/chain counts, error count, lineage ceilings, and caller/source
channel status. Summary projection reads bounded metadata without loading application
results, output payloads, or receipt bodies. Execution, validation, and administrative work
such as reprocessing can read the evidence needed by that operation.

Use `get(taskId, { includeData: true, maxInlineBytes: 1048576 })` to include whole
data parts that fit the requested budget. `includeData` defaults to false; the inline
budget defaults to 1 MiB and accepts integers through 64 MiB. The runner's `report`
option supplies defaults; submission context and run/execute options can override it.
`data` contains descriptors plus values. `dataComplete`, `omittedCount`, and
`dataOmitted` explain omissions; at most 25 omitted descriptors are included.
The budget includes part descriptors and values, independently of the small summary.
An optional inspection failure returns the summary with `dataError`.

For larger executions, open a consistent leased snapshot:

```js
const lease = await runner.openSnapshot(taskId);
try {
    let after;
    do {
        const page = await runner.listSnapshot(lease.id, { collection: 'data', after });
        for (const part of page.items) {
            // Select by entity, entityId and path before reading sensitive values.
            if (part.entity === 'task' && part.path.join('.') === 'result') {
                const result = await runner.readValue(lease.id, part.id);
                await useResult(result);
            }
        }
        after = page.next;
    } while (after);
} finally {
    await runner.closeSnapshot(lease.id);
}
```

`listSnapshot` defaults to `collection: 'jobs'`, 25 entries per page, with a maximum
of 100. Job entries contain states and counts. Data descriptors identify the owning
task/job, field path, encoded size, SHA-256, and value kind. Cursors and part IDs
belong to that snapshot. `readValue` reconstructs one bounded JSON value. For byte
streaming, call `readSnapshot(snapshotId, partId, { offset, maxBytes })`; it returns
canonical UTF-8 JSON as base64, up to 65,536 decoded bytes, plus `nextOffset`.
Decode UTF-8 across page boundaries because a character may span chunks.

`preview` returns a summary and a snapshot lease without admitting an execution.
For request or event input, inspect the prepared request in the snapshot. For
result input, inspect the policy decisions and planned outputs. Close the
snapshot when finished.

Snapshot creation atomically captures task/job metadata and pins immutable values.
Later cancellation, settlement, or live-record retirement cannot change that view.
Reads renew its idle lease. Snapshots are namespace scoped; HTTP/MCP also enforce
the captured flow. Closing or expiry makes reads unavailable. Maintenance reclaims
expired sessions and unreferenced values in bounded batches.

## Limits and storage

`limits.maxBytes` defaults to 1 MiB and can increase through 64 MiB per logical
application value: input form, validation/context, normalized request/result, policy
decision, outgoing payload, receipt body, or completion evidence. JSON is plain,
finite, acyclic data with at most 500,000 nodes and depth 100 per value. Composing
an execution from valid values does not apply that value limit to the whole record.
Generated plans are bounded to 64 MiB; metadata and retained diagnostics to 64 KiB.
Diagnostic origin annotations share that budget. History entries whose details exceed it retain
their code and disposition with `detailsUnavailable: true`; the originating job keeps its own
diagnostic within the same limit. Oversized annotations are summarized before terminal settlement.
Evaluation reconciliation reasons use a separate 64 KiB JSON budget.
Configuration files have an independent 4 MiB limit. Transport limits also apply.
Connector schema 4 preserves the evaluator's result, including its own schema
version. Provider request limits and Connector per-value limits apply independently.
Submission, operation and process protocol wrappers are captured separately from application
values. Their full wire messages still obey the transport byte limit. Source and runtime
identity hashing preserve canonical content without charging wrapper depth to captured values.

Built-in stores keep canonical JSON in immutable 64 KiB chunks. Identical values
can share storage within a namespace. If cleanup has started removing a value,
submitting identical content stores a complete new copy.

On PostgreSQL, reading a job or aggregation group can briefly delay updates to
that record. The store protects the selected evidence until the read finishes.
Aggregation callbacks run after the read transaction closes. A client streaming
a snapshot holds a lease without keeping database row locks open for the transfer.

Transfer defaults are `maxTransfers: 16` active snapshot/import sessions per
namespace, `transferIdleMs: 300000`, and `maxTransferBytes: 1073741824` wire bytes
per transfer. Completed import sessions retain their slot until closed or expired.
Raise these store limits explicitly for an application's workload. The idle lease
is renewable; it is separate from HTTP response and source-processing budgets.

## Saved model evidence

Keep the original request and the complete result, including `meta`. Choose
a flow that accepts `result` and trusts the original provider and model.
When the flow relies on a direct decision or extraction evaluator for validation,
submit both values together. For example, given `originalRequest` and `savedResult`
from a previous evaluation, use this submission with the SDK or serialize it as
JSON for the CLI.

```js
const submission = {
    flow: 'review',
    kind: 'result',
    result: savedResult,
    validation: { request: originalRequest },
};
```

An explicit flow validator replaces the evaluator's saved-result checks.
Routed evaluators require one for result input. Check the saved envelope and
request against the provider and model rules your application trusts.

The direct decision adapter checks the saved [model metadata](https://github.com/Fayegram-AI/decision-bridge/blob/decision-bridge-v0.1.11/README.md#result-semantics)
against the original request and the destination evaluator's configuration.
Keep the requested, resolved and reported identifiers intact. An alias or a
service build label can differ from the model used for dispatch. Replacing
these values with a single identifier can invalidate the saved result.

The direct decision adapter and built-in extraction adapters require
`meta.modelOrigin` and `meta.resolvedModel`. Missing or inconsistent model
evidence causes `INVALID_SAVED_OUTPUT` during submission, import or reprocessing.
An origin of `default` must identify the provider's default selector. Changing
the destination model cannot supply missing evidence.

When the original request omitted `model`, [bind the original model](EVALUATORS.md#model-selection)
if the destination would select a different default or disallows the fallback
that supplied it. Preserve the original request and any explicit selector.

### Reusing an evaluation

| Goal | Operation | Effect |
| --- | --- | --- |
| Apply policies without delivering | `reprocess(taskId, { flow })` | Uses the saved result. The flow defaults to the original flow. |
| Send new deliveries | `redeliver(taskId, { flow })` | Requires an explicit destination and creates new delivery IDs. |
| Move evidence between stores | `importTask(stream, { flow })` | Admits a new root execution and can trigger destination deliveries. |
| Run inference again | `reevaluate(taskId, { flow })` | Requires a retained request and a flow that accepts `request`. |

The first three operations require a destination that accepts `result`. They
reuse the retained validation context and, when available, the normalized
request. Only `reevaluate` starts a new evaluation.

## Framed export and import

`exportTask(taskId, { signal })` streams byte chunks and owns the snapshot it opens.
Consume or write each chunk as it arrives. If you stop reading, break out of the
`for await` loop, call `return()` on the iterator, or abort the signal. Abort
initiates snapshot cleanup even while the consumer is paused.

`importTask(byteIterable, { flow, signal })` accepts a synchronous or asynchronous
iterable of byte chunks. Choose a destination flow that accepts `result` input.
Supply one complete archive with each frame appearing once in sequence. To retry a
file import, start again from the first frame. The runner
closes its stream-owned leases on completion or failure. If cleanup cannot reach
the store, the lease expires under `transferIdleMs`.

The wire format is newline-terminated canonical JSON frames with increasing `seq`:
one schema-v4 `header`, fragmented task/job `record` frames, unique value `chunk`
frames sorted by SHA-256 in code point order, and one `end` trailer. Value order is independent
of host locale and database collation. Each frame is at most 256 KiB; record/value
fragments carry at most 64 KiB decoded base64 data. Metadata uses value hashes
instead of physical storage IDs. A SHA-256 chain covers the ordered canonical
frames before the trailer; every value is separately size/hash checked. Missing,
reordered, conflicting, corrupt, oversized, or truncated input fails before admission.
Checksums detect alteration; they do not authenticate an archive's author.

If import reports an invalid value order, create a new archive with `exportTask` or a fresh
snapshot. Reordering existing frames invalidates the integrity chain.

Import admits the saved result as a new root execution. The destination validates
the result with the retained validation context and normalized request, when present.
The worker uses the destination flow's policies and connections to plan new work,
including deliveries. For validation alone, choose a result flow with no connections.
The archive checksum supplies a stable destination admission key for completion retries.

See [saved model evidence](#saved-model-evidence) when the original and
destination evaluators have different defaults.

MCP and JSON operation clients use explicit sessions. SDK callers can use the same
methods when they need to resume by cursor or retry an individual frame. The caller
owns these sessions and should close them even when an operation fails.

1. `openSnapshot(taskId)`, then `readExportFrames(snapshotId, { after, limit })`.
   Export pages default to one frame and allow at most eight. Repeating a cursor
   returns the same frames. Pass the returned `next` cursor as `after` until the
   page ends with the integrity trailer and `next` is `null`. Close with `closeSnapshot`.
2. Call `openImport({ flow })` and use the returned `id` as the transfer ID.
   Await `appendImport(transferId, frame)` for each frame in sequence. Its
   `nextSequence` identifies the next frame to send. When `verified` is true,
   call `finishImport(transferId)`. Every finish call, including a retry after
   completion, requires the verified trailer and the pinned destination revision.
   Close with `closeImport`, including on failure.

If an append reply is lost, resend the same frame with the same sequence number.
The store accepts an identical retry and rejects conflicting data. Overlapping
retries can finish in either order. Keep the highest `nextSequence` reported
for that session. SDK callers can check the current expiry by reading
`expiresAt` from `await runner.describeImport(transferId)`.

Verified sessions retain their admitted execution and deduplication identity through finish
retries, including a failed completion write. Matching sessions share that protection until all
are closed or expire. Completed sessions also retain their execution while active, so a repeated
finish can return the same task. Closing or expiry releases this retention and prevents a stale
validation from admitting new work for that session.

HTTP exposes `GET /tasks/:id/export` and administrative `POST /tasks/import` as
NDJSON streams. The endpoint binds the destination flow. JSON inspection/session
operations use `POST /operations/:action`. Authentication, Host/Origin policy,
authorization callbacks, namespace/flow restrictions, cancellation, and response
backpressure apply to these endpoints. HTTP `replyTimeoutMs` bounds each complete
transfer and defaults to 10 seconds; configure a suitable budget for large archives.

The CLI writes `export ID` directly to stdout and reads `import --flow NAME` from
`--input FILE` or stdin. CLI `--reply raw` and `--reply final --policy NAME` read the
selected value through a snapshot. Ordinary report output remains a summary.

## Schema boundary

Use `schemaVersion: 4` for configuration, reports, process envelopes, stored tasks
and transfer headers. Runners and stores expose this version in their
[capabilities](INTEGRATIONS.md#store-extension-contracts). Import and reprocessing
apply the destination's [saved-result checks](#saved-model-evidence).

SQLite and PostgreSQL stores manage tables and indexes with the `dbc4_` prefix.
Reserve those names for the Connector. A namespace separates work within these
tables. Workers sharing a namespace need [matching flow revisions](NODE.md#workers-in-a-shared-namespace).
