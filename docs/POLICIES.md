# Mapping, application policy, and explicit aggregation

These portable APIs accept JSON configuration and run without Node-specific imports.
Built-in projections and conditions do not execute expressions as JavaScript. Trusted
module extensions are separately registered. `runner.ready` validates flow templates
and policies before admission, then each execution snapshots its configuration.

## Request templates and projections

`mapRequest(event, template)` maps an external event into a request. A template has
an optional `id`, a required printable `revision`, and a `request` projection.

```js
import { mapRequest } from '@fayegram-ai/decision-bridge-connectors';

const template = {
    id: 'failure-triage',
    revision: '1',
    request: {
        state: { log: { $path: 'detail.log' } },
        questions: {
            $literal: {
                route: {
                    type: 'choice',
                    instructions: 'Classify the failure using only the evidence.',
                    criteria: {
                        dependency: 'A required dependency is missing.',
                        assertion: 'An assertion failed.',
                        unknown: 'The evidence does not establish a category.',
                    },
                },
            },
        },
    },
};

const request = mapRequest({ detail: { log: 'Dependency missing.' } }, template);
```

`mapRequest` returns a request object without calling a provider. Include every
required question in the projection. The selected evaluator checks the request
against the provider's capabilities. Keep task IDs, correlation, source identities
and template revisions outside the Decision Bridge request.

For a flow, set `template` to the request projection itself, such as the `request`
member of the standalone template above. A flow projection can produce any JSON
value that its evaluator accepts. See [evaluators](EVALUATORS.md).

`project(value, specification)` uses the same language for outgoing payloads:

| Specification | Behavior |
| --- | --- |
| `{ "$path": "answers.route.choice" }` | Select a field; missing fields fail. |
| `{ "$path": "/answers/route/choice" }` | Use JSON Pointer; `~0` and `~1` escape `~` and `/`. |
| `{ "$path": "$" }` or `{ "$path": "" }` | Select the entire input. |
| `{ "$path": "optional", "required": false }` | Use JSON `null` if the field is absent. |
| `{ "$path": "optional", "default": { "value": 0 } }` | Use the literal default only when absent; existing `null` is preserved. |
| `{ "$literal": { "$path": "ordinary data" } }` | Preserve an entire literal value without interpreting its members. |
| Other objects and arrays | Recursively construct an output object or array. |
| String, number, boolean, or null | Copy the literal value. |

Dollar-prefixed object keys require `$literal` unless they are documented
projection directives. Property traversal rejects prototype-related segments.
Functions, accessors, sparse arrays, cycles, and lossy JSON values are rejected.
Outputs are copied and deeply frozen. Projection paths operate on the selected
payload, so a `raw-result` connection uses `answers.route.choice`, while a
`final-decision-with-result` connection uses `result.answers.route.choice`.

Outgoing payload selection is independent of SDK report formatting. A connection
with `payload: 'report'` receives `{ taskId, evaluationId, policies, errors, result }`.
The payload can contain application data. The outgoing value limit, projections
and transforms apply to it. See [inspection](DATA.md#summaries-and-data-parts)
for SDK summaries and `includeData` options.

## Application decisions

`applyPolicy(result, policy, { operation = 'decision', correlation, questionRevision })`
returns an immutable decision. Supply a result checked by your evaluator or
saved-result validator. The decision records the policy revision, status and
`reasons` for that status.

A policy has a required `revision`, optional `id`, optional `abstain`, `review`,
and `accept` conditions, optional `otherwise`, and optional `outcome` projection.
Matching rules have explicit precedence: **abstain, then review, then accept**.
If no rule matches, the default is `abstained`; `otherwise: 'review'` is also
supported. An outcome projection is evaluated only for an accepted decision.
There is no default acceptance and no `otherwise: 'accepted'` setting.

Optional `correlation` JSON and a printable `questionRevision` are copied into
every decision disposition. The runner supplies the admitted `correlationId` as
`correlation` and the explicit `questionRevision`. Flow defaults, locks, and override
permissions govern these fields. They remain outside the bridge request.

This example uses a synthetic answer to the `route` question above. It shows
only the fields the policy reads.

```js
import { applyPolicy } from '@fayegram-ai/decision-bridge-connectors';

const policy = {
    id: 'failure-triage',
    revision: '1',
    abstain: { question: 'route', type: 'choice', value: 'unknown' },
    accept: {
        question: 'route', type: 'choice',
        minProbability: 0.90, minMargin: 0.20,
        abstainOptions: ['unknown'],
    },
    otherwise: 'review',
    outcome: { route: { $path: 'answers.route.choice' } },
};
const decision = applyPolicy({
    meta: { providerKind: 'decision', probabilitySource: 'native' },
    answers: {
        route: {
            type: 'choice', choice: 'dependency',
            probabilities: { dependency: 0.95, assertion: 0.04, unknown: 0.01 },
        },
    },
}, policy);
```

The selected probability is `0.95` and the margin over the next choice is
`0.91`. Both exceed the thresholds, so `decision.status` is `accepted` and
`decision.outcome.route` is `dependency`. Choose thresholds using your
application's evaluation data and requirements.

The raw result is preserved. A valid but uncertain answer produces review or
abstention according to policy; malformed policy, missing questions, incompatible
types, or failed outcome projections produce a policy-stage operational error.
For an eligible probability source, the policy checks every referenced condition.
A missing question produces an error even if another condition matches.

### Conditions

Conditions combine using `{ all: [...] }`, `{ any: [...] }`, or `{ not: condition }`.
`all` and `any` require nonempty arrays. Each leaf must specify a comparison.

| Question type | Available comparisons |
| --- | --- |
| `choice` | `value` equals the selected typed value; `minProbability` bounds its probability; `minMargin` bounds its margin over the runner-up; `abstainOptions` excludes listed selections from that predicate. |
| `noul` | Inclusive `min` and/or `max` bounds on the probability. |
| `score` | Inclusive `min` and/or `max` bounds on the rubric score; paired `atLeastLevel` and `minMass` bound the probability mass at or above a rubric level. |
| `box` | `minConfidence`, if supplied by the provider; a normalized `region` with `relation: 'inside'` or `'intersects'`. `inside` is the default. Intersections must have positive area. |

Choice values retain their primitive type: boolean `true` and string `"true"` are
different values. Unknown `value` or `abstainOptions` entries are configuration
mismatches at evaluation. `abstainOptions` is an exclusion on a choice predicate;
use a top-level `abstain` condition to produce the distinct abstained status.

Noul acceptance can establish either answer. For example, accepting `max: 0.10`
or `min: 0.90` with a review default creates a review band between the thresholds.
An accepted result below the lower threshold establishes the false answer; the
status `accepted` itself never means true.

Scores use rubric indices `0` through `N - 1`, not an implicit unit scale.
`atLeastLevel` accepts a nonnegative numeric index or an exact, unique label from
a labelled `scoreLevels` legend. Probability keys remain numeric index strings,
including for labelled rubrics. Text-only rubric descriptions cannot serve as
label identifiers. A score policy checks the legend/probability index structure and
score consistency; the originating evaluator owns validation against the request's
exact rubric and revision.

Box coordinates are normalized fractions. A returned box does not establish that
an object is present. Combine the geometry predicate with a separate presence
`noul` condition when presence matters:

```js
const accept = { all: [
  { question: 'present', type: 'noul', min: 0.95 },
  { question: 'target', type: 'box', minConfidence: 0.90,
    region: { top: 0, bottom: 1, left: 0, right: 0.5 }, relation: 'inside' },
] };
```

### Operation-specific and provenance rules

Extraction and Live retain their own payloads. Apply explicit path predicates,
such as `{ path: 'extraction.answers.amount.value', min: 10 }`, with the matching
`operation`. A path predicate supports `equals`, `min`, and `max`. Missing paths
are errors by default. For a field that is optional by its native contract,
explicitly set `missing: 'unmatched'`: an absent path then produces a false
predicate with a `missing: true` trace. The policy still checks all other
predicates. Existing numeric fields must be
finite numbers; an existing `null` or string is a type mismatch for `min`/`max`.
Equality compares JSON content. Question predicates are restricted to the
`decision` operation.

For example, a Live refusal can match an explicit refusal `abstain` rule while an
acceptance condition on optional native `probability` uses `missing: 'unmatched'`.
Every configured rule is still evaluated and checked. `missing` is available only
on path predicates, and only the literal value `'unmatched'` is supported.

Decision policies require `meta.providerKind` and `meta.probabilitySource`.
Generative results must retain `elicited` probabilities and cannot contain native
answer confidence. Optional `allowedProbabilitySources`, for example `['native']`,
produces an explicit abstained eligibility result when the source is not allowed.
Eligibility is checked after policy and provenance validation, before evaluating
result predicates. This lets a policy requiring native box confidence abstain on
an excluded generative result, which has no native confidence. An allowed source
must still provide every field its predicates require. This setting is available
only for decision operations.

Policies use probabilities as supplied. Validate [saved results](DATA.md#saved-model-evidence)
against the provider's probability precision before applying a policy. The direct
decision adapter can select that precision from the resolved request. If you
configure a flow validator, it takes over this check. Set the tolerance from
trusted provider settings and keep it independent of the submitted result.

### Custom result formats

Built-in decision policies require the answers and provenance described above,
including when their predicates use JSON paths. An external provider's arbitrary
JSON can instead be interpreted by a registered policy module. Configure the flow
profile as `{ type: 'module', name: 'external-policy', options: {} }`; register
`external-policy` in the SDK `policies` registry, or as a configured policy extension.
Its instance declares `revision` and
`execute(result, options, { signal })`, returning a policy decision with `status`
`accepted`, `review`, or `abstained`, a `reasons` array, and a nonempty string
`policyRevision`. Only `accepted` decisions can include an `outcome`. The runner
records the configured module revision and adds the evaluation and policy identities.
Saved-result validation remains the evaluator or
validator's responsibility; see [external evaluators](EVALUATORS.md#external-evaluators).

## Explicit fan-in

Use `createAggregator(rule)` to combine events from several sources in memory.
For example, collect a warehouse scan and a carrier update for the same order.
For groups that must survive restarts, use [durable aggregation](INCOMING.md#durable-aggregation).

```js
import { createAggregator } from '@fayegram-ai/decision-bridge-connectors';

const aggregator = createAggregator({
    id: 'order-dispatch', revision: '1',
    sources: ['warehouse', 'carrier'],
    key: 'correlationId',
    windowMs: 30_000,
    dedupeMs: 60_000,
    maxGroups: 1000, maxEvents: 10_000, maxBytes: 8 * 1024 * 1024,
    duplicate: 'ignore', late: 'reject', incomplete: 'emit',
});

const first = aggregator.add({
    source: 'warehouse', eventId: 'scan-123', correlationId: 'order-456',
    event: { packed: true },
});
const second = aggregator.add({
    source: 'carrier', eventId: 'pickup-123', correlationId: 'order-456',
    event: { collected: true },
});
console.log(first.status, second.status); // pending complete
```

Every configured source is required. Each group retains one current event per
source, ordered by the `sources` list when emitted. Envelopes accept `source` as
a string or `{ connector, eventId? }`, a required event ID, the `event`, and
optional `correlationId`, `causationId`, and `occurredAt` fields. A correlation path
must resolve to a nonempty string or finite number; numeric `1` and string `"1"`
are separate keys.

The window measures processing time from the first admitted event. `occurredAt`
is carried as source data and does not change window timing. The aggregator owns
no timer. Call `flush()` regularly to expire idle groups. To supply your own
clock, pass `{ now: epochMilliseconds }` to `add`, `flush` and `close`.
Backward wall-clock changes are clamped to the last observed time.

| API | Result |
| --- | --- |
| `add(envelope, { now? })` | `{ status, aggregate?, aggregateId?, reason?, expired }`; status is `pending`, `complete`, `duplicate`, or `late`. `expired` contains window outcomes discovered during this call. |
| `flush({ now? })` | Array of newly expired `incomplete` or `discarded` aggregates. |
| `inspect()` | Pending/tombstone counts, retained event IDs, serialized byte count, and window summaries. |
| `close({ now? })` | Emits unfinished outcomes once, releases state, and rejects future additions. |

Complete and expired aggregates carry the aggregation ID, rule revision,
correlation key, source/event identities, ordered evidence, missing source names,
and timing. Feed a `complete` aggregate into an explicitly configured task/template.
Check `missingSources` before using an `incomplete` outcome. A `discarded`
outcome reports that the window closed without emitting the group.

Duplicate behavior is explicit:

- `ignore` retains the first contribution from each source.
- `reject` throws for a repeated event ID or a second contribution from that source.
- `replace` replaces a source's contribution with a new event ID. A repeated event
  ID remains a duplicate and never reopens or updates a completed aggregate.

Reusing a retained source event ID under a different correlation key is an error.
Source event IDs must identify immutable source events; the aggregator recognizes
IDs and does not authenticate their content. The runner's task idempotency check remains
separate.

With `late: 'reject'`, a new event for a closed group is reported as `late` while
the tombstone exists. With `late: 'new-window'`, it starts a new generation; old
event IDs remain recognized during their retention period. `incomplete: 'emit'`
reports expired partial evidence as `incomplete`; the default `discard` reports it
as `discarded`.

`dedupeMs` defaults to `windowMs`. Completed groups release evidence and retain
source event ID tombstones for `dedupeMs` from completion; expired groups retain
them for `dedupeMs` from the deadline. Duplicate and late-event guarantees end when
tombstones expire, after `close()`, or when the process restarts. If events can
reappear later, use stable idempotency keys when submitting the resulting tasks.

`maxGroups` includes tombstones. `maxEvents` includes retained IDs from replacements
and completed groups. Events rejected, ignored as a second source contribution,
or reported as late are not admitted or retained. `maxBytes` bounds retained
serialized JSON, not JavaScript engine allocation overhead. Capacity exhaustion
rejects admission atomically and requires backpressure or expiry; it never
silently evicts a live deduplication record. A rejected admission also cannot
consume an expired aggregate's emission.
