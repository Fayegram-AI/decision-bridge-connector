# Decision Bridge Connectors

Use Decision Bridge Connectors to evaluate requests, apply your application's policies,
and send results to APIs, scripts, AI tools, queues, files, or callbacks. A named flow
defines the inputs it accepts and what each destination receives.

Embed the SDK in your application, run a flow from the CLI, or start a service
to receive events and process queued work. The [offline example](#run-the-offline-example)
runs without provider credentials.

Node features require Node 22.17 or later. Windows spool sources also require libuv 1.51 or
later, included in Node 22.17 and Node 24.2. See [spool runtime requirements](docs/NODE.md#spool-sources).

Built-in evaluators use [Decision Bridge](https://github.com/Fayegram-AI/decision-bridge)
for provider calls. Custom evaluators can call
external decision services or rules engines directly. See
[evaluators and provider routing](docs/EVALUATORS.md) for contracts and selection behavior.

## Installation

Install [Decision Bridge Connectors from npm](https://www.npmjs.com/package/@fayegram-ai/decision-bridge-connectors/v/0.1.4)
in the application that will use the SDK or CLI.

```sh
npm install @fayegram-ai/decision-bridge-connectors@0.1.4
npx decision-bridge-connectors --help
```

The package includes Decision Bridge 0.1.11 as a dependency. Memory storage needs no database setup.
Set `schemaVersion` to `4` in Node configuration files. See
[storage and transfer requirements](docs/DATA.md#schema-boundary) and [model selection](docs/EVALUATORS.md#model-selection).
For adapters that require additional packages, see the
[supported peer versions](docs/INTEGRATIONS.md#optional-dependencies-and-ownership).
Browse the [0.1.4 guides](https://github.com/Fayegram-AI/decision-bridge-connector/blob/v0.1.4/docs/README.md).

## Choose the input and output independently

| Input | Processing |
| --- | --- |
| `request` | Validate and evaluate a request with the flow's configured evaluator. |
| `event` | Map an event through the flow template, then evaluate. |
| `result` | Validate existing evidence and apply policies without inference. |

For a result-only flow, set `inputs: ['result']` and register a validator as in
the [embedded example](#embedded-sdk). To validate a saved Decision Bridge result
with a direct evaluator, include the [original request](docs/DATA.md#saved-model-evidence).

Each outgoing connection selects a condition and a payload. For example, send every
successful result to an audit log, send accepted decisions to an action endpoint,
and route decisions that need review to a separate queue. A policy can also abstain.

Payloads are `raw-result`, `final-decision`, `final-decision-with-result`, `failure`, or `report`.
Conditions are `evaluation.succeeded`, `decision.accepted`, `decision.review`,
`decision.abstained`, `failure`, or `always`. Final decision payloads and decision conditions
require a named policy. Projections, bounded transforms, encoding, and optional output schemas
adapt the selected payload to each recipient. Caller replies have separate selection and state.

## Run the offline example

Run the commands below from the application directory where you installed the package.
The first command copies the examples into a new `connector-examples` directory.
Choose a different directory if that name is already in use.

```sh
node --input-type=module -e "import { cp } from 'node:fs/promises'; await cp('node_modules/@fayegram-ai/decision-bridge-connectors/examples', 'connector-examples', { recursive: true, force: false, errorOnExist: true });"
npx decision-bridge-connectors preview --config connector-examples/offline.config.json --input connector-examples/task.json
npx decision-bridge-connectors run --config connector-examples/offline.config.json --input connector-examples/task.json
npx decision-bridge-connectors run --config connector-examples/offline.config.json --input connector-examples/decision-task.json --reply final --policy action
npx decision-bridge-connectors batch --config connector-examples/offline.config.json --input connector-examples/events.jsonl
```

The example stores its state in `connector-examples/state.sqlite` and writes
deliveries to `connector-examples/out/`.

| Command and input | What to expect |
| --- | --- |
| `preview` with `task.json` | Saves a preview snapshot without running the evaluator or sending output. |
| `run` with `task.json` | Writes an audit file with `answers.ready.noul` of `0.8` and a review file with `decision.status` of `review`. The `action` policy requires at least `0.95` for acceptance. |
| `run` with `decision-task.json` | Applies the same policy to a saved result of `0.98` and returns an `accepted` decision without inference. |
| `batch` with `events.jsonl` | Processes two events and prints one JSON reply per line. |

The sample validator checks the shape of a saved result. Use a validator that also
checks the evidence your application trusts. The inputs include idempotency keys,
so repeating a command can return an existing execution.

## Embedded SDK

Save this example as `evidence.mjs` in the application directory and run `node evidence.mjs`.

```js
import { createRunner, createCallbackConnector, ConnectorError } from '@fayegram-ai/decision-bridge-connectors';

const runner = createRunner({
    validators: {
        evidence: {
            revision: '1',
            validate(value) {
                if (typeof value?.verified !== 'boolean') {
                    throw new ConnectorError('INVALID_RESULT', 'Expected a boolean verified field.');
                }
                return value;
            },
        },
    },
    connectors: {
        audit: createCallbackConnector(payload => {
            console.log('Audit received:', JSON.stringify(payload));
            return { status: 'acknowledged' };
        }),
    },
    flows: {
        evidence: {
            revision: '1', inputs: ['result'], validator: 'evidence',
            connections: [{ id: 'audit', connector: 'audit', when: 'evaluation.succeeded', payload: 'raw-result' }],
        },
    },
});

try {
    const report = await runner.run({ flow: 'evidence', kind: 'result', result: { verified: true } });
    console.log(report.status, report.deliveryCounts);
} finally {
    await runner.close();
}
```

The callback prints `{"verified":true}`. The run reports `completed` with one
acknowledged delivery. To perform inference, register `decisionEvaluator(bridge)`,
`extractionEvaluator(provider)`, or a routed evaluator. Configure `store` for
durability. The default memory store is process-local.

To send the evidence to a webhook, use `createHttpConnector` from the same package
entry point. See [HTTP delivery](docs/INTEGRATIONS.md#http-delivery) for a complete
example, redirect handling, and browser access requirements.

## Deployment and extension

| Profile | Store | Use |
| --- | --- | --- |
| Embedded | Memory, SQLite, or PostgreSQL | Application-owned pipeline using the SDK and an appropriate store. |
| Local service | SQLite WAL | Multiple processes on one host and one local database file. |
| Distributed service | PostgreSQL | Shared namespace, leases, quotas, and fenced commits across hosts. |

The SDK root includes portable HTTP delivery. `/node` supplies configuration, CLI/service hosting, HTTP listeners, files,
and processes. `/sqlite`, `/postgres`, `/mcp`, `/redis`, `/live`, and `/testing` expose focused APIs.
Install optional `pg`, `redis`, and `@modelcontextprotocol/sdk` peers only for integrations you use.
Custom incoming/outgoing connectors, evaluators, validators, policies, transforms, and stores
register through a versioned extension contract.

The default memory store requires no database setup and lasts for one process. SQLite and
PostgreSQL retain execution state across restarts; retention and cleanup still apply. Storage
tracks tasks, evidence, jobs, attempts, and receipts. See [store choice and retention](docs/DATA.md#store-choice-and-retention).

Workers write results and delivery plans to the configured store before dispatch. Retryable
definite failures can retry within their budgets; local validation and encoding rejections
settle without automatic retry.
An evaluation with an uncertain provider outcome stays `unknown` until an operator supplies
evidence. A delivery with uncertain acceptance can retry automatically only when its connector
declares idempotency and the connection opts in. A receipt records acceptance separately from
downstream completion. See [state and recovery](docs/ARCHITECTURE.md#state-and-recovery).

The [documentation index](docs/README.md) covers evaluator selection, storage, policies,
transports, and service hosting.

## Report a problem

Report bugs in the [Connector issue tracker](https://github.com/Fayegram-AI/decision-bridge-connector/issues).
Include the Connector version, runtime version, and a minimal example using synthetic data.
Keep database files and execution exports private. They can contain requests, results,
and delivery payloads. Remove credentials, authorization headers, and sensitive data
from any logs you share.

## License

The SDK, CLI, and bundled documentation are distributed under the [MIT License](LICENSE).
