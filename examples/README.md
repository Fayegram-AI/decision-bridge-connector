# Examples

Start with the [offline quickstart](../README.md#run-the-offline-example) to copy the
examples into `connector-examples/` in your application. Run the CLI from that
application directory. For example, preview a request without sending any output.

```sh
npx decision-bridge-connectors preview --config connector-examples/offline.config.json --input connector-examples/task.json
```

For incoming connections and background workers, run
`npx decision-bridge-connectors serve --config FILE`. Stop with Ctrl+C.
The examples resolve SQLite filenames, file output directories, and extension modules relative
to their configuration file. CLI `--config` and `--input` paths are relative to the directory
where you run the command.
Use the same [persistent store](../docs/DATA.md#store-choice-and-retention) across
commands that share execution state. Omitting `store` selects process-local memory.

The Jev and Gemini examples call the configured provider. Supply credentials through
the named environment variables. Install the [optional dependencies](../docs/INTEGRATIONS.md#optional-dependencies-and-ownership)
for MCP, Redis or PostgreSQL before using those examples.

| Example | Requirements and use |
| --- | --- |
| `offline.config.json` | Use `run` for `task.json` and `decision-task.json`. Use `batch` for `events.jsonl`. No provider credentials are required. |
| `jev.config.json` | Set `JEV_API_KEY` for this example's explicit `$env` reference. Submit a `request` to the `evaluate` flow. To use [default credential discovery](../docs/NODE.md#configuration), remove the `apiKey` setting. |
| `gemini.config.json` | Set `DECISION_BRIDGE_GEMINI_API_KEY` and run `gemini-task.json` for a native Gemini decision. The evaluator is unbound. Omit `request.model` for the default or choose a [compatible model](../docs/EVALUATORS.md#model-selection). |
| `http.config.json` | `CONNECTOR_TOKEN`; POST `{"caseId":"example"}` to `http://127.0.0.1:8787/tasks` with Bearer authentication. |
| `mcp.config.json` | Optional MCP SDK peer; configure an MCP client to launch `decision-bridge-connectors serve --config PATH`. Stdio is reserved for protocol traffic. |
| `redis.config.json` | Set `REDIS_URL`. Use `XADD` to write a JSON object to the `payload` field on `decisions:input`, then read `decisions:output`. |
| `postgres.config.json` | Set `DATABASE_URL`, `WORKFLOW_URL` and `CONNECTOR_TOKEN`. Run `serve` with `--role ingress` in one process and `--role worker` in the others using the same configuration. Accepted decisions go to `WORKFLOW_URL`. |
| `custom-connector.mjs` | Register as an outgoing extension with `options.url`; wraps evidence in a workflow envelope. |
| `process-receiver.mjs` | Configure a process connector with the Node executable, this script's absolute path in `args`, and a local placement label. |
| `recovery.mjs` | Run `node connector-examples/recovery.mjs PATH` with the configuration for your store. It recovers expired leases and lists up to 25 active tasks. See [state and recovery](../docs/ARCHITECTURE.md#state-and-recovery) for unknown outcomes. |

The offline evaluator returns deterministic sample data. To obtain model evidence,
configure a provider-backed evaluator. Schema validation checks the shape of the data.
Your application must establish its authenticity. The example thresholds are illustrative.
Custom evaluators can call an external service directly. Registering several does not select
among them automatically; see [evaluator contracts and routing](../docs/EVALUATORS.md).
