# Connector documentation

Decision Bridge Connectors 0.1.4 provides an embeddable execution SDK, transport adapters,
and a CLI/service host. Configuration, persisted stores, summaries, process envelopes, and
transfers use schema version 4.

| Task | Guide |
| --- | --- |
| Start with an embedded flow or offline CLI example | [Package README](../README.md) |
| Send a result to a webhook in Node.js, a browser, or Cloudflare Workers | [HTTP delivery](INTEGRATIONS.md#http-delivery) |
| Understand execution ownership, guarantees, scheduling, and recovery | [Architecture](ARCHITECTURE.md) |
| Choose a Decision Bridge provider or an external evaluator | [Evaluators and routing](EVALUATORS.md) |
| Configure workers in a shared namespace | [Storage requirements](DATA.md#schema-boundary), [worker revisions](NODE.md#workers-in-a-shared-namespace) and [model selection](EVALUATORS.md#model-selection) |
| Configure Gemini for common media | [Gemini decisions](EVALUATORS.md#gemini-decisions-and-common-media) |
| Check queued extraction requests before dispatch | [Cloudflare extraction](EVALUATORS.md#cloudflare-extraction) |
| Choose persistence, inspect evidence, or transfer an execution | [Storage, inspection, and transfer](DATA.md) |
| Validate saved decisions and extractions | [Model evidence](DATA.md#saved-model-evidence) |
| Choose between reprocessing, redelivery and fresh inference | [Reusing an evaluation](DATA.md#reusing-an-evaluation) |
| Configure the CLI, workers, reload, or HTTP hosting | [Node CLI and service](NODE.md) |
| Receive tasks and correlate source contributions | [Incoming connections](INCOMING.md) |
| Map data, apply application policies, or use in-memory fan-in | [Policies and mappings](POLICIES.md) |
| Install integration peers or implement connectors, stores, and extensions | [Integration contracts](INTEGRATIONS.md) |
| Find example configuration requirements | [Examples](../examples/README.md) |
| Review version changes | [Changelog](../CHANGELOG.md) |

The SDK defaults to memory. Configure a persistent store to resume work across restarts.
Request and event flows name an evaluator. A result-only flow can use a validator alone.
To choose among several provider connections automatically, configure a routed evaluator
and a routing policy. Importing the SDK starts no listeners or workers.

## JSON schemas

| Package subpath | Validates |
| --- | --- |
| [`./config.schema.json`](../schemas/config.schema.json) | The shape of a Node configuration. Runner startup also checks flow bindings and initializes integrations. |
| [`./record.schema.json`](../schemas/record.schema.json) | An [execution summary](DATA.md#summaries-and-data-parts), such as `value` in a default [HTTP task response](NODE.md#http). |
