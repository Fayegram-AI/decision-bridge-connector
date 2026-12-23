# Evaluators and provider routing

An evaluator connects a flow to a decision service, rules engine, or other application
operation. It is separate from incoming/outgoing transport connectors and from the
application policies that decide whether an output should be delivered.

## Selection boundaries

| Selection | Authority |
| --- | --- |
| Flow | The SDK caller names `flow`; an incoming endpoint/source binds its permitted flow. |
| Request or event | The flow's `evaluator` names one registered instance. An event also requires a `template`. |
| Saved result | The flow's `validator` takes precedence over the evaluator's `validateSaved` method. |
| Provider/model inside an evaluator | The evaluator's configuration or an explicitly configured router. |
| Output recipients | The flow's connections and their conditions, policies, and projections. |

Set `inputs` to the kinds your flow accepts. Omitting it enables `request`, `event` and
`result` together, so the flow must satisfy all three requirements at startup. A flow with
`inputs: ['result']` and a validator can omit `evaluator` entirely. Registering multiple
evaluators does not automatically choose between them.

## Built-in Bridge adapters

Import the adapters from `@fayegram-ai/decision-bridge-connectors`. Pass the
client or router you created with the corresponding Decision Bridge factory.

| Adapter | Factory | Import the factory from |
| --- | --- | --- |
| `decisionEvaluator(bridge)` | `createBridge` | `@fayegram-ai/decision-bridge` |
| `extractionEvaluator(provider)` | `createExtractionProvider` | `@fayegram-ai/decision-bridge/extraction` |
| `routedDecisionEvaluator(router)` | `createDecisionRouter` | `@fayegram-ai/decision-bridge/routing` |
| `routedExtractionEvaluator(router)` | `createExtractionRouter` | `@fayegram-ai/decision-bridge/routing` |

The Node configuration layer constructs built-in evaluators from their trusted `options`.
Set the flow's `operation` to `extraction` for both direct and routed extraction.
The default flow operation is `decision`.

| Evaluator `type` | Provider selection in Node configuration |
| --- | --- |
| `decision` | Set `options.provider.type` to a native decision provider or a generative preset (`openai-compatible`, `anthropic` or `openrouter`). |
| `extraction` | Set `options.provider.type` to `cloudflare-extraction` or `openrouter-extraction`. |
| `routing` | Set `options.operation` to match the flow (default `decision`). Specify a native `config.type` on each concrete route. The router filters candidates by operation. |

For `decision` and `extraction`, `options` accepts only `provider` and an optional
`revision`. Put `model`, `fallbackModel` and `allowModelFallback` inside `options.provider`.
The runner rejects misplaced settings at startup.

Direct adapters implement `validateSaved`. Routed adapters require a separate
validator to accept saved results or [recover a successful evaluation](ARCHITECTURE.md#state-and-recovery).
Configure it before admitting work, even on a request-only flow that needs recovery.

Direct decision evaluators in Node configuration reuse the provider's validation
settings for saved results. When embedding `decisionEvaluator`, pass
`validationOptions: request => provider.getResultValidationOptions?.(request.model) ?? {}`
if the provider specifies a probability precision policy. A flow-level validator
takes over these checks. See [saved model evidence](DATA.md#saved-model-evidence).

See [credential configuration](NODE.md#configuration) for environment aliases
and control over which credentials a configured runner can read.

The `live` result validator and [Live controller integrations](INTEGRATIONS.md#live) handle
incoming native notifications separately from request evaluation.

### Provider requests on Cloudflare Workers

For evaluators using Decision Bridge's default HTTP transport, check that
[`fetch_redirect_error`](https://developers.cloudflare.com/workers/configuration/compatibility-flags/#reject-redirects-in-fetch)
is enabled. Direct Workers AI bindings and [Connector webhooks](INTEGRATIONS.md#http-delivery)
work without that flag.

## External evaluators

A registered evaluator declares an immutable nonempty `revision`, optional
`operation: 'decision'|'extraction'|'live'`, and `execute(request, { signal, timeoutMs })`.
An optional `validate(request)` can reject or normalize the request before admission.
It returns a replacement request or `undefined` to preserve the supplied value.

For example, an application can supply an authenticated external client:

```js
import { createRunner, ConnectorError } from '@fayegram-ai/decision-bridge-connectors';

export function createExternalRunner(client) {
    return createRunner({
        evaluators: {
            external: {
                revision: '1', operation: 'decision',
                validate(request) {
                    if (typeof request?.text !== 'string') {
                        throw new ConnectorError('INVALID_RESULT', 'A text request is required.');
                    }
                    return request;
                },
                async execute(request, { signal, timeoutMs }) {
                    const result = await client.decide(request, { signal, timeoutMs });
                    if (typeof result?.approved !== 'boolean') {
                        throw new ConnectorError('INVALID_RESULT', 'External result requires approved.');
                    }
                    return result;
                },
            },
        },
        flows: {
            review: { revision: '1', inputs: ['request'], evaluator: 'external' },
        },
    });
}
```

`client.decide` is application code; adapt the call to that client's API. The client remains
application-owned. This flow records the result and returns an execution summary. Add
connections for delivery, or use [snapshot inspection](DATA.md) to read the result.
The runner supplies cancellation and a remaining time budget. Honor both in the adapter;
an interrupted provider call can leave an unknown outcome requiring reconciliation.

Evaluator output must be bounded plain JSON under the [data limits](DATA.md#limits-and-storage).
The evaluator owns semantic validation of fresh responses; the runner checks JSON capture
and resource bounds. For saved results, the runner uses the flow's `validator` when
configured. Otherwise, it uses the evaluator's `validateSaved(result, request, context)`.
Replay and recovery supply the normalized evaluated request, including `null`. For a
result-only submission, `validateSaved` receives the caller's `validation.request`,
which can be any JSON value or `undefined`. Check its shape before reading fields.
Enable `inputs: ['result']` only with one of these saved-result validation contracts.

An external result can retain its own shape when delivered as `raw-result` or interpreted
by a custom policy module. To use the built-in decision policies, normalize it to the
expected answers and provenance contract. See [policy compatibility](POLICIES.md#custom-result-formats).
The `operation` label does not translate a provider's data or register it with a router.

For CLI/service use, an evaluator extension module exports a versioned factory whose
`create()` returns the evaluator instance. Register it through trusted configuration:

```json
{
    "schemaVersion": 4,
    "extensions": [
        { "kind": "evaluator", "name": "external", "module": "./external-evaluator.mjs" }
    ],
    "evaluators": { "assessment": { "type": "external", "options": {} } },
    "flows": {
        "review": { "revision": "1", "inputs": ["request"], "evaluator": "assessment" }
    }
}
```

The extension supplies `apiVersion`, `revision`, an options schema, and `create`; see
[extension registration](INTEGRATIONS.md#extension-registration). The
[offline evaluator](../examples/offline-extension.mjs) demonstrates the factory shape.
Module paths are relative to the configuration file. Provider credentials belong in
trusted client/configuration setup, outside submitted task data.

## Model selection

1. Specify `options.provider.type` for direct decision and extraction evaluators
   and `config.type` on concrete routes. For Cloudflare extraction, set the type
   to `cloudflare-extraction`.
2. Decide which calls need a fixed model. Set `options.provider.model` on a
   direct evaluator or `model` on a route to bind it. An explicit request must
   agree under that provider's alias rules. Omit the binding to let requests
   or individual batch rows choose a compatible model.
3. Check [provider defaults](https://github.com/Fayegram-AI/decision-bridge/blob/decision-bridge-v0.1.11/README.md#model-selectors)
   for requests that omit `model`. Before importing or reprocessing results,
   verify that they contain the [required model metadata](DATA.md#saved-model-evidence).
4. For native OpenRouter integrations that require the alpha endpoints, set
   `protocol: 'alpha'` explicitly in the [evaluator or route](#native-openrouter-and-extraction-contracts).

For a provider without a default, set `options.provider.fallbackModel` or the
route's `fallbackModel` to supply a model when the caller omits it. The
[fallback permission](NODE.md#configuration) controls that choice. Disabling it
leaves explicit selections and provider defaults available.

## Provider and model routing

Use a routed evaluator when a single flow should choose among compatible configured targets.
In the SDK, construct a router from `@fayegram-ai/decision-bridge/routing` and wrap it with
`routedDecisionEvaluator` or `routedExtractionEvaluator`. Their `callOptions` can set a
concrete `route`, narrow `candidates`, supply `labels`, and configure ambiguity callbacks.
The Node `routing` evaluator requires `options.routing.defaultRoute`.

For example, the following `options.routing` value binds a named route to
Gemini Decision 1. Set `inputs: ['request']` on the flow that uses this
`routing` evaluator. The provider reads its credentials from the runner environment.

```json
{
    "defaultRoute": "review",
    "routes": {
        "review": {
            "model": "gemini-decision-1",
            "config": { "type": "gemini-decisions" }
        }
    }
}
```

Set `model` and `fallbackModel` on the route alongside `config`.
Set `allowModelFallback` on the router.

For automatic selection, configure `options.routing.routes.auto`. See the
[Decision Bridge routing guide](https://github.com/Fayegram-AI/decision-bridge/blob/decision-bridge-v0.1.11/docs/guides/ROUTING.md)
for selection rules, catalog discovery and failover. Changing routing rules
can affect [which workers can claim pending jobs](ARCHITECTURE.md#identity-and-authority).

When the Node routing evaluator finds no eligible route before calling a model,
the execution can settle as `failed` with `NO_ELIGIBLE_ROUTE`. Check the error's
routing diagnostics for the candidate outcomes.

To include an external service in routing, adapt it to the router's provider
contract. You can also bind separate flows to different evaluators or implement
selection in a custom evaluator.

## Gemini decisions and common media

To run the [sample task](../examples/gemini-task.json), [copy the examples](../README.md#run-the-offline-example)
and set `DECISION_BRIDGE_GEMINI_API_KEY`. The [configuration](../examples/gemini.config.json)
sets `options.provider.type` to `gemini-decisions` and reads the key through `$env`.

```sh
npx decision-bridge-connectors run --config connector-examples/gemini.config.json --input connector-examples/gemini-task.json
```

Place media inputs in the task's `request` using the
[Decision Bridge Gemini request format](https://github.com/Fayegram-AI/decision-bridge/blob/decision-bridge-v0.1.11/docs/guides/GEMINI_DECISIONS.md).
The CLI and [Connector storage limits](DATA.md#limits-and-storage) apply even
when the provider accepts larger requests.

## Native OpenRouter and extraction contracts

Set `options.provider.type` on a direct evaluator or `config.type` on a route.
Use `openrouter-decisions` for native decisions and `openrouter-extraction`
for extraction. The `openrouter` preset selects chat completions.

Set an explicit protocol at `options.provider.protocol` or `config.protocol`
if the connection requires one. See the [Decision Bridge OpenRouter guide](https://github.com/Fayegram-AI/decision-bridge/blob/decision-bridge-v0.1.11/docs/guides/OPENROUTER_NATIVE.md)
for protocol defaults and request formats.

For direct extraction, `extractionEvaluator(provider)` requires `extract` and
synchronous `validate(request)` and `validateResult(result, request)` methods.
Saved submissions and reprocessing check the original request against the
destination model binding and fallback permission without inference. If you wrap
a built-in provider, preserve both validation methods and their return values.
Lowering `maxRequestBytes` limits new dispatches and still permits replay of
a larger saved request.

### Cloudflare extraction

Set the flow's `operation` and the evaluator's `type` to `extraction`.
Set `options.provider.type` to `cloudflare-extraction` on the direct evaluator.
Keep the `horizon` on each forecast field when submitting saved results.
See the [Decision Bridge extraction guide](https://github.com/Fayegram-AI/decision-bridge/blob/decision-bridge-v0.1.11/docs/guides/EXTRACTION.md)
for the contents of the task's `request`.

Configured direct Cloudflare evaluators check queued requests before the worker
records invocation. A rejection at this stage [fails the evaluation](ARCHITECTURE.md#state-and-recovery)
without calling the provider. For the same check in an embedded runner, pass
an unmodified `CloudflareExtractionProvider` from the same Decision Bridge
module instance the Connector uses to `extractionEvaluator`.
