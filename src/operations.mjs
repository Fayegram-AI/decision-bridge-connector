import { DecisionError, validateResult } from '@fayegram-ai/decision-bridge';
import { CloudflareExtractionProvider, OpenRouterExtractionProvider } from '@fayegram-ai/decision-bridge/extraction';
import { modelId, validModelOrigin, validateModelEvidence } from './decision-evidence.mjs';
import { assert, freeze, identifier, isRecord, keysOnly, snapshot, validateSignal } from './util.mjs';

// Internal identity map. A provider name or flow option cannot enable a worker preflight.
const directCloudflareProviders = new WeakMap();
const cloudflarePrototype = CloudflareExtractionProvider.prototype;
const { validate: validateCloudflare, extract: extractCloudflare } = cloudflarePrototype;
const extractionValidators = new Map([cloudflarePrototype, OpenRouterExtractionProvider.prototype]
    .map(({ validateResult, validate }) => [validateResult, validate]));

export function inheritExtractionPreflight(source, configured) {
  const provider = directCloudflareProviders.get(source);
  if (provider) directCloudflareProviders.set(configured, provider);
}

export function directCloudflarePreflight(evaluator) {
  const provider = directCloudflareProviders.get(evaluator);
  if (!provider) return;
  return request => {
    try { validateCloudflare.call(provider, request); }
    catch (error) {
      // Cloudflare validation checks the receiver before it can raise a DecisionError.
      // Inspect descriptors to avoid calling a host getter before recording invocation.
      if (error instanceof DecisionError && Object.getPrototypeOf(provider) === cloudflarePrototype &&
          !Object.hasOwn(provider, 'validate') && !Object.hasOwn(provider, 'extract') &&
          Object.getOwnPropertyDescriptor(cloudflarePrototype, 'validate')?.value === validateCloudflare &&
          Object.getOwnPropertyDescriptor(cloudflarePrototype, 'extract')?.value === extractCloudflare) throw error;
    }
  };
}

function routingOptions(options) {
  keysOnly(options, ['route', 'candidates', 'labels', 'routingDescription', 'onAmbiguity', 'clarify', 'signal', 'timeoutMs'], 'Routing call options');
  assert(Object.getOwnPropertySymbols(options).length === 0 &&
    Object.values(Object.getOwnPropertyDescriptors(options)).every(descriptor => descriptor.enumerable && 'value' in descriptor),
  'Routing call options cannot contain symbols or accessors.');
  const { signal, onAmbiguity, ...settings } = options;
  validateSignal(signal);
  assert(onAmbiguity === undefined || typeof onAmbiguity === 'function', 'onAmbiguity must be a function.');
  // Bridge applies defaults to omitted and undefined top-level call settings alike.
  const json = Object.fromEntries(Object.entries(settings).filter(([, value]) => value !== undefined));
  if (json.timeoutMs !== undefined) assert(Number.isSafeInteger(json.timeoutMs) && json.timeoutMs > 0 && json.timeoutMs <= 2147483647,
    'Invalid routing timeout.');
  // Clone configuration data while borrowing the explicit callback and signal.
  return Object.freeze({ ...freeze(snapshot(json)), ...(signal === undefined ? {} : { signal }),
    ...(onAmbiguity === undefined ? {} : { onAmbiguity }) });
}

function routingCall(configured, context = {}) {
  keysOnly(context, ['signal', 'timeoutMs'], 'Evaluator execution context');
  validateSignal(context.signal);
  if (context.timeoutMs !== undefined) assert(Number.isSafeInteger(context.timeoutMs) && context.timeoutMs > 0 && context.timeoutMs <= 2147483647,
    'Invalid evaluator timeout.');
  const signal = configured.signal && context.signal ? AbortSignal.any([configured.signal, context.signal]) : configured.signal ?? context.signal;
  const timeoutMs = configured.timeoutMs === undefined ? context.timeoutMs : context.timeoutMs === undefined
    ? configured.timeoutMs : Math.min(configured.timeoutMs, context.timeoutMs);
  return { ...configured, ...(signal === undefined ? {} : { signal }), ...(timeoutMs === undefined ? {} : { timeoutMs }) };
}

export function decisionEvaluator(bridge, { revision = '1', validationOptions = {} } = {}) {
  assert(bridge && typeof bridge.evaluate === 'function' && typeof bridge.validate === 'function', 'A public Bridge or decision router is required.');
  const resolver = typeof validationOptions === 'function' ? validationOptions : null;
  const fixedPolicy = resolver ? null : snapshot(validationOptions);
  return Object.freeze({ operation: 'decision', revision: identifier(revision, 'Evaluator revision'),
    // Public preflight can canonicalize model aliases. Dispatch the original
    // snapshot so Bridge can preserve the caller's requested model provenance.
    validate(request) { bridge.validate(request); return request; },
    execute: (request, options) => bridge.evaluate(request, options),
    validateSaved(result, request) {
      const resolved = bridge.validate(request);
      // Reuse the immutable validation result so model metadata does not count
      // against the application request limit.
      const selected = resolver ? resolver(resolved) : fixedPolicy;
      if (selected && typeof selected.then === 'function') {
        Promise.resolve(selected).catch(() => {});
        assert(false, 'Result validation options must be resolved synchronously.');
      }
      const policy = snapshot(selected);
      const checked = validateResult(result, request.questions, policy);
      const metadata = checked.meta;
      const valid = (condition, message) => assert(condition, message, 'INVALID_SAVED_OUTPUT');
      valid(isRecord(metadata) && metadata.providerKind === bridge.providerKind && metadata.provider === bridge.provider,
        'Saved result provenance does not match its configured evaluator.');
      valid(modelId(metadata.requestedModel) && metadata.requestedModel === resolved.model &&
        typeof metadata.probabilitySource === 'string' && metadata.probabilitySource.trim().length > 0,
        'Saved decision model or probability provenance is invalid.');
      valid(typeof metadata.bridgeVersion === 'string' && metadata.bridgeVersion.length > 0 &&
        Number.isSafeInteger(metadata.schemaVersion) && metadata.schemaVersion >= 1,
      'Saved decision version metadata is invalid.');
      validateModelEvidence(checked, request, bridge);
      valid(['totalDurationMs', 'observerDurationMs'].every(key => typeof metadata[key] === 'number' && metadata[key] >= 0) &&
        Array.isArray(metadata.observerFailures) && metadata.observerFailures.every(name => typeof name === 'string'),
      'Saved decision observation metadata is invalid.');
      if (metadata.confidenceSource !== undefined) valid(typeof metadata.confidenceSource === 'string' && metadata.confidenceSource.trim().length > 0,
        'Saved confidence provenance is invalid.');
      if (bridge.providerKind === 'generative') valid(metadata.probabilitySource === 'elicited' && metadata.confidenceSource === 'unavailable' &&
        Object.values(checked.answers).every(answer => !Object.hasOwn(answer, 'confidence')),
      'Generative saved results must preserve elicited probabilities without native confidence.');
      return checked;
    } });
}

export function routedDecisionEvaluator(router, { revision = '1', callOptions = {} } = {}) {
  assert(router && typeof router.evaluate === 'function' && typeof router.inspect === 'function', 'A public decision router is required.');
  const configured = routingOptions(callOptions);
  return Object.freeze({ operation: 'decision', revision: identifier(revision, 'Evaluator revision'),
    validate(request) { router.inspect(request, configured); return request; },
    execute: (request, options) => router.evaluate(request, routingCall(configured, options)) });
}

/** Check native extraction evidence against the destination's model policy.
 * The provider's result validator has already checked the original request. */
function validateExtractionEvidence(provider, saved, request) {
    if (!['cloudflare-extraction', 'openrouter-extraction'].includes(saved?.meta?.provider)) return;
    const { modelOrigin, requestedModel, resolvedModel, modelSource, reportedModel } = saved.meta;
    assert(validModelOrigin(saved.meta) && modelId(requestedModel) && modelId(resolvedModel) &&
        modelSource === 'reported' && modelId(reportedModel) && reportedModel === saved.extraction.model,
        'Invalid extraction model evidence.');
    if (saved.meta.provider === 'cloudflare-extraction') {
        assert(Object.values(request.fields).every(field => field.type !== 'forecast' || field.horizon !== undefined),
            'Clairic forecasts require a horizon.');
    }
    const explicit = modelOrigin === 'request';
    const supplied = Object.hasOwn(request, 'model');
    if (explicit) assert(supplied, 'Missing extraction request selector.');
    // A preflight snapshot may contain a model filled in by the provider. Do
    // not turn that selector into permission to use a disabled fallback.
    const { model, ...original } = request;
    if (supplied && !explicit) provider.validateResult(saved, original);
    const validate = extractionValidators.get(provider.validateResult);
    const direct = validate && provider.validate === validate;
    // Native clients can resolve the selector without reserializing archived
    // media. Give wrappers their own request shape for synchronous preflight.
    const input = direct ? { ...(explicit ? { model } : {}), state: 'text', fields: { value: { type: 'text' } } }
        : explicit ? request : original;
    try {
        assert(provider.validate(input).model === resolvedModel, 'Saved extraction model conflicts with the provider.');
    } catch (error) {
        // Model selection precedes wire sizing. A tighter dispatch budget
        // alone cannot invalidate an otherwise valid offline result.
        if (!(error instanceof DecisionError && error.code === 'REQUEST_TOO_LARGE')) throw error;
    }
}

export function extractionEvaluator(provider, { revision = '1' } = {}) {
  const { extract, validate } = provider ?? {};
  assert(typeof extract === 'function' && typeof validate === 'function' && typeof provider.validateResult === 'function', 'A public extraction provider is required.');
  const evaluator = Object.freeze({ operation: 'extraction', revision: identifier(revision, 'Evaluator revision'),
    validate(request) { provider.validate(request); return request; },
    execute: (request, { signal }) => provider.extract(request, { signal }),
    validateSaved(result, request) {
      try {
        const saved = snapshot(provider.validateResult(result, request));
        validateExtractionEvidence(provider, saved, request);
        return freeze(saved);
      }
      catch { assert(false, 'Saved extraction output or provenance is invalid.', 'INVALID_SAVED_OUTPUT'); }
    } });
  if (validate === validateCloudflare && extract === extractCloudflare) directCloudflareProviders.set(evaluator, provider);
  return evaluator;
}

export function routedExtractionEvaluator(router, { revision = '1', callOptions = {} } = {}) {
  assert(router && typeof router.extract === 'function' && typeof router.inspect === 'function', 'A public extraction router is required.');
  const configured = routingOptions(callOptions);
  return Object.freeze({ operation: 'extraction', revision: identifier(revision, 'Evaluator revision'),
    validate(request) { router.inspect(request, configured); return request; },
    execute: (request, options) => router.extract(request, routingCall(configured, options)) });
}

export function createCallbackConnector(send, { name = 'callback', revision = '1', idempotent = false,
  acknowledgement = 'accepted' } = {}) {
  assert(typeof send === 'function', 'A connector callback is required.');
  identifier(name, 'Connector name'); identifier(revision, 'Connector revision');
  assert(typeof idempotent === 'boolean', 'idempotent must be boolean.');
  assert(['none', 'accepted', 'completed'].includes(acknowledgement), 'Invalid acknowledgement capability.');
  return Object.freeze({ name, revision, capabilities: freeze({ direction: 'outgoing', runtime: 'portable', acknowledgement,
    idempotent }), send });
}
