/** Check saved model evidence after Decision Bridge validates the request and answers. */
import { assert } from './util.mjs';

const origins = new Set(['request', 'configuration', 'route', 'default', 'user-fallback', 'environment']);
const reportedDecisions = new Set(['typesafe', 'cloudflare-decisions', 'openai-decisions', 'openrouter-decisions']);
const generativePresets = new Set(['anthropic', 'openai-compatible', 'openrouter']);
const pinnedJev = /^jev-\d+\.\d+\.\d+$/;
const cloudflareId = id => id.replace(/^@cf\/cloudflare\//, '');
const openAIModel = 'gpt-6-luna';

// A destination may pin the original model for replay. Its binding cannot
// establish which selector the source provider uses as its intrinsic default.
const defaultSelectors = new Map([
    ['typesafe', 'jev-latest'],
    ['openai-decisions', 'default'],
    ['gemini-decisions', 'gemini-decision-2'],
    ['cloudflare-decisions', 'clef-2'],
    ['cloudflare-extraction', 'clairic'],
]);

export const modelId = value => typeof value === 'string' && value.trim().length > 0;

export function validModelOrigin({ modelOrigin, provider, requestedModel }, builtIn = true) {
    if (!origins.has(modelOrigin)) return false;
    return !builtIn || modelOrigin !== 'default' || defaultSelectors.get(provider) === requestedModel;
}

function check(condition) {
    assert(condition, 'Saved decision model metadata is inconsistent.', 'INVALID_SAVED_OUTPUT');
}

// Compare known service labels with the resolved model offline. A saved label
// is evidence about the original response and cannot select a provider or route.
function validateReport(provider, resolved, reported) {
    if (reported === undefined || provider === 'openrouter-decisions') return;
    const id = reported.trim();
    const gemini = id.replace(/^models\//, '').trim();
    const cloudflare = cloudflareId(id);
    if (['gemini-decision-1', 'gemini-decision-2'].includes(gemini)) {
        check(provider === 'gemini-decisions' && gemini === resolved);
    } else if (['clef', 'clef-2', 'clef-flash', 'clef-omni', 'clairic', 'clairic-flash'].includes(cloudflare)) {
        // An extraction ID also conflicts with every Cloudflare decision model.
        check(provider === 'cloudflare-decisions' && cloudflare === resolved);
    } else if (['default', 'luna', openAIModel].includes(id)) {
        check(provider === 'openai-decisions');
    } else if (['jev-latest', 'jev-preview'].includes(id) || pinnedJev.test(id)) {
        // Jev results use the public provider name "typesafe".
        check(provider === 'typesafe');
        if (pinnedJev.test(resolved) && pinnedJev.test(id)) check(resolved === id);
    }
    // Other service build labels are opaque.
}

function matchesOrigin(meta, request, bridge, builtIn) {
    if (!validModelOrigin(meta, builtIn)) return false;
    if (meta.modelOrigin === 'request') return Object.hasOwn(request, 'model');
    if (!Object.hasOwn(request, 'model')) return true;
    // For an implicit selection, the evaluator must reproduce the saved model
    // when the request omits the selector.
    const { model, ...original } = request;
    try { return bridge.validate(original).model === meta.requestedModel; }
    catch { return false; }
}

export function validateModelEvidence({ meta, model }, request, bridge) {
    const { provider, resolvedModel, reportedModel, modelSource } = meta;
    const generative = meta.providerKind === 'generative';
    const builtIn = generative ? generativePresets.has(provider)
        : reportedDecisions.has(provider) || provider === 'gemini-decisions';
    check(modelId(resolvedModel) && matchesOrigin(meta, request, bridge, builtIn));
    if (modelSource !== undefined) check(modelSource === 'requested' || modelSource === 'reported');
    if (reportedModel !== undefined) {
        check(modelId(reportedModel));
        if (modelSource === 'reported') check(reportedModel === model);
    }
    if (!builtIn) {
        // Decision Bridge preserves an application-defined model ID. A delegated
        // backend can return its own requested model in the common result.
        check(resolvedModel === meta.requestedModel);
        return;
    }
    const selector = meta.requestedModel.trim();
    if (generative) {
        check(resolvedModel === selector);
        if (reportedModel === undefined) check(modelSource === 'requested' && model === resolvedModel);
        else check(modelSource === 'reported' && model === reportedModel);
        return;
    }
    if (provider === 'cloudflare-decisions') check(resolvedModel === cloudflareId(selector));
    else if (provider === 'openai-decisions') check(resolvedModel === openAIModel);
    else check(resolvedModel === selector);
    if (reportedDecisions.has(provider)) {
        check(modelSource === 'reported' && reportedModel === model);
    } else {
        check(model === resolvedModel || model === meta.requestedModel);
        check(modelSource === 'requested' && reportedModel === meta.geminiDecisions?.reportedModel);
    }
    validateReport(provider, resolvedModel, reportedModel);
}
