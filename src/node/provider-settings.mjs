import { assert, isRecord, keysOnly } from '../util.mjs';

// Keep credential discovery at the application boundary. SDK constructors otherwise
// consult process.env, including when a configured runner supplies an isolated env.
const providers = Object.freeze({
    jev: ['TYPESAFE_API_KEY', 'https://api.typesafe.ai'],
    'openai-decisions': ['OPENAI_API_KEY', 'https://api.openai.com'],
    'openai-compatible': ['OPENAI_API_KEY', 'https://api.openai.com'],
    'gemini-decisions': ['GEMINI_API_KEY', 'https://generativelanguage.googleapis.com'],
    'openrouter-decisions': ['OPENROUTER_API_KEY', 'https://openrouter.ai'],
    'openrouter-extraction': ['OPENROUTER_API_KEY', 'https://openrouter.ai'],
    openrouter: ['OPENROUTER_API_KEY', 'https://openrouter.ai'],
    anthropic: ['ANTHROPIC_API_KEY', 'https://api.anthropic.com'],
    'cloudflare-decisions': ['CLOUDFLARE_API_TOKEN', 'https://api.cloudflare.com'],
    'cloudflare-extraction': ['CLOUDFLARE_API_TOKEN', 'https://api.cloudflare.com'],
});

function environmentValue(name, env) {
    const scoped = env[`DECISION_BRIDGE_${name}`];
    return scoped === undefined ? env[name] : scoped;
}

function officialOrigin({ type, baseURL }) {
    if (baseURL === undefined) return true;
    // Default credential discovery applies only to the provider's own origin.
    try { return new URL(baseURL).origin === providers[type][1]; } catch { return false; }
}

/** The configured provider type determines which credentials the runner can read. */
function providerCredentials(settings, env) {
    assert(isRecord(settings) && typeof settings.type === 'string' && Object.hasOwn(providers, settings.type),
        'Configure an explicit supported provider type.');
    if (settings.type.startsWith('cloudflare-') && settings.transport === 'binding') return settings;
    const [name] = providers[settings.type];
    const official = officialOrigin(settings);
    return { ...settings,
        ...(settings.apiKey === undefined ? { apiKey: official ? environmentValue(name, env) ?? '' : '' } : {}),
        ...(settings.type.startsWith('cloudflare-') && settings.accountId === undefined
            ? { accountId: official ? environmentValue('CLOUDFLARE_ACCOUNT_ID', env) ?? '' : '' } : {}),
    };
}

// Resolve the permission at startup so lazy routes use the runner's environment
// even if process.env changes before dispatch.
function fallbackPermission(settings, env) {
    if (settings.allowModelFallback !== undefined) {
        assert(typeof settings.allowModelFallback === 'boolean', 'allowModelFallback must be boolean.');
        return settings.allowModelFallback;
    }
    const value = env.DECISION_ALLOW_MODEL_FALLBACK;
    assert(value === undefined || value === 'true' || value === 'false',
        'DECISION_ALLOW_MODEL_FALLBACK must be true or false.');
    return value !== 'false';
}

export function providerSettings(options, env) {
    // Reject misplaced model controls before an unintended default or fallback can run.
    keysOnly(options, ['provider', 'revision'], 'Direct evaluator options');
    const { provider } = options;
    return { ...providerCredentials(provider, env), allowModelFallback: fallbackPermission(provider, env) };
}

function concreteRoute(route, env) {
    if (!isRecord(route) || route.config === undefined) return route;
    return { ...route, config: providerCredentials(route.config, env) };
}

export function routingSettings(settings, env) {
    if (!isRecord(settings) || !isRecord(settings.routes)) return settings;
    const routes = Object.fromEntries(Object.entries(settings.routes).map(([name, route]) =>
        [name, name === 'auto' ? route : concreteRoute(route, env)]));
    return { ...settings, routes, allowModelFallback: fallbackPermission(settings, env) };
}

// The descriptor contains reference names. Include the effective model policy
// when a reference changes value, without hashing resolved credentials or URLs.
function targetContract(provider, binding, permission) {
    const { type, api, protocol } = provider;
    const { model, fallbackModel } = binding;
    const nativeOpenRouter = type === 'openrouter-decisions' || type === 'openrouter-extraction';
    const preferences = nativeOpenRouter ? provider.providerPreferences
        : type === 'openrouter' ? provider.parameters?.provider : undefined;
    return {
        type, ...(model === undefined ? {} : { model }),
        ...(fallbackModel === undefined ? {} : { fallbackModel, allowModelFallback: permission }),
        ...(nativeOpenRouter ? { api: api ?? null, protocol: protocol ?? null, official: officialOrigin(provider) } : {}),
        ...providerSelection(preferences),
    };
}

// Only include routing controls with known, non-credential values. A provider's
// free-form options can contain account-specific settings.
function providerSelection(preferences) {
    if (!isRecord(preferences)) return {};
    const policy = {};
    for (const key of ['order', 'only', 'ignore', 'quantizations']) {
        const value = preferences[key];
        if (Array.isArray(value) && value.every(item => typeof item === 'string')) policy[key] = value;
    }
    for (const key of ['sort', 'data_collection']) {
        if (typeof preferences[key] === 'string') policy[key] = preferences[key];
    }
    return policy;
}

/** A worker may claim a pending evaluation only under the same selection rules. */
export function modelContract(settings) {
    const { routes, defaultRoute, allowModelFallback, policyRevision } = settings;
    if (!routes) return { version: 2, target: targetContract(settings, settings, allowModelFallback) };
    const targets = Object.entries(routes).filter(([name, route]) => name !== 'auto' && route.config);
    // A different priority, rule or selector can redirect an unpinned request
    // even when the individual connections and their model IDs are unchanged.
    return {
        version: 2, defaultRoute,
        ...(policyRevision === undefined ? {} : { policyRevision }),
        ...(routes.auto === undefined ? {} : { auto: routes.auto }),
        targets: Object.fromEntries(targets.map(([name, route]) => [name, {
            ...targetContract(route.config, route, allowModelFallback),
            ...(route.operation === undefined ? {} : { operation: route.operation }),
            ...(route.description === undefined ? {} : { description: route.description }),
            ...(route.cooldownGroup === undefined ? {} : { cooldownGroup: route.cooldownGroup }),
        }])),
    };
}
