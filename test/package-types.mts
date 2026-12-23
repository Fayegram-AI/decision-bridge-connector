// Compile against both the checkout and the public exports installed into a clean application.
import { createBridge, createProvider, type EvaluationRequest, type ModelOrigin } from '@fayegram-ai/decision-bridge';
import { createDecisionRouter } from '@fayegram-ai/decision-bridge/routing';
import { CloudflareExtractionProvider } from '@fayegram-ai/decision-bridge/extraction';
import {
    VERSION, SCHEMA_VERSION, decisionEvaluator, extractionEvaluator, routedDecisionEvaluator,
    type ExecutionContext,
} from '@fayegram-ai/decision-bridge-connectors';
import { createConfiguredRunner } from '@fayegram-ai/decision-bridge-connectors/node';

const version: '0.1.4' = VERSION;
const schema: 4 = SCHEMA_VERSION;
const request: EvaluationRequest = {
    input: [{ type: 'document', url: 'https://example.invalid/report.pdf', resolution: 'medium',
        pageOptions: { startPage: 1, endPage: 2, contentLayers: ['page_text', 'page_image'] } }],
    questions: { ready: { type: 'noul', instructions: 'Ready?' } },
};
// @ts-expect-error Document resolution is limited to low, medium and high.
const invalid: EvaluationRequest = { ...request, input: [{ type: 'document', url: 'https://example.invalid/a.pdf', resolution: 'ultra_high' }] };

declare const context: ExecutionContext;
const config = { type: 'gemini-decisions', apiKey: 'fixture' } as const;
const direct = decisionEvaluator(createBridge({ provider: createProvider(config) }));
const current = await direct.execute(request, context);
const origin: ModelOrigin = current.meta.modelOrigin;
const outgoing: string = current.meta.resolvedModel;
const original = await direct.validateSaved?.(current, request, context);
if (original) {
    const requested: string = original.meta.requestedModel;
    const required: ModelOrigin = original.meta.modelOrigin;
    const resolved: string = original.meta.resolvedModel;
    void [requested, required, resolved];
}

const extractor = extractionEvaluator(new CloudflareExtractionProvider({ accountId: 'fixture', apiKey: 'fixture' }));
const extracted = await extractor.execute({ state: 'Ada', fields: { name: { type: 'text' } } }, context);
const extractionOrigin: ModelOrigin = extracted.meta.modelOrigin;
const validated = await extractor.validateSaved?.(extracted, { state: 'Ada', fields: { name: { type: 'text' } } }, context);
if (validated) {
    const required: ModelOrigin = validated.meta.modelOrigin;
    const resolved: string = validated.meta.resolvedModel;
    void [required, resolved];
}

const router = createDecisionRouter({ defaultRoute: 'review', allowModelFallback: false,
    routes: { review: { config, model: 'gemini-decision-2' } } });
const routed = await routedDecisionEvaluator(router).execute(request, context);
const attempt: ModelOrigin | undefined = routed.meta.routing.attempts[0]?.modelOrigin;
void [version, schema, invalid, origin, outgoing, extractionOrigin, attempt, createConfiguredRunner];
