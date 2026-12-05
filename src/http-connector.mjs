/** Portable, single-attempt webhook delivery. */
import { ConnectorError, assert, bounded, deliveryPreflight, identifier, keysOnly, snapshot } from './util.mjs';
import { bytesOption, timeoutOption, encoded, cancelled } from './delivery-input.mjs';

// Fetch can omit or rewrite these headers even when a Headers object accepts them.
const reservedKeyHeaders = new Set([
    'accept', 'accept-charset', 'accept-encoding', 'access-control-request-headers', 'access-control-request-method',
    'authorization', 'connection', 'content-length', 'content-type', 'cookie', 'cookie2', 'date', 'dnt', 'expect',
    'host', 'keep-alive', 'origin', 'referer', 'set-cookie', 'te', 'trailer', 'transfer-encoding', 'upgrade',
    'user-agent', 'via', 'x-decision-task-id', 'x-http-method', 'x-http-method-override', 'x-method-override',
]);

function configuredHeaders(headers) {
    // Native Headers diagnostics can include the entire rejected credential.
    try { return new Headers(headers); }
    catch { throw new ConnectorError('CONFIGURATION_ERROR', 'Invalid HTTP connector headers.'); }
}

function discardBody(response) {
    if (response?.body && !response.body.locked) void response.body.cancel().catch(() => {});
}

function endpoint(value) {
    let url;
    try { url = new URL(value); } catch { throw new ConnectorError('CONFIGURATION_ERROR', 'A valid HTTP destination URL is required.'); }
    assert(!url.username && !url.password && !url.hash, 'HTTP URLs cannot contain user information or fragments.');
    const loopback = ['localhost', '127.0.0.1', '[::1]'].includes(url.hostname);
    assert(url.protocol === 'https:' || (url.protocol === 'http:' && loopback), 'HTTP destinations require HTTPS, except loopback.');
    return url;
}

function retryAfter(value) {
    if (!value) return undefined;
    const now = Date.now();
    // Persisted retry timestamps use RFC 3339's four-digit year range. An
    // unrepresentable delay is ignored, never shortened into an early retry.
    const latest = 253402300799999;
    if (/^\d+$/.test(value)) {
        const ms = Number(value) * 1000;
        return Number.isSafeInteger(ms) && ms <= latest - now ? ms : undefined;
    }
    const time = Date.parse(value);
    return Number.isFinite(time) && time <= latest ? Math.max(0, time - now) : undefined;
}

async function responseBody(response, maxBytes, signal) {
    if (!response.body) return null;
    const reader = response.body.getReader();
    const decoder = new TextDecoder('utf-8', { fatal: true });
    let text = '';
    let size = 0;
    const abort = () => { void reader.cancel().catch(() => {}); };
    signal.addEventListener('abort', abort, { once: true });
    try {
        while (true) {
            if (signal.aborted) throw new ConnectorError('ABORTED', 'Response reading cancelled.');
            const { done, value } = await reader.read();
            // Cancelling a pending read can report EOF, even with an incomplete body.
            if (signal.aborted) throw new ConnectorError('ABORTED', 'Response reading cancelled.');
            if (done) break;
            size += value.byteLength;
            if (size > maxBytes) throw new ConnectorError('RESPONSE_TOO_LARGE', 'Delivery response exceeds its byte limit.');
            text += decoder.decode(value, { stream: true });
        }
        text += decoder.decode();
        if (!text.trim()) return null;
        let value;
        try { value = JSON.parse(text); } catch { return text; }
        return snapshot(value);
    } finally {
        signal.removeEventListener('abort', abort);
        void reader.cancel().catch(() => {});
        reader.releaseLock();
    }
}

/** One HTTP attempt. The runner, never this connector, owns retry scheduling. */
export function createHttpConnector(options = {}) {
    keysOnly(options, ['name', 'revision', 'url', 'headers', 'fetchImpl', 'timeoutMs', 'idempotent',
        'idempotencyHeader', 'maxPayloadBytes', 'maxResponseBytes', 'captureResponse', 'method'], 'HTTP connector options');
    const { name = 'http', revision = '1', url, headers = {}, fetchImpl = globalThis.fetch,
        timeoutMs = 30000, idempotent = false, idempotencyHeader = 'idempotency-key',
        maxPayloadBytes = 8 * 1024 * 1024, maxResponseBytes = 64 * 1024, captureResponse = false, method = 'POST' } = options;
    assert(['GET', 'HEAD', 'POST', 'PUT', 'PATCH', 'DELETE'].includes(method), 'Invalid HTTP method.');
    const configured = endpoint(url);
    const baseHeaders = configuredHeaders(headers);
    identifier(name, 'Connector name'); identifier(revision, 'Connector revision');
    assert(typeof fetchImpl === 'function', 'fetchImpl must be a function.');
    assert(typeof idempotent === 'boolean' && typeof captureResponse === 'boolean', 'HTTP flags must be boolean.');
    assert(typeof idempotencyHeader === 'string' && /^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/.test(idempotencyHeader),
        'idempotencyHeader must be a valid HTTP header name.');
    assert(!reservedKeyHeaders.has(idempotencyHeader.toLowerCase()) && !/^(proxy|sec)-/i.test(idempotencyHeader),
        'idempotencyHeader must be an application-controlled delivery header.');
    timeoutOption(timeoutMs);
    bytesOption(maxPayloadBytes, 'maxPayloadBytes');
    bytesOption(maxResponseBytes, 'maxResponseBytes');
    return Object.freeze({
        name, revision, capabilities: Object.freeze({ direction: 'outgoing', runtime: 'portable', acknowledgement: 'accepted', idempotent, local: false }),
        async send(payload, context = {}) {
            const { target, body, outgoing } = deliveryPreflight(() => {
                cancelled(context.signal);
                if (context.destination !== undefined) keysOnly(context.destination, ['url'], 'HTTP destination');
                const target = context.destination?.url === undefined ? configured : endpoint(context.destination.url);
                assert(target.origin === configured.origin, 'A connection cannot redirect configured HTTP credentials to another origin.');
                assert(!['GET', 'HEAD'].includes(method) || payload === null, 'GET and HEAD require a null payload.');
                const body = ['GET', 'HEAD'].includes(method) ? undefined : encoded(payload, maxPayloadBytes, false, context.encoding);
                const outgoing = new Headers(baseHeaders);
                if (context.headers !== undefined) for (const [key, value] of new Headers(context.headers)) outgoing.set(key, value);
                outgoing.set('content-type', context.encoding === 'text' ? 'text/plain; charset=utf-8' : context.encoding === 'jsonl' ? 'application/x-ndjson' : 'application/json');
                outgoing.set('accept', 'application/json');
                if (context.idempotencyKey !== undefined) outgoing.set(idempotencyHeader, String(context.idempotencyKey));
                if (context.deliveryId !== undefined) outgoing.set('x-decision-delivery-id', String(context.deliveryId));
                if (context.taskId !== undefined) outgoing.set('x-decision-task-id', String(context.taskId));
                if (context.idempotencyKey !== undefined) {
                    // A browser's Request guard can silently remove a custom header.
                    const key = context.idempotencyKey;
                    assert(typeof key === 'string' && key.length > 0 && outgoing.get(idempotencyHeader) === key &&
                        (idempotencyHeader === 'idempotency-key' ||
                            new Request(target.href, { method, headers: outgoing }).headers.get(idempotencyHeader) === key),
                        'HTTP request cannot preserve the delivery idempotency key.');
                }
                return { target, body, outgoing };
            });
            let dispatched = false;
            let acknowledgement;
            let received;
            try {
                return await bounded(async signal => {
                    dispatched = true;
                    const response = await fetchImpl(target.href, { method, headers: outgoing, body, signal, redirect: 'manual' });
                    assert(response instanceof Response, 'HTTP connector did not receive a Response.', 'INVALID_RESPONSE');
                    // An injected transport may ignore cancellation and resolve after send() settles.
                    if (signal.aborted) { discardBody(response); return; }
                    received = response;
                    // Browsers hide the status and headers of a manual redirect.
                    if (response.type === 'opaqueredirect' || [301, 302, 303, 307, 308].includes(response.status)) {
                        throw new ConnectorError('HTTP_DELIVERY_ERROR', 'Destination returned a redirect.', {
                            retryable: false, ambiguous: false, ...(response.status ? { status: response.status } : {}),
                        });
                    }
                    if (response.status === 0 || response.redirected) {
                        throw new ConnectorError('NETWORK_ERROR', 'Destination acceptance could not be confirmed.', {
                            retryable: true, ambiguous: true,
                        });
                    }
                    if (!response.ok) {
                        const canRetry = [408, 425, 429, 500, 502, 503, 504, 529].includes(response.status);
                        const retryAfterMs = retryAfter(response.headers.get('retry-after'));
                        throw new ConnectorError('HTTP_DELIVERY_ERROR', `Destination returned HTTP ${response.status}.`, {
                            status: response.status, retryable: canRetry, ambiguous: response.status === 408 || response.status >= 500,
                            ...(retryAfterMs === undefined ? {} : { retryAfterMs }),
                        });
                    }
                    const requestId = response.headers.get('x-request-id');
                    acknowledgement = { status: 'acknowledged', receipt: { httpStatus: response.status,
                        ...(requestId ? { requestId: requestId.replace(/[\x00-\x1f\x7f]/g, '').slice(0, 200) } : {}) } };
                    // Keep confirmed acceptance independent of the callback and optional capture.
                    await context.onAcceptance?.({ ...acknowledgement, receipt: { ...acknowledgement.receipt } });
                    if (captureResponse && !signal.aborted) {
                        const value = await responseBody(response, maxResponseBytes, signal);
                        return { ...acknowledgement, receipt: { ...acknowledgement.receipt, response: value } };
                    }
                    return acknowledgement;
                }, { signal: context.signal, timeoutMs, stage: 'delivery' });
            } catch (error) {
                // A received 2xx is an acceptance receipt even if reading its optional body fails.
                if (acknowledgement) return { ...acknowledgement, receipt: { ...acknowledgement.receipt, responseUnavailable: true } };
                if (error instanceof ConnectorError && error.ambiguous !== undefined) throw error;
                throw new ConnectorError(error instanceof ConnectorError ? error.code : 'NETWORK_ERROR',
                    error instanceof ConnectorError ? error.message : 'HTTP delivery ended without a confirmed response.',
                    { stage: 'delivery', retryable: dispatched, ambiguous: dispatched });
            } finally {
                // Also release responses when a checkpoint outlives the bounded attempt.
                discardBody(received);
            }
        },
    });
}
