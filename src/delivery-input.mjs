/** Common wire encoding and preflight checks for outgoing adapters. */
import { ConnectorError, assert, captureObject, snapshot, validateSignal } from './util.mjs';

export const MAX_BYTES = 64 * 1024 * 1024;
export const bytesOption = (value, label) => {
    assert(Number.isSafeInteger(value) && value > 0 && value <= MAX_BYTES, `${label} must be between 1 and 64 MiB.`);
    return value;
};
export const timeoutOption = value => {
    assert(Number.isSafeInteger(value) && value > 0 && value <= 2147483647, 'timeoutMs must be a positive 32-bit integer.');
    return value;
};
export const encoded = (payload, maxBytes, pretty = false, encoding = 'json', envelope = false) => {
    let value;
    try { value = envelope ? captureObject(payload, ['payload'], maxBytes) : snapshot(payload, { maxBytes }); }
    catch (error) {
        if (error.code === 'RESOURCE_LIMIT') throw new ConnectorError('PAYLOAD_TOO_LARGE', 'Outgoing payload exceeds its resource limit.');
        throw error;
    }
    assert(encoding !== 'text' || typeof value === 'string', 'Text payloads must be strings.');
    const data = new TextEncoder().encode(encoding === 'text' ? value : `${JSON.stringify(value, null, pretty ? 2 : undefined)}\n`);
    assert(data.length <= maxBytes, 'Outgoing payload exceeds its byte limit.', 'PAYLOAD_TOO_LARGE');
    return data;
};
export const cancelled = signal => {
    validateSignal(signal);
    if (signal?.aborted) throw new ConnectorError('ABORTED', 'Delivery cancelled before dispatch.', { ambiguous: false });
};
