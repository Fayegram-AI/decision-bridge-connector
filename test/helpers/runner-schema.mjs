import { SCHEMA_VERSION } from '../../src/contracts.mjs';

// Partial runner doubles expose the same schema on both sides of the store boundary.
const capabilities = Object.freeze({ schemaVersion: SCHEMA_VERSION, durable: false, distributed: false,
    atomicDeduplication: true, fencing: true, dataParts: true, snapshots: true });
export const runnerSchema = Object.freeze({ capabilities, store: Object.freeze({ capabilities }) });
