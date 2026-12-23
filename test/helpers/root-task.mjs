import { SCHEMA_VERSION } from '../../src/contracts.mjs';

/** Minimal execution identity for store-level fixtures that bypass runner admission. */
export function rootTask(id, { maxExecutions = 1, ...settings } = {}) {
    return { schemaVersion: SCHEMA_VERSION, id, rootId: id, plan: { ...settings, maxDepth: 1, maxExecutions },
        lineage: { rootId: id, parentId: null, depth: 0, path: [], maxDepth: 1, maxExecutions } };
}
