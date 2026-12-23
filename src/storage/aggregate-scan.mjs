/** Page through due work in repository order. Unsettled groups keep their due time. */
export async function scanDueAggregates(tx, namespace, runtimeRevision) {
    const cursorId = JSON.stringify([namespace, `aggregate-cursor:${runtimeRevision ?? '*'}`]);
    await tx.lock(cursorId);
    const where = { namespace, required: 1, ...(runtimeRevision ? { kind: runtimeRevision } : {}),
        state: { in: ['pending', 'complete', 'incomplete'] }, expiresAt: { lte: Date.now() } };
    const cursor = await tx.get('controls', cursorId);
    async function page(after) {
        return tx.find('aggregates', where, { limit: 100, ...(after ? { after: { id: after } } : {}) });
    }
    let rows = await page(cursor?.cursor);
    if (!rows.length && cursor) rows = await page();
    if (rows.length) await tx.put('controls', { id: cursorId, namespace, kind: 'aggregate-cursor',
        cursor: rows.at(-1).id, expiresAt: Date.now() + 600000 });
    else await tx.remove('controls', cursorId);
    return rows;
}
