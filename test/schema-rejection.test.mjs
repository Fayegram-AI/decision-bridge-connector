import test from 'node:test';
import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createSQLiteStore } from '../src/storage/sqlite.mjs';
import { createPostgresStore } from '../src/storage/postgres.mjs';
import { createMemoryStore, createRunner } from '../src/index.mjs';
import { validateConfig } from '../src/node/index.mjs';

async function checkIsolation(store) {
    const runner = createRunner({ store, flows: { a: { revision: '1', inputs: ['result'], validator: 'v' } },
        validators: { v: { revision: '1', validate: value => value } } });
    try {
        assert.deepEqual((await runner.list()).items, []);
        const task = await runner.run({ flow: 'a', kind: 'result', result: 42 });
        assert.equal(task.status, 'completed');
        assert.deepEqual((await runner.list()).items.map(item => item.taskId), [task.taskId]);
    } finally { await runner.close(); }
}

test('configuration, stores, tasks and transfer headers require a numeric schema', async () => {
    const expected = { code: 'UNSUPPORTED_SCHEMA' };
    const flows = { a: { revision: '1', inputs: ['result'], validator: 'v' } };
    const settings = { flows, validators: { v: { revision: '1', validate: value => value } } };
    assert.throws(() => validateConfig({ flows }), expected);
    const store = createMemoryStore();
    const unsupported = { ...store, capabilities: { ...store.capabilities, schemaVersion: '4' } };
    const runner = createRunner({ ...settings, store });
    try {
        assert.throws(() => createRunner({ ...settings, store: unsupported }), expected);
        await assert.rejects(store.admit({}, [], null), expected);
        await assert.rejects(store.admit({ schemaVersion: '4' }, [], null), expected);
        const header = { type: 'header', seq: 0, kind: 'execution-export', schemaVersion: '4' };
        await assert.rejects(runner.importTask([Buffer.from(JSON.stringify(header) + '\n')], { flow: 'a' }), expected);
        assert.equal((await runner.list()).items.length, 0);
    } finally { await runner.close(); await store.close(); }
});

test('stores require explicit recovery queries and atomic claim release', async () => {
    const store = createMemoryStore();
    try {
        assert.throws(() => createRunner({ store: { ...store, releaseClaim: undefined } }), /claim release/);
        assert.throws(() => createRunner({ store: { ...store, pendingJobs: undefined } }), /recovery queries/);
        await assert.rejects(store.pendingJobs('default', '1'), /includeRecoverable/);
        assert.equal(await store.pendingJobs('default', '1', { includeRecoverable: false }), 0);
    } finally { await store.close(); }
});

test('a malformed task schema prevents reporting, replay, dispatch and updates', async () => {
    const store = createMemoryStore(); const expected = { code: 'UNSUPPORTED_SCHEMA' };
    const malformed = record => record && ({ ...record, task: { ...record.task, schemaVersion: '4' } });
    let calls = 0; let malformedReads = false;
    const runner = createRunner({ store: { ...store,
        async get(...args) { const record = await store.get(...args); return malformedReads ? malformed(record) : record; },
        async claim(...args) { return malformed(await store.claim(...args)); } },
    evaluators: { e: { revision: '1', execute: value => { calls++; return value; } } },
    flows: { a: { revision: '1', evaluator: 'e', inputs: ['request'] } } });
    try {
        const { taskId } = await runner.submit({ flow: 'a', kind: 'request', request: 42 });
        malformedReads = true;
        await assert.rejects(runner.get(taskId), expected);
        await assert.rejects(runner.reevaluate(taskId), expected);
        await assert.rejects(runner.tick({ taskId }), expected);
        assert.equal(calls, 0);
        const claim = await store.claim(runner.namespace, 'evaluation', { taskId, worker: 'check' });
        assert(claim, 'The unused claim must have been released.');
        await assert.rejects(store.commit(claim.job, { task: { schemaVersion: '4' } }), expected);
        assert.equal(await store.releaseClaim(claim.job), true);
        assert.equal((await store.get(taskId, runner.namespace)).task.schemaVersion, 4);
    } finally { await runner.close(); await store.close(); }
});

test('SQLite initialization and writes leave application tables intact', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'dbc-tables-'));
    const filename = join(directory, 'app.sqlite');
    try {
        const db = new DatabaseSync(filename);
        try { db.exec("CREATE TABLE tasks (name TEXT); INSERT INTO tasks VALUES ('invoice')"); }
        finally { db.close(); }
        const store = createSQLiteStore(filename);
        try { await checkIsolation(store); } finally { await store.close(); }
        const check = new DatabaseSync(filename);
        try { assert.deepEqual(check.prepare('SELECT name FROM tasks').all().map(row => row.name), ['invoice']); }
        finally { check.close(); }
    } finally { await rm(directory, { recursive: true, force: true }); }
});

test('SQLite stores reopen while an existing asynchronous writer can resume', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'dbc-current-reopen-')); const filename = join(directory, 'current.sqlite');
    const first = createSQLiteStore(filename); let second; let pending;
    try {
        pending = first.aggregate('reopen', 'group', () => ({ ruleId: 'one', state: 'pending', evidence: 42 }));
        // The repository has entered its transaction and yielded at the first await.
        await Promise.resolve();
        second = createSQLiteStore(filename);
        await pending;
        assert.equal((await second.aggregate('reopen', 'group', value => value)).evidence, 42);
    } finally { await pending; await second?.close(); await first.close(); await rm(directory, { recursive: true, force: true }); }
});

test('SQLite reopening still repairs a missing ownership index', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'dbc-index-reopen-')); const filename = join(directory, 'current.sqlite');
    const initial = createSQLiteStore(filename); await initial.close();
    try {
        const db = new DatabaseSync(filename); try { db.exec('DROP INDEX dbc4_aggregates_rule'); } finally { db.close(); }
        const reopened = createSQLiteStore(filename); await reopened.close();
        const check = new DatabaseSync(filename);
        try { assert(check.prepare("SELECT name FROM sqlite_schema WHERE name='dbc4_aggregates_rule'").get()); } finally { check.close(); }
    } finally { await rm(directory, { recursive: true, force: true }); }
});

test('PostgreSQL initialization and writes leave application tables intact', { skip: !process.env.DBC_POSTGRES_URL }, async () => {
    const { Pool } = await import('pg'); const schema = 'dbc_app_' + crypto.randomUUID().replaceAll('-', '');
    const admin = new Pool({ connectionString: process.env.DBC_POSTGRES_URL });
    await admin.query('CREATE SCHEMA ' + schema);
    const pool = new Pool({ connectionString: process.env.DBC_POSTGRES_URL, options: '-c search_path=' + schema });
    try {
        await pool.query("CREATE TABLE tasks (name TEXT); INSERT INTO tasks VALUES ('invoice')");
        const store = await createPostgresStore({ pool });
        try { await checkIsolation(store); } finally { await store.close(); }
        assert.deepEqual((await pool.query('SELECT name FROM tasks')).rows, [{ name: 'invoice' }]);
    } finally { await pool.end(); await admin.query('DROP SCHEMA ' + schema + ' CASCADE'); await admin.end(); }
});
