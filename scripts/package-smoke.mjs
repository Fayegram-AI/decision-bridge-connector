import { mkdtemp, readFile, writeFile, mkdir, cp, rm, readdir } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { resolve, join } from 'node:path';
import { spawnSync } from 'node:child_process';
import assert from 'node:assert/strict';
import { npmCommand } from './npm-command.mjs';
import { coreScenario } from './package-core-scenario.mjs';

const root = process.cwd();
const temporary = await mkdtemp(join(tmpdir(), 'dbc-package-'));
const original = await Promise.all(['package.json', 'package-lock.json'].map(file => readFile(file, 'utf8')));
const expected = JSON.parse(original[0]);
const npm = 'npm';
function command(file, args, cwd = root) {
    const invocation = file === npm ? npmCommand(args) : { command: file, args };
    const result = spawnSync(invocation.command, invocation.args, { cwd, encoding: 'utf8', timeout: 120000, maxBuffer: 16 * 1024 * 1024,
        env: { ...process.env, 'npm_config_@fayegram-ai:registry': 'https://registry.npmjs.org/' } });
    assert.equal(result.status, 0, `${file}: ${result.stdout}\n${result.stderr}`); return result.stdout;
}
async function inventory(directory, prefix = '') {
    const files = [];
    for (const entry of await readdir(directory, { withFileTypes: true })) {
        const name = `${prefix}${entry.name}`;
        if (entry.isDirectory()) files.push(...await inventory(join(directory, entry.name), `${name}/`));
        else files.push(name);
    }
    return files.sort();
}
try {
    const explicit = process.argv.indexOf('--tarball'); let archive;
    if (explicit >= 0) archive = resolve(process.argv[explicit + 1]);
    else {
        const parsed = JSON.parse(command(npm, ['pack', '--ignore-scripts', '--json', '--pack-destination', temporary]));
        const packages = Array.isArray(parsed) ? parsed : Object.values(parsed);
        assert.equal(packages.length, 1);
        for (const file of packages[0].files) assert(!/^(test|scripts|node_modules|release|verification)\/|REVIEW\.md|VERIFICATION\.md|AGENTS\.md/.test(file.path), `Unexpected package file: ${file.path}`);
        archive = join(temporary, packages[0].filename);
    }
    const consumer = join(temporary, 'consumer'); await mkdir(consumer);
    await writeFile(join(consumer, 'package.json'), JSON.stringify({ name: 'connector-consumer', private: true, type: 'module' }));
    const coreArgument = process.argv.indexOf('--core-tarball');
    const coreArchive = coreArgument >= 0 ? resolve(process.argv[coreArgument + 1]) : undefined;
    const cacheMode = process.argv.includes('--offline') ? '--offline' : '--prefer-offline';
    command(npm, ['install', cacheMode, '--ignore-scripts', '--omit=dev', '--omit=optional', '--no-audit', '--no-fund',
        ...(coreArchive ? [coreArchive] : []), archive], consumer);
    const installed = join(consumer, 'node_modules', expected.name);
    const manifest = JSON.parse(await readFile(join(installed, 'package.json'), 'utf8'));
    assert.equal(manifest.name, expected.name, 'Installed package name differs from the checkout.');
    assert.equal(manifest.version, expected.version, 'Installed package version differs from the checkout.');
    const corePackage = '@fayegram-ai/decision-bridge';
    const expectedCore = expected.dependencies[corePackage];
    assert.equal(manifest.dependencies?.[corePackage], expectedCore, 'The packaged Decision Bridge dependency differs from the source manifest.');
    const installedCore = JSON.parse(await readFile(join(consumer, 'node_modules', corePackage, 'package.json'), 'utf8'));
    assert.equal(installedCore.version, expectedCore, 'The installed Decision Bridge version differs from the package dependency.');
    const resolveCore = cwd => command(process.execPath,
        ['--input-type=module', '-e', `console.log(import.meta.resolve(${JSON.stringify(corePackage)}));`], cwd).trim();
    assert.equal(resolveCore(installed), resolveCore(consumer), 'The Connector and application must resolve the same Decision Bridge module.');
    await writeFile(join(consumer, 'core-boundary.mjs'), coreScenario);
    console.log(command(process.execPath, ['core-boundary.mjs'], consumer).trim());
    // Use the development compiler, but resolve the public declarations from the consumer.
    await cp(join(root, 'test', 'package-types.mts'), join(consumer, 'package-types.mts'));
    const { compilerOptions } = JSON.parse(await readFile(join(root, 'tsconfig.json'), 'utf8'));
    await writeFile(join(consumer, 'tsconfig.json'), JSON.stringify({
        compilerOptions: { ...compilerOptions, typeRoots: [join(root, 'node_modules', '@types')] },
        files: ['package-types.mts'],
    }));
    command(process.execPath, [join(root, 'node_modules', 'typescript', 'bin', 'tsc'), '-p', 'tsconfig.json'], consumer);
    console.log('Installed public TypeScript declarations passed.');
    // Resolve public imports from the fresh installation.
    const consumerTests = ['cloudflare-extraction-upgrade.test.mjs', 'model-upgrade.test.mjs', 'http-delivery.test.mjs'];
    for (const file of consumerTests) await cp(join(root, 'test', file), join(consumer, file));
    console.log(command(process.execPath, ['--test', '--test-reporter=spec', ...consumerTests], consumer).trim());
    // Inspect installed bytes even when an explicit archive bypasses the initial pack step.
    const shipped = await inventory(installed);
    const guides = expected.files.filter(file => file.startsWith('docs/')).sort();
    assert.deepEqual(shipped.filter(file => file.startsWith('docs/')), guides, 'Packaged guides differ from the explicit file list.');
    const examplesAllowed = new Set(manifest.files.filter(file => file.startsWith('examples/')));
    for (const file of shipped) assert(/^(src\/.*\.(mjs|d\.mts)|bin\/[^/]+\.mjs|schemas\/[^/]+\.json|docs\/[^/]+\.md)$/.test(file) ||
        examplesAllowed.has(file) || ['README.md', 'LICENSE', 'CHANGELOG.md', 'package.json'].includes(file), `Unexpected package file: ${file}`);
    for (const entry of Object.keys(manifest.exports).filter(key => !key.endsWith('.json'))) {
        const specifier = manifest.name + (entry === '.' ? '' : entry.slice(1));
        command(process.execPath, ['--input-type=module', '-e', `await import(${JSON.stringify(specifier)});`], consumer);
    }
    const examples = join(consumer, 'examples'); await cp(join(installed, 'examples'), examples, { recursive: true });
    for (const schemaVersion of [undefined, '4', 4]) {
        const input = JSON.stringify({ schemaVersion, payload: 1, deliveryId: 'example' });
        const result = spawnSync(process.execPath, [join(examples, 'process-receiver.mjs')],
            { input, encoding: 'utf8', cwd: consumer, timeout: 10000 });
        if (schemaVersion === 4) {
            assert.equal(result.status, 0, result.stderr);
            assert.equal(JSON.parse(result.stdout).status, 'acknowledged');
        } else {
            assert.equal(result.status, 1);
            assert.match(result.stderr, /Unsupported process envelope schema/);
            assert.equal(result.stdout, '');
        }
    }
    const bin = join(installed, 'bin/decision-bridge-connectors.mjs'); const config = join(examples, 'offline.config.json');
    assert.equal(command(process.execPath, [bin, '--version'], consumer).trim(), manifest.version);
    command(process.execPath, [bin, 'config', 'inspect', '--config', config], consumer);
    command(process.execPath, [bin, 'config', 'inspect', '--config', join(examples, 'gemini.config.json')], consumer);
    command(process.execPath, [bin, 'preview', '--input', join(examples, 'task.json'), '--config', config], consumer);
    const report = JSON.parse(command(process.execPath, [bin, 'run', '--input', join(examples, 'task.json'), '--config', config], consumer));
    assert.equal(report.status, 'completed');
    const finalArgs = ['--reply', 'final', '--policy', 'action'];
    const review = JSON.parse(command(process.execPath, [bin, 'status', report.taskId, ...finalArgs, '--config', config], consumer));
    assert.equal(review.status, 'review');
    const existing = JSON.parse(command(process.execPath, [bin, 'run', '--input', join(examples, 'decision-task.json'), '--config', config], consumer));
    const accepted = JSON.parse(command(process.execPath, [bin, 'status', existing.taskId, ...finalArgs, '--config', config], consumer));
    assert.equal(accepted.status, 'accepted');
    const batch = command(process.execPath, [bin, 'batch', '--input', join(examples, 'events.jsonl'), '--config', config], consumer);
    assert.equal(batch.trim().split('\n').length, 2);
    const submitInput = join(consumer, 'submit.json');
    const submission = JSON.parse(await readFile(join(examples, 'task.json'), 'utf8'));
    await writeFile(submitInput, JSON.stringify({ ...submission, idempotencyKey: 'installed-submit' }));
    const admitted = JSON.parse(command(process.execPath, [bin, 'submit', '--input', submitInput, '--config', config], consumer));
    assert.equal(admitted.status, 'running');
    const saved = JSON.parse(command(process.execPath, [bin, 'status', admitted.taskId, '--config', config], consumer));
    assert.equal(saved.taskId, admitted.taskId); assert.equal(saved.status, 'running');
    // Repack a used example tree, including local settings that must never ship.
    await cp(examples, join(installed, 'examples'), { recursive: true });
    await writeFile(join(installed, 'examples/.env'), 'DBC_PACKAGE_FIXTURE=local-only\n');
    await writeFile(join(installed, 'examples/local-settings.json'), '{"fixture":"local-only"}');
    await writeFile(join(installed, 'docs/notes.md'), 'Local notes\n');
    // Explicit package directories must still exclude private environment variants.
    for (const name of ['.env.local', 'src/.env.local', 'src/node/.env.production',
        'bin/.env.test.mjs', 'docs/.env.local.md', 'schemas/.env.local.json'])
        await writeFile(join(installed, name), 'DBC_PACKAGE_FIXTURE=local-only\n');
    const repacked = JSON.parse(command(npm, ['pack', '--dry-run', '--ignore-scripts', '--json'], installed));
    const repack = (Array.isArray(repacked) ? repacked : Object.values(repacked))[0];
    assert.deepEqual(repack.files.map(file => file.path).sort(), shipped, 'Example execution or local settings changed package contents.');
    console.log('Installed package checks passed for exports, optional dependencies, CLI persistence, saved results, policies, files, JSONL and repacking.');
} finally {
    await rm(temporary, { recursive: true, force: true });
    for (const [index, file] of ['package.json', 'package-lock.json'].entries()) assert.equal(await readFile(file, 'utf8'), original[index]);
}
