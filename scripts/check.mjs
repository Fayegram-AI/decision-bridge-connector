import { readdir, readFile } from 'node:fs/promises';
import { spawnSync } from 'node:child_process';
import assert from 'node:assert/strict';
import { VERSION } from '../src/contracts.mjs';

async function files(directory) {
  const entries = await readdir(directory, { withFileTypes: true }); const result = [];
  for (const entry of entries) {
    const path = `${directory}/${entry.name}`;
    if (entry.isDirectory()) result.push(...await files(path)); else result.push(path);
  }
  return result;
}
const manifest = JSON.parse(await readFile('package.json', 'utf8'));
assert.equal(manifest.version, VERSION);
const lock = JSON.parse(await readFile('package-lock.json', 'utf8'));
assert.equal(lock.version, VERSION);
assert.equal(lock.packages[''].version, VERSION);
assert.equal(lock.packages[''].engines.node, manifest.engines.node, 'Node runtime requirements differ from the lockfile.');
const coreVersion = manifest.dependencies['@fayegram-ai/decision-bridge'];
assert.equal(coreVersion, '0.1.11', 'The Connector package requires Decision Bridge 0.1.11.');
assert.equal(lock.packages[''].dependencies['@fayegram-ai/decision-bridge'], coreVersion);
assert.equal(lock.packages['node_modules/@fayegram-ai/decision-bridge'].version, coreVersion);
assert.equal(JSON.parse(await readFile('node_modules/@fayegram-ai/decision-bridge/package.json', 'utf8')).version, coreVersion);
const declarations = await readFile('src/index.d.mts', 'utf8');
assert(declarations.includes(`export const VERSION: '${VERSION}';`), 'Public version declaration differs from the release.');
const readme = await readFile('README.md', 'utf8');
assert(readme.split(/\r?\n/).includes(`npm install ${manifest.name}@${VERSION}`), 'README install command differs from the package.');
assert(readme.includes(`](https://www.npmjs.com/package/${manifest.name}/v/${VERSION})`), 'README npm link differs from the package.');
const changelog = await readFile('CHANGELOG.md', 'utf8');
assert.equal(changelog.match(/^## (.+)$/m)?.[1], VERSION, 'The first changelog entry must match the package version.');
const guide = await readFile('docs/README.md', 'utf8');
assert(guide.includes(`Decision Bridge Connectors ${VERSION} `), 'The guide index must identify the package version.');
assert(readme.includes(`Decision Bridge ${coreVersion} as a dependency`), 'README dependency version differs from the package.');
for (const file of (await Promise.all(['src', 'bin', 'scripts', 'test', 'examples', 'schemas'].map(files))).flat()) {
  if (file.endsWith('.mjs')) {
    const check = spawnSync(process.execPath, ['--check', file], { encoding: 'utf8', timeout: 10000 });
    assert.equal(check.status, 0, `${file}: ${check.stderr}`);
    const source = await readFile(file, 'utf8');
    assert(!/@fayegram-ai\/decision-bridge\/(src|bin)\//.test(source), `Use a public Decision Bridge entry point in ${file}.`);
  } else if (file.endsWith('.json')) JSON.parse(await readFile(file, 'utf8'));
}
console.log('Syntax, JSON, version and public-import checks passed.');
