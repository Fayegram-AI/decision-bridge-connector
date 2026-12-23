import { SCHEMA_VERSION } from '../contracts.mjs';
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { link, lstat, mkdir, open, rename, unlink } from 'node:fs/promises';
import { basename, resolve } from 'node:path';
import { ConnectorError, assert, deliveryPreflight, identifier, isRecord, keysOnly, snapshot } from '../util.mjs';
import { stagingPath } from './file-staging.mjs';
import { incompleteReceipt, validateReceipt } from '../engine/receipts.mjs';
import { MAX_BYTES, bytesOption, timeoutOption, encoded, cancelled } from '../delivery-input.mjs';

export { createHttpConnector } from '../http-connector.mjs';

const caps = (acknowledgement, idempotent, local = false) => Object.freeze({
  direction: 'outgoing', runtime: 'node', acknowledgement, idempotent, local,
});

/** Atomic one-file-per-delivery output, with identical-content duplicate recognition. */
export function createFileConnector(options = {}) {
  keysOnly(options, ['name', 'revision', 'directory', 'overwrite', 'pretty', 'maxPayloadBytes'], 'File connector options');
  const { name = 'file', revision = '1', directory, overwrite = false, pretty = false,
    maxPayloadBytes = 8 * 1024 * 1024 } = options;
  assert(typeof directory === 'string' && directory.length > 0, 'A file destination directory is required.');
  assert(typeof overwrite === 'boolean' && typeof pretty === 'boolean', 'File flags must be boolean.');
  bytesOption(maxPayloadBytes, 'maxPayloadBytes');
  identifier(name, 'Connector name'); identifier(revision, 'Connector revision');
  const dir = resolve(directory);
  return Object.freeze({
    // Shared overwrite targets cannot suppress an uncertain earlier write after
    // another delivery changes that target. Only immutable output permits replay.
    name, revision, capabilities: caps('completed', !overwrite, true),
    async send(payload, context = {}) {
      const { target, data, digest } = deliveryPreflight(() => {
        cancelled(context.signal);
        if (context.destination !== undefined) keysOnly(context.destination, ['filename'], 'File destination');
        assert(typeof context.deliveryId === 'string' && context.deliveryId.length > 0, 'deliveryId is required.');
        const defaultName = /^[A-Za-z0-9_-]{1,160}$/.test(context.deliveryId) ? context.deliveryId
          : createHash('sha256').update(context.deliveryId).digest('hex');
        const filename = context.destination?.filename ?? `${defaultName}.json`;
        assert(typeof filename === 'string' && filename.length > 0 && filename.length <= 240 &&
          basename(filename) === filename && !/[\\/:*?"<>|\x00-\x1f]/.test(filename) && !['.', '..'].includes(filename),
        'File destination filename must be a plain filename.');
        const data = encoded(payload, maxPayloadBytes, pretty, context.encoding);
        return { target: resolve(dir, filename), data, digest: createHash('sha256').update(data).digest('hex') };
      });
      const receipt = duplicate => ({ status: 'acknowledged', receipt: { path: target, bytes: data.length,
        sha256: digest, duplicate }, completion: { status: 'completed', scope: 'file' } });
      const existing = async () => {
        let handle;
        try {
          if (!(await lstat(target)).isFile()) return false;
          handle = await open(target, 'r');
          const info = await handle.stat();
          if (!info.isFile() || info.size !== data.length) return false;
          const buffer = Buffer.alloc(data.length + 1);
          let size = 0;
          while (size < buffer.length) {
            const { bytesRead } = await handle.read(buffer, size, buffer.length - size, size);
            if (!bytesRead) break;
            size += bytesRead;
          }
          return size === data.length && buffer.subarray(0, size).equals(data);
        } catch (error) { if (error.code === 'ENOENT') return false; throw error; }
        finally { await handle?.close(); }
      };
      const temporary = stagingPath(target);
      let handle;
      let committed = false;
      let commitAttempted = false;
      try {
        await mkdir(dir, { recursive: true, mode: 0o700 });
        cancelled(context.signal);
        if (await existing()) return receipt(true);
        cancelled(context.signal);
        handle = await open(temporary, 'wx', 0o600);
        await handle.writeFile(data);
        await handle.sync();
        await handle.close();
        handle = undefined;
        cancelled(context.signal);
        try {
          commitAttempted = true;
          if (overwrite) await rename(temporary, target);
          else await link(temporary, target);
          committed = true;
        } catch (error) {
          if (error.code === 'EEXIST') {
            if (await existing()) return receipt(true);
            throw new ConnectorError('DELIVERY_CONFLICT', 'The destination file already contains different data.',
              { retryable: false, ambiguous: false });
          }
          throw error;
        }
        return receipt(false);
      } catch (error) {
        if (error instanceof ConnectorError) throw error;
        throw new ConnectorError('FILE_DELIVERY_ERROR', 'Cannot commit the delivery output file.',
          { retryable: true, ambiguous: committed || commitAttempted });
      } finally {
        await handle?.close().catch(() => {});
        await unlink(temporary).catch(() => {});
      }
    },
  });
}

/** Decode the process protocol before treating a child exit as acceptance. */
function processReply(output) {
    const text = new TextDecoder('utf-8', { fatal: true }).decode(Buffer.concat(output));
    const decoded = JSON.parse(text);
    if (isRecord(decoded) && ['acknowledged', 'submitted', 'unknown'].includes(decoded.status)) {
        const receipt = validateReceipt(decoded, MAX_BYTES);
        keysOnly(receipt, ['status', 'receipt', 'completion'], 'Process delivery receipt');
        return receipt;
    }
    const value = snapshot(decoded);
    return { status: 'acknowledged', receipt: { exitCode: 0, output: value, response: value },
        completion: { status: 'completed', scope: 'process' } };
}

function processAcceptance(receipt) {
    const completion = receipt.completion;
    const scope = completion?.scope;
    return { status: 'acknowledged', ...(completion && {
        completion: { status: completion.status, ...(typeof scope === 'string' && scope.length <= 256 ? { scope } : {}) },
    }) };
}

/** A configured executable, without a shell; stdout is one JSON reply and stderr is bounded diagnostics. */
export function createProcessConnector(options = {}) {
  keysOnly(options, ['name', 'revision', 'command', 'args', 'cwd', 'env', 'timeoutMs', 'killGraceMs',
    'maxInputBytes', 'maxOutputBytes', 'maxErrorBytes', 'idempotent', 'inputMode'], 'Process connector options');
  const { name = 'process', revision = '1', command, args = [], cwd, env,
    timeoutMs = 30000, killGraceMs = 250, maxInputBytes = 8 * 1024 * 1024,
    maxOutputBytes = 1024 * 1024, maxErrorBytes = 64 * 1024, idempotent = false, inputMode = 'envelope' } = options;
  assert(typeof command === 'string' && command.trim().length > 0 && !command.includes('\0'), 'A process executable is required.');
  assert(Array.isArray(args) && args.every(arg => typeof arg === 'string' && !arg.includes('\0')), 'Process args must be an array of strings.');
  assert(cwd === undefined || (typeof cwd === 'string' && cwd.length > 0), 'Process cwd must be a directory path.');
  assert(env === undefined || (isRecord(env) && Object.values(env).every(value => typeof value === 'string')),
    'Process env must map names to string values.');
  assert(inputMode === 'envelope' || inputMode === 'payload', 'Process inputMode must be envelope or payload.');
  assert(typeof idempotent === 'boolean', 'idempotent must be boolean.');
  identifier(name, 'Connector name'); identifier(revision, 'Connector revision');
  timeoutOption(timeoutMs);
  assert(Number.isSafeInteger(killGraceMs) && killGraceMs >= 0 && killGraceMs <= 60000, 'killGraceMs must be 0–60000.');
  for (const [key, value] of Object.entries({ maxInputBytes, maxOutputBytes, maxErrorBytes })) bytesOption(value, key);
  const argv = [...args];
  const environment = env === undefined ? undefined : { ...env };
  const active = new Set();
  let closed = false;
  return Object.freeze({
    name, revision, capabilities: caps('completed', idempotent, true),
    async send(payload, context = {}) {
      const input = deliveryPreflight(() => {
        assert(!closed, 'The process connector is closed.', 'CONNECTOR_CLOSED');
        cancelled(context.signal);
        assert(context.destination === undefined, 'Process destinations are configured through command/args, not per-delivery overrides.');
        const metadata = Object.fromEntries(['deliveryId', 'attemptId', 'taskId', 'eventId', 'idempotencyKey']
          .filter(key => context[key] !== undefined).map(key => [key, context[key]]));
        return encoded(inputMode === 'payload' ? payload : { schemaVersion: SCHEMA_VERSION, payload, ...metadata }, maxInputBytes,
          false, inputMode === 'payload' ? context.encoding : 'json', inputMode === 'envelope');
      });
      let stop;
      const promise = new Promise((resolvePromise, reject) => {
        let child;
        let spawned = false;
        let settled = false;
        let terminal;
        let acceptance;
        let killTimer;
        let timer;
        let size = 0;
        let errorSize = 0;
        const output = [];
        const finish = (error, result) => {
          if (settled) return;
          settled = true;
          clearTimeout(timer);
          clearTimeout(killTimer);
          context.signal?.removeEventListener('abort', abort);
          if (error) reject(error); else resolvePromise(result);
        };
        const kill = signal => {
          try {
            if (child?.pid && process.platform !== 'win32') process.kill(-child.pid, signal);
            else child?.kill(signal);
          } catch { /* Exit can race termination. */ }
        };
        stop = (code = 'ABORTED') => {
          if (settled || terminal) return;
          if (acceptance) { finish(null, incompleteReceipt(acceptance)); return; }
          terminal = new ConnectorError(code, code === 'TIMEOUT' ? 'Configured process exceeded its deadline.' :
            code === 'OUTPUT_TOO_LARGE' ? 'Configured process exceeded its output byte limit.' :
              'Configured process was cancelled.', { retryable: false, ambiguous: spawned });
          kill('SIGTERM');
          killTimer = setTimeout(() => {
            kill('SIGKILL');
            child?.stdin?.destroy();
            child?.stdout?.destroy();
            child?.stderr?.destroy();
            finish(terminal);
          }, killGraceMs);
        };
        const abort = () => stop();
        context.signal?.addEventListener('abort', abort, { once: true });
        timer = setTimeout(() => stop('TIMEOUT'), timeoutMs);
        try {
          child = spawn(command, argv, { cwd, env: environment, shell: false, windowsHide: true,
            detached: process.platform !== 'win32', stdio: ['pipe', 'pipe', 'pipe'] });
        } catch { finish(new ConnectorError('PROCESS_START_ERROR', 'Cannot start the configured executable.',
          { retryable: false, ambiguous: false })); return; }
        child.once('spawn', () => { spawned = true; if (terminal) { terminal.ambiguous = true; kill('SIGTERM'); } });
        child.once('error', () => finish(new ConnectorError('PROCESS_START_ERROR', 'Cannot run the configured executable.',
          { retryable: false, ambiguous: spawned })));
        child.stdout.on('data', chunk => {
          size += chunk.length;
          if (size > maxOutputBytes) stop('OUTPUT_TOO_LARGE');
          else if (!terminal) output.push(chunk);
        });
        child.stderr.on('data', chunk => { errorSize += chunk.length; if (errorSize > maxErrorBytes) stop('OUTPUT_TOO_LARGE'); });
        // A child may acknowledge and exit before consuming all input. Validate its
        // exit and complete reply on close; the deadline still bounds a stalled child.
        child.stdin.on('error', error => { if (!['EPIPE', 'EOF'].includes(error.code) && !settled && !terminal) stop('PROCESS_INPUT_ERROR'); });
        child.once('close', (code, exitSignal) => {
          if (terminal) { finish(terminal); return; }
          if (code !== 0 || exitSignal) {
            finish(new ConnectorError('PROCESS_EXIT_ERROR', `Configured process exited unsuccessfully (${code ?? exitSignal}).`,
              { retryable: false, ambiguous: spawned }));
            return;
          }
          let receipt;
          try { receipt = processReply(output); }
          catch {
            finish(new ConnectorError('INVALID_RESPONSE', 'Configured process did not return one valid JSON reply.',
              { retryable: false, ambiguous: spawned }));
            return;
          }
          if (receipt.status !== 'acknowledged' || !context.onAcceptance) { finish(null, receipt); return; }
          acceptance = processAcceptance(receipt);
          // The child has exited. A stalled checkpoint hook cannot erase its reply.
          void Promise.resolve().then(() => context.onAcceptance(acceptance)).then(
            () => finish(null, receipt), () => finish(null, incompleteReceipt(acceptance)));
        });
        if (context.signal?.aborted) stop();
        if (!terminal) child.stdin.end(input);
      });
      const pending = { promise, stop: code => stop(code) };
      active.add(pending);
      try { return await promise; } finally { active.delete(pending); }
    },
    async close() {
      closed = true;
      const pending = [...active];
      for (const entry of pending) entry.stop('CONNECTOR_CLOSED');
      await Promise.allSettled(pending.map(entry => entry.promise));
    },
  });
}
