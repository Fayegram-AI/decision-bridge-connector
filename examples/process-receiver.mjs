// A workflow process reads one envelope and writes one JSON receipt, with no shell.
import { stdin, stdout } from 'node:process';
import { SCHEMA_VERSION } from '@fayegram-ai/decision-bridge-connectors';
const chunks = []; let size = 0;
for await (const chunk of stdin) {
    size += chunk.length;
    if (size > 1048576) throw new Error('Input too large');
    chunks.push(chunk);
}
const envelope = JSON.parse(Buffer.concat(chunks).toString('utf8'));
if (envelope?.schemaVersion !== SCHEMA_VERSION) throw new Error('Unsupported process envelope schema.');
stdout.write(JSON.stringify({ status: 'acknowledged', receipt: { response: { reviewed: true, deliveryId: envelope.deliveryId } },
    completion: { status: 'completed', scope: 'example-process' } }));
