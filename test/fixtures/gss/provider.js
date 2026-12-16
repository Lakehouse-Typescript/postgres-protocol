import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { createInterface } from 'node:readline';

export function createGssContext(binary, side, target) {
  const child = spawn(binary, [side, ...(target === undefined ? [] : [target])], {
    stdio: ['pipe', 'pipe', 'inherit'],
  });
  const lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
  let principal;

  async function call(operation, data = Buffer.alloc(0)) {
    child.stdin.write(operation + ' ' + data.toString('hex') + '\n');
    const line = (await lines.next()).value;
    if (line === undefined || !line.startsWith('OK ')) throw new Error('Native GSS operation failed');
    const [, flag, bytes, name] = line.split(' ');
    if (name !== undefined) principal = Buffer.from(name, 'hex').toString();
    return { flag: flag === '1', bytes: Buffer.from(bytes ?? '', 'hex') };
  }

  return {
    maxPlaintextBytes: 15000,
    get principal() { return principal; },
    step: async (input) => {
      const result = await call('S', input);
      return { token: result.bytes, complete: result.flag };
    },
    wrap: async (input) => {
      const result = await call('W', input);
      return { data: result.bytes, confidential: result.flag };
    },
    unwrap: async (input) => {
      const result = await call('U', input);
      return { data: result.bytes, confidential: result.flag };
    },
    dispose: async () => {
      if (child.exitCode !== null) return;
      const exited = once(child, 'exit');
      child.stdin.end();
      await exited;
    },
  };
}
