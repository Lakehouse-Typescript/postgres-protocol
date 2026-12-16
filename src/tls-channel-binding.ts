import { createHash } from 'node:crypto';

const signatureHashes = new Map<string, string>([
  ['2a864886f70d010104', 'sha256'],
  ['2a864886f70d010105', 'sha256'],
  ['2a864886f70d01010e', 'sha224'],
  ['2a864886f70d01010b', 'sha256'],
  ['2a864886f70d01010c', 'sha384'],
  ['2a864886f70d01010d', 'sha512'],
  ['2a864886f70d01010f', 'sha512-224'],
  ['2a864886f70d010110', 'sha512-256'],
  ['2a8648ce3d0401', 'sha256'],
  ['2a8648ce3d040301', 'sha224'],
  ['2a8648ce3d040302', 'sha256'],
  ['2a8648ce3d040303', 'sha384'],
  ['2a8648ce3d040304', 'sha512'],
  ['2a8648ce380403', 'sha256'],
  ['608648016503040301', 'sha224'],
  ['608648016503040302', 'sha256'],
  ['608648016503040303', 'sha384'],
  ['608648016503040304', 'sha512'],
]);

const digestHashes = new Map<string, string>([
  ['2b0e03021a', 'sha256'],
  ['2a864886f70d0205', 'sha256'],
  ['608648016503040201', 'sha256'],
  ['608648016503040202', 'sha384'],
  ['608648016503040203', 'sha512'],
  ['608648016503040204', 'sha224'],
  ['608648016503040205', 'sha512-224'],
  ['608648016503040206', 'sha512-256'],
]);

// RFC 5929 tls-server-end-point uses the certificate signature's digest.
export function tlsServerEndPoint(certificate: Buffer | undefined): Buffer | undefined {
  if (certificate === undefined || certificate.length === 0) return undefined;
  try {
    const outer = readDer(certificate, 0, 0x30);
    const tbs = readDer(outer.value, 0, 0x30);
    const algorithm = readDer(outer.value, tbs.end, 0x30);
    const oid = readDer(algorithm.value, 0, 0x06);
    const name = oid.value.toString('hex');
    let hash = signatureHashes.get(name);
    if (name === '2a864886f70d01010a') {
      hash = 'sha256';
      if (oid.end < algorithm.value.length) {
        const parameters = readDer(algorithm.value, oid.end, 0x30);
        if (parameters.value[0] === 0xa0) {
          const explicit = readDer(parameters.value, 0, 0xa0);
          const digest = readDer(explicit.value, 0, 0x30);
          hash = digestHashes.get(readDer(digest.value, 0, 0x06).value.toString('hex'));
        }
      }
    }
    return hash === undefined ? undefined : createHash(hash).update(certificate).digest();
  } catch {
    return undefined;
  }
}

function readDer(input: Buffer, offset: number, tag: number): { value: Buffer; end: number } {
  if (input[offset] !== tag || offset + 2 > input.length) throw new Error('Invalid DER');
  const first = input[offset + 1]!;
  let length = first;
  let start = offset + 2;
  if (first >= 0x80) {
    const bytes = first & 0x7f;
    if (bytes === 0 || bytes > 4 || start + bytes > input.length) throw new Error('Invalid DER length');
    length = 0;
    for (let index = 0; index < bytes; index++) length = length * 256 + input[start + index]!;
    start += bytes;
  }
  const end = start + length;
  if (end > input.length) throw new Error('Invalid DER length');
  return { value: input.subarray(start, end), end };
}
