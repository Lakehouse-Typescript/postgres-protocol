import type { Duplex } from 'node:stream';

export function writeStream(stream: Duplex, data: Buffer): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    if (stream.destroyed) {
      reject(new Error('Connection is closed'));
      return;
    }
    stream.write(data, (error?: Error | null) => {
      if (error != null) {
        reject(error);
      } else {
        resolve();
      }
    });
  });
}
