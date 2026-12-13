import { isValidSocketPath } from './socket-path.js';

export interface ProtocolOptionsToValidate {
  readonly host?: string;
  readonly socketPath?: string;
  readonly port?: number;
  readonly protocolVersion?: string;
  readonly maxMessageBytes?: number;
  readonly maxBufferedBytes?: number;
}

export function validateProtocolOptions(options: ProtocolOptionsToValidate, label: string): void {
  if (options.socketPath !== undefined && !isValidSocketPath(options.socketPath)) {
    throw new TypeError(label + ' socketPath must be non-empty and contain no embedded zero byte');
  }
  if (options.host !== undefined && (options.host.length === 0 || options.host.includes('\0'))) {
    throw new TypeError(label + ' host must be non-empty and contain no zero byte');
  }
  if (options.protocolVersion !== undefined && options.protocolVersion !== '3.0' && options.protocolVersion !== '3.2') {
    throw new TypeError('protocolVersion must be "3.0" or "3.2"');
  }
  if (options.port !== undefined && (!Number.isInteger(options.port) || options.port < 0 || options.port > 65535)) {
    throw new RangeError(label + ' port must be between 0 and 65535');
  }
  validateBufferLimits(options.maxMessageBytes, options.maxBufferedBytes);
}

function validateBufferLimits(maxMessageBytes: number | undefined, maxBufferedBytes: number | undefined): void {
  if (maxMessageBytes !== undefined && (!Number.isSafeInteger(maxMessageBytes) || maxMessageBytes < 8 || maxMessageBytes > 0x7fff_ffff)) {
    throw new RangeError('maxMessageBytes must be between 8 and 2147483647');
  }
  if (maxBufferedBytes !== undefined && (!Number.isSafeInteger(maxBufferedBytes) || maxBufferedBytes < 8)) {
    throw new RangeError('maxBufferedBytes must be an integer of at least 8');
  }
  const messageLimit = maxMessageBytes ?? 64 * 1024 * 1024;
  const bufferLimit = maxBufferedBytes ?? Math.max(messageLimit + 64 * 1024, 1024 * 1024);
  if (bufferLimit < messageLimit) {
    throw new RangeError('maxBufferedBytes must be at least maxMessageBytes');
  }
}

