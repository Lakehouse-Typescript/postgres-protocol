import { PostgresProtocolError } from '../errors.js';
import type { FunctionCallInput, FunctionCallParameter, WireFormat } from '../types.js';
import { BufferReader, BufferWriter, encodeBackendMessage } from './codec.js';
import { expandFormats } from './messages.js';

export function decodeFunctionCall(body: Buffer): FunctionCallInput {
  const reader = new BufferReader(body);
  const functionOid = reader.readUInt32();
  const formatCount = reader.readUInt16();
  const formats: WireFormat[] = [];
  for (let index = 0; index < formatCount; index++) formats.push(readFormat(reader));
  const count = reader.readUInt16();
  const expanded = expandFormats(formats, count);
  const parameters: FunctionCallParameter[] = [];
  for (let index = 0; index < count; index++) {
    parameters.push({ format: expanded[index]!, value: readFunctionValue(reader) });
  }
  const resultFormat = readFormat(reader);
  reader.assertDone();
  return { functionOid, parameters, resultFormat };
}

export function encodeFunctionCall(input: FunctionCallInput): Buffer {
  if (!Number.isSafeInteger(input.functionOid) || input.functionOid < 0 || input.functionOid > 0xffff_ffff) {
    throw new RangeError('Function OID must be an unsigned 32-bit integer');
  }
  if (input.parameters.length > 0xffff) throw new RangeError('Too many function arguments');
  const writer = new BufferWriter().writeUInt32(input.functionOid).writeUInt16(input.parameters.length);
  for (const parameter of input.parameters) writer.writeInt16(validateFormat(parameter.format));
  writer.writeUInt16(input.parameters.length);
  for (const parameter of input.parameters) writeFunctionValue(writer, parameter.value);
  writer.writeInt16(validateFormat(input.resultFormat));
  return encodeBackendMessage('F', writer.toBuffer());
}

export function encodeFunctionResponse(value: Buffer | null): Buffer {
  const writer = new BufferWriter();
  writeFunctionValue(writer, value);
  return encodeBackendMessage('V', writer.toBuffer());
}

export function decodeFunctionResponse(body: Buffer): Buffer | null {
  const reader = new BufferReader(body);
  const value = readFunctionValue(reader);
  reader.assertDone();
  return value;
}

function readFunctionValue(reader: BufferReader): Buffer | null {
  const length = reader.readInt32();
  return length === -1 ? null : reader.readBytes(length);
}

function writeFunctionValue(writer: BufferWriter, value: Buffer | null): void {
  if (value === null) {
    writer.writeInt32(-1);
  } else {
    if (!Buffer.isBuffer(value)) throw new TypeError('Function values must be buffers or null');
    writer.writeInt32(value.length).writeBytes(value);
  }
}

function readFormat(reader: BufferReader): WireFormat {
  const format = reader.readInt16();
  if (format !== 0 && format !== 1) throw new PostgresProtocolError('Invalid function format code');
  return format;
}

function validateFormat(format: WireFormat): WireFormat {
  if (format !== 0 && format !== 1) throw new TypeError('Function format must be 0 or 1');
  return format;
}
