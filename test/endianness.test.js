import { describe, it, expect } from "vitest";
import { Endianness, Version, tableFromIPC } from '../src/index.js';
import { EOS, MAGIC, MessageHeader } from '../src/constants.js';
import { decodeIPC } from '../src/decode/decode-ipc.js';
import { Builder } from '../src/encode/builder.js';
import { writeMessage } from '../src/encode/message.js';
import { MemorySink } from '../src/encode/sink.js';

// the encoder writes the endianness of the host platform, so to get
// big endian inputs we write the schema flatbuffer by hand

function encodeSchema(builder, endianness) {
  const fieldsOffset = builder.addOffsetVector([]);
  return builder.addObject(4, b => {
    b.addInt16(0, endianness, Endianness.Little);
    b.addOffset(1, fieldsOffset, 0);
  });
}

function writeSchemaMessage(builder, endianness) {
  writeMessage(
    builder,
    MessageHeader.Schema,
    encodeSchema(builder, endianness),
    0
  );
  builder.addBuffer(EOS);
}

function streamBytes(endianness) {
  const builder = new Builder(new MemorySink());
  writeSchemaMessage(builder, endianness);
  return builder.sink.finish();
}

function fileBytes(endianness) {
  const builder = new Builder(new MemorySink());
  builder.addBuffer(MAGIC);
  writeSchemaMessage(builder, endianness);

  // write file footer
  const schemaOffset = encodeSchema(builder, endianness);
  builder.finish(
    builder.addObject(5, b => {
      b.addInt16(0, Version.V5, Version.V1);
      b.addOffset(1, schemaOffset, 0);
    })
  );
  const size = builder.offset();
  builder.addInt32(0);
  builder.addInt32(-1);
  builder.flush();
  const tail = new Uint8Array(4);
  new DataView(tail.buffer).setInt32(0, size, true);
  builder.sink.write(tail);
  builder.sink.write(MAGIC);
  return builder.sink.finish();
}

const error = 'Big endian Arrow data is not supported.';

describe('endianness', () => {
  it('decodes little endian stream format', () => {
    const bytes = streamBytes(Endianness.Little);
    expect(decodeIPC(bytes).schema.endianness).toBe(Endianness.Little);
    expect(tableFromIPC(bytes).schema.endianness).toBe(Endianness.Little);
  });

  it('decodes little endian file format', () => {
    const bytes = fileBytes(Endianness.Little);
    expect(decodeIPC(bytes).schema.endianness).toBe(Endianness.Little);
    expect(tableFromIPC(bytes).schema.endianness).toBe(Endianness.Little);
  });

  it('throws on big endian stream format', () => {
    const bytes = streamBytes(Endianness.Big);
    expect(() => decodeIPC(bytes)).toThrow(error);
    expect(() => tableFromIPC(bytes)).toThrow(error);
  });

  it('throws on big endian file format', () => {
    const bytes = fileBytes(Endianness.Big);
    expect(() => decodeIPC(bytes)).toThrow(error);
    expect(() => tableFromIPC(bytes)).toThrow(error);
  });
});
