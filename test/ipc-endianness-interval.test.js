import { describe, it, expect } from 'vitest';
import { IntervalUnit, columnFromArray, interval, int16, tableFromColumns, tableFromIPC, tableToIPC } from '../src/index.js';
import { decodeIPC } from '../src/decode/decode-ipc.js';
import { createTable } from '../src/decode/table-from-ipc.js';
import { Endianness } from '../src/constants.js';

describe('IPC decoding', () => {
  it('throws on big-endian data instead of misreading it', () => {
    const bytes = tableToIPC(tableFromColumns({ v: columnFromArray([-32768, 1], int16()) }));
    const data = decodeIPC(bytes);
    expect(createTable(data).getChild('v').at(0)).toBe(-32768);
    data.schema.endianness = Endianness.Big;
    expect(() => createTable(data)).toThrow('Big-endian');
  });

  it('decodes month/day/nano intervals with nanoseconds beyond safe integers', () => {
    const nanos = 8820212087008106548n;
    const type = interval(IntervalUnit.MONTH_DAY_NANO);
    const col = columnFromArray([[1493908993, -474729930, nanos], [1, 2, -nanos]], type);
    const bytes = tableToIPC(tableFromColumns({ v: col }));
    for (const useBigInt of [false, true]) {
      const v = tableFromIPC(bytes, { useBigInt }).getChild('v');
      expect([...v.at(0)]).toStrictEqual([1493908993, -474729930, Number(nanos)]);
      expect([...v.at(1)]).toStrictEqual([1, 2, Number(-nanos)]);
    }
  });
});
