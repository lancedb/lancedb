// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import {
  type BlobDescriptor,
  type BlobDescriptorSource,
  toNativeBlobDescriptor,
} from "../lancedb/blob";
import {
  BlobFile as NativeBlobFile,
  type Table as NativeTable,
} from "../lancedb/native";
import { LocalTable } from "../lancedb/table";

const UINT32_MAX = 0xffff_ffff;
const UINT64_MAX = 0xffff_ffff_ffff_ffffn;
const UINT64_OVERFLOW = 1n << 64n;

function makeDescriptor(
  overrides: Partial<BlobDescriptor> = {},
  sourceOverrides: Partial<BlobDescriptorSource> = {},
): BlobDescriptor {
  return {
    kind: 2,
    position: 0n,
    size: 128n,
    // biome-ignore lint/style/useNamingConvention: Matches the SQL descriptor field.
    blob_id: 1,
    // biome-ignore lint/style/useNamingConvention: Matches the SQL descriptor field.
    blob_uri: "",
    ...overrides,
    source: {
      uri: "s3://fixture/table.lance",
      version: 1n,
      // biome-ignore lint/style/useNamingConvention: Matches the SQL descriptor field.
      committed_at_micros: 1795627189287568n,
      branch: null,
      column: "image",
      // biome-ignore lint/style/useNamingConvention: Matches the SQL descriptor field.
      row_reference: 0n,
      // biome-ignore lint/style/useNamingConvention: Matches the SQL descriptor field.
      row_is_address: false,
      ...sourceOverrides,
    },
  };
}

function mockLocalTable() {
  const openBlobFile = jest
    .fn()
    .mockResolvedValue(Object.create(NativeBlobFile.prototype));
  const table = new LocalTable({
    openBlobFile,
  } as unknown as NativeTable);
  return { table, openBlobFile };
}

describe("toNativeBlobDescriptor", () => {
  it("accepts valid boundary values for uint8, uint32, and uint64 fields", async () => {
    const minDescriptor = makeDescriptor(
      {
        kind: 0,
        position: 0n,
        size: 0n,
        // biome-ignore lint/style/useNamingConvention: Matches the SQL descriptor field.
        blob_id: 0,
      },
      {
        version: 0n,
        // biome-ignore lint/style/useNamingConvention: Matches the SQL descriptor field.
        committed_at_micros: 0n,
        // biome-ignore lint/style/useNamingConvention: Matches the SQL descriptor field.
        row_reference: 0n,
      },
    );
    expect(toNativeBlobDescriptor(minDescriptor)).toEqual({
      kind: 0,
      position: 0n,
      size: 0n,
      blobId: 0,
      blobUri: "",
      source: {
        uri: "s3://fixture/table.lance",
        version: 0n,
        committedAtMicros: 0n,
        branch: undefined,
        column: "image",
        rowReference: 0n,
        rowIsAddress: false,
      },
    });

    const maxDescriptor = makeDescriptor(
      {
        kind: 255,
        position: UINT64_MAX,
        size: UINT64_MAX,
        // biome-ignore lint/style/useNamingConvention: Matches the SQL descriptor field.
        blob_id: UINT32_MAX,
      },
      {
        version: UINT64_MAX,
        // biome-ignore lint/style/useNamingConvention: Matches the SQL descriptor field.
        committed_at_micros: UINT64_MAX,
        // biome-ignore lint/style/useNamingConvention: Matches the SQL descriptor field.
        row_reference: UINT64_MAX,
      },
    );

    const { table, openBlobFile } = mockLocalTable();
    await table.openBlobFile(maxDescriptor);

    expect(openBlobFile).toHaveBeenCalledTimes(1);
    expect(openBlobFile).toHaveBeenCalledWith(
      {
        kind: 255,
        position: UINT64_MAX,
        size: UINT64_MAX,
        blobId: UINT32_MAX,
        blobUri: "",
        source: {
          uri: "s3://fixture/table.lance",
          version: UINT64_MAX,
          committedAtMicros: UINT64_MAX,
          branch: undefined,
          column: "image",
          rowReference: UINT64_MAX,
          rowIsAddress: false,
        },
      },
      undefined,
    );
  });

  it.each([-1, 256, 4294967297, 1.5, Number.NaN, Number.POSITIVE_INFINITY])(
    "rejects invalid kind %p with TypeError before calling native openBlobFile",
    async (kind) => {
      const { table, openBlobFile } = mockLocalTable();
      const descriptor = makeDescriptor({ kind });

      expect(() => toNativeBlobDescriptor(descriptor)).toThrow(TypeError);
      await expect(table.openBlobFile(descriptor)).rejects.toThrow(TypeError);
      expect(openBlobFile).not.toHaveBeenCalled();
    },
  );

  it.each([-1, 4294967296, 1.5, Number.NaN, Number.POSITIVE_INFINITY])(
    "rejects invalid blob_id %p with TypeError before calling native openBlobFile",
    async (blobId) => {
      const { table, openBlobFile } = mockLocalTable();
      // biome-ignore lint/style/useNamingConvention: Matches the SQL descriptor field.
      const descriptor = makeDescriptor({ blob_id: blobId });

      expect(() => toNativeBlobDescriptor(descriptor)).toThrow(TypeError);
      await expect(table.openBlobFile(descriptor)).rejects.toThrow(TypeError);
      expect(openBlobFile).not.toHaveBeenCalled();
    },
  );

  it("rejects overflowing uint64 bigints with TypeError", async () => {
    const cases: BlobDescriptor[] = [
      makeDescriptor({ position: UINT64_OVERFLOW }),
      makeDescriptor({ size: UINT64_OVERFLOW }),
      makeDescriptor({}, { version: UINT64_OVERFLOW }),
      makeDescriptor(
        {},
        {
          // biome-ignore lint/style/useNamingConvention: Matches the SQL descriptor field.
          committed_at_micros: UINT64_OVERFLOW,
        },
      ),
      makeDescriptor(
        {},
        {
          // biome-ignore lint/style/useNamingConvention: Matches the SQL descriptor field.
          row_reference: UINT64_OVERFLOW,
        },
      ),
    ];

    for (const descriptor of cases) {
      const { table, openBlobFile } = mockLocalTable();
      expect(() => toNativeBlobDescriptor(descriptor)).toThrow(TypeError);
      await expect(table.openBlobFile(descriptor)).rejects.toThrow(TypeError);
      expect(openBlobFile).not.toHaveBeenCalled();
    }
  });

  it("reads each descriptor and source property once to prevent getter TOCTOU races", async () => {
    let kindReads = 0;
    let blobIdReads = 0;
    const descriptor = makeDescriptor();

    Object.defineProperty(descriptor, "kind", {
      enumerable: true,
      get() {
        kindReads += 1;
        return kindReads === 1 ? 2 : 256;
      },
    });
    Object.defineProperty(descriptor, "blob_id", {
      enumerable: true,
      get() {
        blobIdReads += 1;
        return blobIdReads === 1 ? 7 : 4294967296;
      },
    });

    const native = toNativeBlobDescriptor(descriptor);
    expect(kindReads).toBe(1);
    expect(blobIdReads).toBe(1);
    expect(native.kind).toBe(2);
    expect(native.blobId).toBe(7);

    let bypassKindReads = 0;
    const invalidFirstKind = makeDescriptor();
    Object.defineProperty(invalidFirstKind, "kind", {
      enumerable: true,
      get() {
        bypassKindReads += 1;
        return bypassKindReads === 1 ? 256 : 2;
      },
    });
    const { table, openBlobFile } = mockLocalTable();
    await expect(table.openBlobFile(invalidFirstKind)).rejects.toThrow(
      TypeError,
    );
    expect(bypassKindReads).toBe(1);
    expect(openBlobFile).not.toHaveBeenCalled();

    let bypassBlobIdReads = 0;
    const invalidFirstBlobId = makeDescriptor();
    Object.defineProperty(invalidFirstBlobId, "blob_id", {
      enumerable: true,
      get() {
        bypassBlobIdReads += 1;
        return bypassBlobIdReads === 1 ? 4294967296 : 1;
      },
    });
    expect(() => toNativeBlobDescriptor(invalidFirstBlobId)).toThrow(TypeError);
    expect(bypassBlobIdReads).toBe(1);
  });

  it("rejects non-string metadata fields, non-boolean row_is_address, and array containers with TypeError", async () => {
    const cases: unknown[] = [
      [],
      makeDescriptor({
        // biome-ignore lint/style/useNamingConvention: Matches the SQL descriptor field.
        blob_uri: null as unknown as string,
      }),
      makeDescriptor({}, { uri: 123 as unknown as string }),
      makeDescriptor({}, { column: null as unknown as string }),
      makeDescriptor({}, { branch: 42 as unknown as string }),
      makeDescriptor(
        {},
        {
          // biome-ignore lint/style/useNamingConvention: Matches the SQL descriptor field.
          row_is_address: "false" as unknown as boolean,
        },
      ),
      { ...makeDescriptor(), source: [] },
    ];

    for (const descriptor of cases) {
      const { table, openBlobFile } = mockLocalTable();
      expect(() =>
        toNativeBlobDescriptor(descriptor as BlobDescriptor),
      ).toThrow(TypeError);
      await expect(
        table.openBlobFile(descriptor as BlobDescriptor),
      ).rejects.toThrow(TypeError);
      expect(openBlobFile).not.toHaveBeenCalled();
    }
  });
});
