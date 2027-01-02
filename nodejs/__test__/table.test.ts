// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as fs from "fs";
import { getEventListeners } from "node:events";
import { pathToFileURL } from "node:url";
import { runInNewContext } from "node:vm";
import * as path from "path";
import * as tmp from "tmp";

import {
  AutoQuery,
  type BlobInput,
  type BlobMode,
  BranchContents,
  type CompactionOptions,
  Connection,
  InvalidInputError,
  MatchQuery,
  NotSupportedError,
  PhraseQuery,
  Query,
  Table,
  TableDelta,
  TableDeltaReader,
  TagContents,
  UnsupportedMetadataError,
  VectorQuery,
  blob,
  col,
  connect,
  isBlobField,
  makeJsonField,
  tokenize,
} from "../lancedb";
import {
  Table as ArrowTable,
  Field,
  FixedSizeList,
  Float32,
  Float64,
  Int32,
  Int64,
  List,
  Map_,
  Schema,
  SchemaLike,
  Struct,
  Type,
  Uint8,
  Utf8,
  fromRecordsToBuffer,
  makeArrowTable,
} from "../lancedb/arrow";
import * as arrow from "../lancedb/arrow";
import {
  EmbeddingFunction,
  LanceSchema,
  TextEmbeddingFunction,
  getRegistry,
  register,
} from "../lancedb/embedding";
import { type FtsOptions, Index, type IndexOptions } from "../lancedb/indices";
import {
  type Table as NativeTable,
  experimentalFunctionsEnabled,
  tokenize as nativeTokenize,
} from "../lancedb/native";
import {
  BooleanQuery,
  Occur,
  Operator,
  instanceOfFullTextQuery,
} from "../lancedb/query";
import { LocalTable } from "../lancedb/table";
import {
  type ApacheArrow,
  arrow18,
  arrowVersions,
  latestArrow,
} from "./arrow_versions";

describe.each(arrowVersions)(
  "Given a table",
  // biome-ignore lint/suspicious/noExplicitAny: <explanation>
  (arrow: any) => {
    let tmpDir: tmp.DirResult;
    let table: Table;

    const schema: InstanceType<ApacheArrow["Schema"]> = new arrow.Schema([
      new arrow.Field("id", new arrow.Float64(), true),
    ]);

    beforeEach(async () => {
      tmpDir = tmp.dirSync({ unsafeCleanup: true });
      const conn = await connect(tmpDir.name);
      table = await conn.createEmptyTable("some_table", schema);
    });
    afterEach(() => tmpDir.removeCallback());

    it("be displayable", async () => {
      expect(table.display()).toMatch(
        /NativeTable\(some_table, uri=.*, read_consistency_interval=None\)/,
      );
      table.close();
      expect(table.display()).toBe("ClosedTable(some_table)");
    });

    it("should let me add data", async () => {
      await table.add([{ id: 1 }, { id: 2 }]);
      await table.add([{ id: 1 }]);
      await expect(table.countRows()).resolves.toBe(3);
    });

    it("creates and adds Arrow tables with large string and binary columns", async () => {
      const data = new arrow.Table({
        text: arrow.vectorFromArray(["alpha", "beta"], new arrow.LargeUtf8()),
        bytes: arrow.vectorFromArray(
          [Buffer.from("one"), Buffer.from("two")],
          new arrow.LargeBinary(),
        ),
      });
      const conn = await connect(tmpDir.name);
      const largeTable = await conn.createTable("large_columns", data);
      await largeTable.add(data);

      const rows = await largeTable.query().toArray();
      expect(rows.map((row) => row.text)).toEqual([
        "alpha",
        "beta",
        "alpha",
        "beta",
      ]);
      expect(rows.map((row) => Buffer.from(row.bytes).toString())).toEqual([
        "one",
        "two",
        "one",
        "two",
      ]);
      const fields = (await largeTable.schema()).fields;
      expect(fields.map((field) => field.type.typeId)).toEqual([
        arrow.Type.LargeUtf8,
        arrow.Type.LargeBinary,
      ]);
    });

    it("preserves distinct binary values in Dictionary columns", async () => {
      const int32 = new arrow.Int32();
      const binDict = () => new arrow.Dictionary(new arrow.Binary(), int32);
      const largeDict = new arrow.Dictionary(new arrow.LargeBinary(), int32);
      const listItem = new arrow.Field("item", binDict(), true);
      const structItem = new arrow.Field("item", binDict(), true);
      const mapEntries = new arrow.Struct([
        new arrow.Field("key", new arrow.Utf8(), false),
        new arrow.Field("value", binDict(), true),
      ]);
      const mapType = new arrow.Map_(
        new arrow.Field("entries", mapEntries, false),
      );
      const schema = new arrow.Schema([
        new arrow.Field("id", int32, false),
        new arrow.Field("binary", binDict(), true),
        new arrow.Field("large", largeDict, true),
        new arrow.Field("list", new arrow.List(listItem), true),
        new arrow.Field("struct", new arrow.Struct([structItem]), true),
        new arrow.Field("map", mapType, true),
      ]);
      const sub = new Uint8Array([9, 0x80, 1, 9]).subarray(1, 3);
      const values = [
        Buffer.from([0x80, 1]),
        Buffer.from([0x81, 1]),
        Buffer.from("1,2"),
        new Uint8Array([1, 2]),
        Buffer.alloc(0),
        null,
      ];
      const expected = [[0x80, 1], [0x81, 1], [49, 44, 50], [1, 2], [], null];
      const row = (id: number, value: Uint8Array | null) => ({
        id,
        binary: value,
        large: value,
        list: value === null ? null : [value, sub],
        struct: value === null ? null : { item: value },
        map: value === null ? null : new Map([["key", value]]),
      });

      const conn = await connect(tmpDir.name);
      const created = [row(0, values[0]), row(1, values[1])];
      const tbl = await conn.createTable("dict_bin", created, { schema });
      await tbl.add([2, 3, 4, 5].map((index) => row(index, values[index])));
      const upsert = tbl.mergeInsert("id").whenMatchedUpdateAll();
      await upsert
        .whenNotMatchedInsertAll()
        .execute([row(3, values[3]), row(6, values[0])]);

      const rows = await (await conn.openTable("dict_bin")).query().toArray();
      rows.sort((a, b) => a.id - b.id);
      const bytes = (value?: Uint8Array | null) =>
        value == null ? null : [...value];
      const want = [...expected, expected[0]];
      expect(rows.map((item) => bytes(item.binary))).toEqual(want);
      expect(rows.map((item) => bytes(item.large))).toEqual(want);
      expect(rows.map((item) => bytes(item.struct?.item))).toEqual(want);
      expect(rows.map((item) => bytes(item.map?.toJSON().key))).toEqual(want);
      expect([...rows[1].list].map(bytes)).toEqual([
        [0x81, 1],
        [0x80, 1],
      ]);

      const equal = [values[0], sub, values[4], new Uint8Array(0)];
      const dedup = makeArrowTable(
        equal.map((value, id) => row(id, value)),
        { schema },
      );
      expect(dedup.getChild("binary")?.data[0].dictionary?.length).toBe(2);
    });

    it("preserves distinct values in fixed-size binary Dictionary columns", () => {
      const type = new arrow.Dictionary(
        new arrow.FixedSizeBinary(2),
        new arrow.Int32(),
      );
      const schema = new arrow.Schema([new arrow.Field("v", type, true)]);
      const store = (...values: unknown[]) =>
        makeArrowTable(
          values.map((v) => ({ v })),
          { schema },
        )
          .toArray()
          .map((row) => [...row.v]);
      expect(store(Buffer.from([0x80, 1]), Buffer.from([0x81, 1]))).toEqual([
        [0x80, 1],
        [0x81, 1],
      ]);
      // Arrow writes other typed arrays item by item, not as their raw bytes.
      const buffer = Buffer.from([1, 2]);
      expect(store(new Uint16Array([0x0201, 0]), buffer)).toEqual([
        [1, 0],
        [1, 2],
      ]);
      expect(() => store(buffer, [1, 2])).toThrow();
    });

    it("writes DateMillisecond and Timestamp columns from Arrow tables", async () => {
      const first = Date.UTC(2024, 5, 15, 12);
      const second = -1000;
      const third = Date.UTC(2050, 0, 1);
      const makeTable = (ids: number[], values: number[]) => {
        const makeColumn = (type: unknown) =>
          arrow.makeVector(
            arrow.makeData({
              type,
              data: new BigInt64Array(values.map(BigInt)),
            }),
          );
        return new arrow.Table({
          id: arrow.vectorFromArray(ids, new arrow.Int32()),
          date: makeColumn(new arrow.DateMillisecond()),
          ts: makeColumn(new arrow.TimestampMillisecond()),
        });
      };
      const conn = await connect(tmpDir.name);
      const temporal = await conn.createTable(
        "temporal",
        makeTable([1], [first]),
      );
      await temporal.add(makeTable([2, 3], [second, third]));
      await temporal
        .mergeInsert("id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute(makeTable([3, 4], [first, third]));

      const rows = await temporal.query().toArray();
      rows.sort((a, b) => a.id - b.id);
      expect(rows.map((row) => [row.id, Number(row.date), row.ts])).toEqual([
        [1, first, first],
        [2, second, second],
        [3, first, first],
        [4, third, third],
      ]);
    });

    it("rounds numbers written to Float16 columns", async () => {
      const float16 = new arrow.Float16();
      const item = new arrow.Field("item", float16, true);
      const dictionary = new arrow.Dictionary(float16, new arrow.Int32());
      const mapOf = new arrow.Map_(
        new arrow.Field(
          "entries",
          new arrow.Struct([
            new arrow.Field("key", new arrow.Utf8(), false),
            new arrow.Field("value", float16, true),
          ]),
          false,
        ),
      );
      const schema = new arrow.Schema([
        new arrow.Field("id", new arrow.Int32(), true),
        new arrow.Field("scalar", float16, true),
        new arrow.Field("vector", new arrow.FixedSizeList(4, item), true),
        new arrow.Field("typed", new arrow.FixedSizeList(4, item), true),
        new arrow.Field("list", new arrow.List(item), true),
        new arrow.Field("struct", new arrow.Struct([item]), true),
        new arrow.Field("map", mapOf, true),
        new arrow.Field("dictionary", dictionary, true),
        new arrow.Field(
          "dictionaries",
          new arrow.List(
            new arrow.Field(
              "item",
              new arrow.Dictionary(float16, new arrow.Int32()),
              true,
            ),
          ),
          true,
        ),
      ]);
      const values = [0.5, 1e-8, 100000, 2049];
      const rounded = [0.5, 0, Infinity, 2048];
      const row = (id: number, i: number) => ({
        id,
        scalar: values[i],
        vector: values,
        typed: new Float32Array(values),
        list: [...values, 3n, null],
        struct: { item: values[i] },
        map: new Map([["key", values[i]]]),
        dictionary: values[i],
        dictionaries: new Float32Array(values),
      });
      const conn = await connect(tmpDir.name);
      const halves = await conn.createTable("halves", [row(1, 1)], { schema });
      await halves.add([row(2, 2), { id: 3 }]);
      await halves
        .mergeInsert("id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute([row(2, 3), row(4, 2)]);

      const rows = await halves.query().toArray();
      rows.sort((a, b) => a.id - b.id);
      for (const [index, i] of [
        [0, 1],
        [1, 3],
        [3, 2],
      ]) {
        const { scalar, vector, typed, list, struct, map, dictionary } =
          rows[index];
        expect([scalar, struct.item, map.toJSON().key, dictionary]).toEqual(
          Array(4).fill(rounded[i]),
        );
        expect([...vector]).toEqual(rounded);
        expect([...typed]).toEqual(rounded);
        expect([...rows[index].dictionaries]).toEqual(rounded);
        expect([...list]).toEqual([...rounded, 3, null]);
      }
      expect(rows[2].scalar).toBeNull();
      expect(rows[2].vector).toBeNull();
      await expect(
        halves.add([{ id: 5, vector: [1n, 2, 3, 4] }]),
      ).rejects.toThrow(TypeError);
    });

    it("should support a foreign Float64 vector schema end to end", async () => {
      const conn = await connect(tmpDir.name);
      const schema = new arrow.Schema([
        new arrow.Field("resource_id", new arrow.Int32(), false),
        new arrow.Field(
          "vector",
          new arrow.FixedSizeList(
            3,
            new arrow.Field("value", new arrow.Float64(), true),
          ),
          false,
        ),
      ]);
      const data = [
        {
          // biome-ignore lint/style/useNamingConvention: matches the reported schema
          resource_id: 0,
          vector: [0.1, 0.1, 0.1],
        },
      ];

      const resources = await conn.createTable("resources", data, { schema });

      const existing = await resources
        .query()
        .where("resource_id = 0")
        .limit(1)
        .toArray();
      expect(existing).toHaveLength(1);

      const matched = await resources
        .search(Float64Array.from(data[0].vector))
        .limit(1)
        .toArray();
      expect(matched).toHaveLength(1);
      expect(matched[0]["resource_id"]).toBe(0);
    });

    it("writes Arrow columns that share memory", async () => {
      const makeTable = (values: number[]) => {
        const all = arrow.vectorFromArray(values, new arrow.Float64());
        const current = all.slice(1, values.length);
        return new arrow.Table({
          previous: all.slice(0, values.length - 1),
          current,
          copy: current,
          struct: arrow.makeVector(
            arrow.makeData({
              type: new arrow.Struct([
                new arrow.Field("a", all.type, true),
                new arrow.Field("b", all.type, true),
              ]),
              nullCount: 0,
              children: [current.data[0], current.data[0]],
            }),
          ),
          last: arrow.vectorFromArray(values.slice(1), new arrow.Float64()),
        });
      };
      const conn = await connect(tmpDir.name);
      const shared = await conn.createTable("shared", makeTable([1, 2, 3, 4]));
      await shared.add(makeTable([4, 5, 6]));

      const rows = await shared.query().toArray();
      expect(
        rows.map(({ previous, current, copy, struct, last }) => [
          previous,
          current,
          copy,
          struct.a,
          struct.b,
          last,
        ]),
      ).toEqual([2, 3, 4, 5, 6].map((v) => [v - 1, v, v, v, v, v]));
    });

    it("should support branches", async () => {
      await table.add([{ id: 1 }]);
      expect(await table.countRows()).toBe(1);

      expect(table.currentBranch()).toBeNull();

      // fork an isolated, writable branch from main
      const branch = await (await table.branches()).create("exp");
      expect(branch.currentBranch()).toBe("exp");
      expect(await branch.countRows()).toBe(1);
      await branch.add([{ id: 2 }]);
      expect(await branch.countRows()).toBe(2);
      // main is untouched by branch writes
      expect(await table.countRows()).toBe(1);

      // listed, with main (null) as the parent
      const list = await (await table.branches()).list();
      expect(Object.keys(list)).toContain("exp");
      expect(list["exp"].parentBranch).toBeNull();

      // fromRef="main" is equivalent to the default
      await (await table.branches()).create("exp2", "main");
      const list2 = await (await table.branches()).list();
      expect(list2["exp2"].parentBranch).toBeNull();

      // checkout returns a handle scoped to the branch's latest
      const checkedOut = await (await table.branches()).checkout("exp");
      expect(checkedOut.currentBranch()).toBe("exp");
      expect(await checkedOut.countRows()).toBe(2);

      // delete removes it
      await (await table.branches()).delete("exp");
      await (await table.branches()).delete("exp2");
      const after = await (await table.branches()).list();
      expect(Object.keys(after)).not.toContain("exp");
    });

    it("should open a branch via open_table", async () => {
      const db = await connect(tmpDir.name);
      await table.add([{ id: 1 }]);
      const branch = await (await table.branches()).create("exp");
      await branch.add([{ id: 2 }]);

      // open_table(..., { branch }) returns a handle scoped to the branch
      const opened = await db.openTable("some_table", undefined, {
        branch: "exp",
      });
      expect(await opened.countRows()).toBe(2);
      // opening without branch still tracks main
      expect(await (await db.openTable("some_table")).countRows()).toBe(1);
    });

    it("should open a branch at a version isolated from main and HEAD", async () => {
      const db = await connect(tmpDir.name);
      // main: a single fork-point row
      const t = await db.createTable("bv_table", [{ id: 0 }]);
      const mainV1 = await t.version();

      // fork "exp", then advance exp AND main independently past the fork so
      // they diverge while sharing version numbers
      const exp = await (await t.branches()).create("exp");
      await exp.add([{ id: 1 }]); // exp: {0, 1}
      const expV2 = await exp.version();
      await exp.add([{ id: 2 }]); // exp HEAD: {0, 1, 2}
      await t.add([{ id: 100 }, { id: 101 }, { id: 102 }]); // main HEAD: {0,100,101,102}
      expect(await t.version()).toBe(expV2);

      // open exp at the shared version: the data must be exp's, not main's.
      // count alone cannot prove this (main@v2 also exists), so assert
      // provenance by content.
      const pinned = await db.openTable("bv_table", undefined, {
        branch: "exp",
        version: expV2,
      });
      expect(await pinned.countRows()).toBe(2); // not exp HEAD (3), not main@v2 (4)
      expect(await pinned.countRows("id = 1")).toBe(1); // exp's post-fork row
      expect(await pinned.countRows("id = 100")).toBe(0); // main's rows invisible

      // the same coordinate is reachable directly via branches().checkout(name, version)
      const pinnedDirect = await (await t.branches()).checkout("exp", expV2);
      expect(await pinnedDirect.countRows()).toBe(2);

      // the HEADs are unaffected
      expect(
        await (
          await db.openTable("bv_table", undefined, { branch: "exp" })
        ).countRows(),
      ).toBe(3);
      expect(await (await db.openTable("bv_table")).countRows()).toBe(4);

      // version-only (no branch) time-travels main itself: its fork-point
      // version holds only main's first row, and the shared version number
      // resolves to main's data, not the branch's ("opens main at the version")
      const oldMain = await db.openTable("bv_table", undefined, {
        version: mainV1,
      });
      expect(await oldMain.countRows()).toBe(1);
      const sharedOnMain = await db.openTable("bv_table", undefined, {
        version: expV2,
      });
      expect(await sharedOnMain.countRows()).toBe(4); // main@v2, not exp@v2 (2)

      // detached head: writing to a pinned version is rejected
      await expect(pinned.add([{ id: 9 }])).rejects.toThrow(
        /cannot be modified/,
      );

      // a nonexistent version is rejected -- on main, and on a branch (a
      // distinct resolution path, on the branch's manifests)
      await expect(
        db.openTable("bv_table", undefined, { version: 9999 }),
      ).rejects.toThrow();
      await expect(
        db.openTable("bv_table", undefined, { branch: "exp", version: 9999 }),
      ).rejects.toThrow();

      // checkoutLatest re-attaches the pinned handle to the BRANCH's HEAD
      // (writable again), not main's HEAD (4), and not staying pinned (2)
      await pinned.checkoutLatest();
      expect(await pinned.countRows()).toBe(3); // exp HEAD
      await pinned.add([{ id: 3 }]);
      expect(await pinned.countRows()).toBe(4); // writable again
    });

    it("should open historical versions and independent branches after main adds an external base", async () => {
      const dbDir = tmp.dirSync({ unsafeCleanup: true });
      try {
        const db = await connect(dbDir.name);
        const main = await db.createTable("ext_base_snapshot", [{ id: 1 }]);
        const mainV1 = await main.version();
        const exp = await (await main.branches()).create("exp");
        await exp.add([{ id: 2 }]);

        const mediaUri = "s3://external-bucket/media";
        await main.addBases(mediaUri);

        // Latest main now references the cross-store base and rejects without a grant.
        await expect(db.openTable("ext_base_snapshot")).rejects.toThrow(
          /base_store_params/,
        );

        // Both the independent branch and the earlier main version do not reference
        // the external base and must open directly without granting main's base.
        const openedExp = await db.openTable("ext_base_snapshot", undefined, {
          branch: "exp",
        });
        expect(openedExp.currentBranch()).toBe("exp");
        expect(await openedExp.countRows()).toBe(2);

        const openedV1 = await db.openTable("ext_base_snapshot", undefined, {
          version: mainV1,
        });
        expect(openedV1.currentBranch()).toBeNull();
        expect(await openedV1.countRows()).toBe(1);

        const openedMainV1 = await db.openTable(
          "ext_base_snapshot",
          undefined,
          { branch: "main", version: mainV1 },
        );
        expect(openedMainV1.currentBranch()).toBeNull();
        expect(await openedMainV1.countRows()).toBe(1);
      } finally {
        dbDir.removeCallback();
      }
    });

    it("rejects invalid branch inputs", async () => {
      const branches = await table.branches();
      await expect(branches.create("")).rejects.toThrow("non-empty");
      await expect(branches.checkout("")).rejects.toThrow("non-empty");
      await expect(branches.delete("")).rejects.toThrow("non-empty");
      await expect(branches.create("bad", "main", -1)).rejects.toThrow(
        "non-negative",
      );
    });

    it("should show table stats", async () => {
      await table.add([{ id: 1 }, { id: 2 }]);
      await table.add([{ id: 1 }]);
      await expect(table.stats()).resolves.toEqual({
        fragmentStats: {
          lengths: {
            max: 2,
            mean: 1,
            min: 1,
            p25: 1,
            p50: 2,
            p75: 2,
            p99: 2,
          },
          numFragments: 2,
          numSmallFragments: 2,
        },
        numIndices: 0,
        numRows: 3,
        numDeletedRows: 0,
        // Full on-disk size of the two data files, footers and metadata included.
        totalBytes: 550,
      });

      // Index files count toward totalBytes too (only deletion files and
      // manifests are excluded).
      await table.createIndex("id", { config: Index.btree() });
      const statsWithIndex = await table.stats();
      expect(statsWithIndex.numIndices).toBe(1);
      expect(statsWithIndex.totalBytes).toBeGreaterThan(550);

      // Both rows with id = 1 are deleted, but that empties the second
      // fragment, which is dropped outright rather than kept with a deletion
      // file, so only the row marked in the surviving fragment is counted.
      await table.delete("id = 1");
      const stats = await table.stats();
      expect(stats.numRows).toBe(1);
      expect(stats.numDeletedRows).toBe(1);
      expect(stats.fragmentStats.numFragments).toBe(1);
    });

    it("should overwrite data if asked", async () => {
      const addRes = await table.add([{ id: 1 }, { id: 2 }]);
      expect(addRes).toHaveProperty("version");
      expect(addRes.version).toBe(2);
      await table.add([{ id: 1 }], { mode: "overwrite" });
      await expect(table.countRows()).resolves.toBe(1);
    });

    it("adds input without rows", async () => {
      await table.add([{ id: 1 }, { id: 2 }]);
      const noRows = () => table.query().where("id > 9").toArrow();
      const other = new arrow.Schema([
        new arrow.Field("name", new arrow.Utf8(), true),
      ]);
      const names = async () =>
        (await table.schema()).fields.map((field) => field.name);

      await table.add([]);
      await table.add(await noRows());
      await expect(table.add(new arrow.Table(other))).rejects.toThrow(
        "'name' does not exist",
      );
      await expect(table.countRows()).resolves.toBe(2);

      await table.add([], { mode: "overwrite" });
      await expect(table.countRows()).resolves.toBe(0);
      await expect(names()).resolves.toEqual(["id"]);

      await table.add([{ id: 3 }]);
      await table.add(await noRows(), { mode: "overwrite" });
      await expect(table.countRows()).resolves.toBe(0);
      await expect(names()).resolves.toEqual(["id"]);

      await table.add([{ id: 4 }]);
      await table.add(new arrow.Table(other), { mode: "overwrite" });
      await expect(table.countRows()).resolves.toBe(0);
      await expect(names()).resolves.toEqual(["name"]);
    });

    it("should invoke the progress callback", async () => {
      const events: import("../lancedb").WriteProgress[] = [];
      await table.add([{ id: 1 }, { id: 2 }, { id: 3 }], {
        progress: (p) => events.push(p),
      });

      expect(events.length).toBeGreaterThan(0);
      const last = events[events.length - 1];
      expect(last.done).toBe(true);
      // Earlier callbacks must have done=false.
      for (const ev of events.slice(0, -1)) {
        expect(ev.done).toBe(false);
      }
      // outputRows reflects the rows added in this call, not table size.
      expect(last.outputRows).toBe(3);
      // The input source (an array) reports a row count, so totalRows is set.
      expect(last.totalRows).toBe(3);
      // outputRows is monotonic.
      for (let i = 1; i < events.length; i++) {
        expect(events[i].outputRows).toBeGreaterThanOrEqual(
          events[i - 1].outputRows,
        );
      }
    });

    it("should swallow errors thrown from the progress callback", async () => {
      const warn = jest
        .spyOn(console, "warn")
        .mockImplementation(() => undefined);
      try {
        const res = await table.add([{ id: 1 }, { id: 2 }], {
          progress: () => {
            throw new Error("callback bomb");
          },
        });
        expect(res.version).toBeGreaterThan(0);
        expect(warn).toHaveBeenCalled();
      } finally {
        warn.mockRestore();
      }
    });

    it("reports rejected progress promises without interrupting a completed append", async () => {
      const error = new Error("write observer failed");
      let reject!: (reason: Error) => void;
      const pending = new Promise<void>((_resolve, rejectPromise) => {
        reject = rejectPromise;
      });
      // Prevent Jest from treating the baseline's escaped rejection as
      // a harness error. The missing warning is the regression assertion.
      pending.catch(() => undefined);
      const progress = jest.fn(
        (snapshot: import("../lancedb").WriteProgress) =>
          snapshot.done ? pending : undefined,
      );
      const warn = jest
        .spyOn(console, "warn")
        .mockImplementation(() => undefined);
      try {
        const initialCount = await table.countRows();
        const result = await table.add([{ id: 1 }, { id: 2 }], { progress });
        expect(result.version).toBeGreaterThan(0);
        expect(progress).toHaveBeenCalledWith(
          expect.objectContaining({ done: true }),
        );
        expect(await table.countRows()).toBe(initialCount + 2);
        reject(error);
        await new Promise<void>((resolve) => setImmediate(resolve));
        expect(warn).toHaveBeenCalledWith(
          "Table.add progress callback threw:",
          error,
        );
      } finally {
        warn.mockRestore();
      }
    });

    it("should let me close the table", async () => {
      expect(table.isOpen()).toBe(true);
      table.close();
      expect(table.isOpen()).toBe(false);
      expect(table.countRows()).rejects.toThrow("Table some_table is closed");
    });

    it("should let running calls finish when the table is closed", async () => {
      await table.add([{ id: 1 }, { id: 2 }]);
      const handle = (table as unknown as { inner: NativeTable }).inner;
      const counting = Array.from({ length: 20 }, () => table.countRows());
      const failing = table.countRows("no_such_column = 1");
      const failed = expect(failing).rejects.toThrow("no_such_column");

      table.close();
      expect(table.isOpen()).toBe(false);
      expect(table.display()).toBe("ClosedTable(some_table)");
      expect(() => table.close()).not.toThrow();
      await expect(table.countRows()).rejects.toThrow(
        "Table some_table is closed",
      );

      await expect(Promise.all(counting)).resolves.toEqual(Array(20).fill(2));
      await failed;
      // The native table is released with its last call, not when it is
      // garbage collected.
      expect(handle.isOpen()).toBe(false);
    });

    it("should let calls with several steps finish when the table is closed", async () => {
      const conn = await connect(tmpDir.name);
      const adding = table.add([{ id: 1 }]);
      table.close();
      await expect(adding).resolves.toHaveProperty("version");

      table = await conn.openTable("some_table");
      const addingColumn = table.addColumns(
        new arrow.Field("at", new arrow.TimestampMillisecond(), true),
      );
      table.close();
      await expect(addingColumn).resolves.toHaveProperty("version");

      // A Date past year 9999 makes the update read the schema first.
      const at = new Date("+010000-02-03T04:05:06.789Z");
      table = await conn.openTable("some_table");
      const updating = table.update({ values: { at } });
      table.close();
      await expect(updating).resolves.toHaveProperty("rowsUpdated", 1);

      table = await conn.openTable("some_table");
      const [row] = await table.query().toArray();
      expect(row.id).toBe(1);
      expect(new Date(row.at)).toEqual(at);

      const prewarming = table.prewarmData(["id"]);
      table.close();
      await expect(prewarming).rejects.toThrow(
        "only supported on remote tables",
      );
    });

    it("should let me update values", async () => {
      await table.add([{ id: 1 }]);
      expect(await table.countRows("id == 1")).toBe(1);
      expect(await table.countRows("id == 7")).toBe(0);
      const updateRes = await table.update({ id: "7" });
      expect(updateRes).toHaveProperty("version");
      expect(updateRes.version).toBe(3);
      expect(updateRes).toHaveProperty("rowsUpdated");
      expect(updateRes.rowsUpdated).toBe(1);
      expect(await table.countRows("id == 1")).toBe(0);
      expect(await table.countRows("id == 7")).toBe(1);
      await table.add([{ id: 2 }]);
      // Test Map as input
      await table.update(new Map(Object.entries({ id: "10" })), {
        where: "id % 2 == 0",
      });
      expect(await table.countRows("id == 2")).toBe(0);
      expect(await table.countRows("id == 7")).toBe(1);
      expect(await table.countRows("id == 10")).toBe(1);
    });

    it("should let me update values with `values`", async () => {
      await table.add([{ id: 1 }]);
      expect(await table.countRows("id == 1")).toBe(1);
      expect(await table.countRows("id == 7")).toBe(0);
      await table.update({ values: { id: 7 } });
      expect(await table.countRows("id == 1")).toBe(0);
      expect(await table.countRows("id == 7")).toBe(1);
      await table.add([{ id: 2 }]);
      // Test Map as input
      await table.update({
        values: {
          id: "10",
        },
        where: "id % 2 == 0",
      });
      expect(await table.countRows("id == 2")).toBe(0);
      expect(await table.countRows("id == 7")).toBe(1);
      expect(await table.countRows("id == 10")).toBe(1);
    });

    it("should let me update values with `valuesSql`", async () => {
      await table.add([{ id: 1 }]);
      expect(await table.countRows("id == 1")).toBe(1);
      expect(await table.countRows("id == 7")).toBe(0);
      await table.update({
        valuesSql: {
          id: "7",
        },
      });
      expect(await table.countRows("id == 1")).toBe(0);
      expect(await table.countRows("id == 7")).toBe(1);
      await table.add([{ id: 2 }]);
      // Test Map as input
      await table.update({
        valuesSql: {
          id: "10",
        },
        where: "id % 2 == 0",
      });
      expect(await table.countRows("id == 2")).toBe(0);
      expect(await table.countRows("id == 7")).toBe(1);
      expect(await table.countRows("id == 10")).toBe(1);

      // Explicit undefined values alongside valuesSql should not throw TypeError
      await table.update({
        values: undefined,
        valuesSql: { id: "id + 1" },
        where: "id == 10",
        // biome-ignore lint/suspicious/noExplicitAny: runtime option shape test
      } as any);
      expect(await table.countRows("id == 11")).toBe(1);

      // Explicit undefined valuesSql alongside values should work too
      await table.update({
        values: { id: 12 },
        valuesSql: undefined,
        where: "id == 11",
        // biome-ignore lint/suspicious/noExplicitAny: runtime option shape test
      } as any);
      expect(await table.countRows("id == 12")).toBe(1);

      // Passing both values and valuesSql should reject instead of silently dropping valuesSql
      await expect(
        table.update({
          values: { id: 99 },
          valuesSql: { id: "id + 1" },
          // biome-ignore lint/suspicious/noExplicitAny: runtime option shape test
        } as any),
      ).rejects.toThrow("Only one of 'values' or 'valuesSql' can be provided");

      // Passing neither (both undefined) should reject clearly
      await expect(
        table.update({
          values: undefined,
          valuesSql: undefined,
          // biome-ignore lint/suspicious/noExplicitAny: runtime option shape test
        } as any),
      ).rejects.toThrow("Either 'values' or 'valuesSql' must be provided");
    });

    it("should still support legacy string updates on columns named values or valuesSql", async () => {
      const db = await connect(tmpDir.name);
      const named = await db.createTable("named_update_cols", [
        { values: "a", valuesSql: "b" },
      ]);
      await named.update({ values: "'x'", valuesSql: "'y'" });
      const [row] = await named.query().toArray();
      expect(row.values).toBe("x");
      expect(row.valuesSql).toBe("y");
    });

    it("updates a binary column from a SharedArrayBuffer", async () => {
      const db = await connect(tmpDir.name);
      const binaries = await db.createTable(
        "binaries",
        new arrow.Table({
          bytes: arrow.vectorFromArray([Buffer.from([1])], new arrow.Binary()),
        }),
      );
      const shared = new SharedArrayBuffer(3);
      new Uint8Array(shared).set([0, 128, 255]);

      await binaries.update({ values: { bytes: shared } });

      const [row] = await binaries.query().toArray();
      expect(Array.from(row.bytes)).toEqual([0, 128, 255]);
    });

    it("should let me update float values to NaN and Infinity", async () => {
      const db = await connect(tmpDir.name);
      const floats = await db.createTable("floats", [
        { id: 1, price: 1.5 },
        { id: 2, price: 2.5 },
        { id: 3, price: 3.5 },
        { id: 4, price: 4.5 },
      ]);
      await floats.update({ values: { price: NaN }, where: "id = 1" });
      await floats.update({ values: { price: Infinity }, where: "id = 2" });
      await floats.update({ values: { price: -Infinity }, where: "id = 3" });

      const rows = await floats.query().toArray();
      const price = (id: number) => rows.find((row) => row.id === id).price;
      expect(price(1)).toBeNaN();
      expect(price(2)).toBe(Infinity);
      expect(price(3)).toBe(-Infinity);
      expect(price(4)).toBe(4.5);
    });

    it("rejects vectors whose length differs from the column", async () => {
      const db = await connect(tmpDir.name);
      const vector = (item: arrow.Float) =>
        new arrow.FixedSizeList(3, new arrow.Field("item", item, true));
      const schemaOf = (type: arrow.DataType) =>
        new arrow.Schema([
          new arrow.Field("id", new arrow.Int32(), true),
          new arrow.Field("v", type, true),
        ]);
      const message = (length: number, row: number, column = "v") =>
        `Expected a vector of length 3 for column '${column}' but found length ${length} at row ${row}`;

      for (const item of [
        new arrow.Float16(),
        new arrow.Float32(),
        new arrow.Float64(),
      ]) {
        const schema = schemaOf(vector(item));
        const table = await db.createTable(
          "vector_lengths",
          [{ id: 1, v: [1, 2, 3] }],
          { schema, mode: "overwrite" },
        );
        for (const v of [[4, 5, 6, 7], [4, 5], new Float32Array([4, 5])]) {
          const rows = [
            { id: 1, v: null },
            { id: 2, v },
          ];
          const error = message(v.length, 1);
          await expect(table.add(rows)).rejects.toThrow(error);
          await expect(table.add(rows, { mode: "overwrite" })).rejects.toThrow(
            error,
          );
          await expect(
            table
              .mergeInsert("id")
              .whenMatchedUpdateAll()
              .whenNotMatchedInsertAll()
              .execute(rows),
          ).rejects.toThrow(error);
          await expect(
            db.createTable("vector_lengths_new", rows, { schema }),
          ).rejects.toThrow(error);
        }
        const stored = await table.query().toArray();
        expect(stored.map((row) => Array.from(row.v))).toEqual([[1, 2, 3]]);
      }

      // Vectors inside structs and lists
      const inStruct = new arrow.Struct([
        new arrow.Field("e", vector(new arrow.Float32()), true),
      ]);
      await expect(
        db.createTable("vector_lengths_struct", [{ id: 1, v: { e: [1] } }], {
          schema: schemaOf(inStruct),
        }),
      ).rejects.toThrow(message(1, 0, "v.e"));
      const multivector = new arrow.List(
        new arrow.Field("item", vector(new arrow.Float32()), true),
      );
      await expect(
        db.createTable(
          "vector_lengths_list",
          [
            { id: 1, v: [[1, 2, 3]] },
            {
              id: 2,
              v: [
                [1, 2, 3],
                [1, 2, 3, 4],
              ],
            },
          ],
          { schema: schemaOf(multivector) },
        ),
      ).rejects.toThrow(message(4, 1));

      // Vectors inside Maps and Lists of Structs
      const inMap = new arrow.Map_(
        new arrow.Field(
          "entries",
          new arrow.Struct([
            new arrow.Field("key", new arrow.Utf8(), false),
            new arrow.Field("value", vector(new arrow.Float32()), true),
          ]),
          false,
        ),
      );
      await expect(
        db.createTable(
          "vector_lengths_map_long",
          [{ id: 1, v: new Map([["a", [1, 2, 3, 4]]]) }],
          { schema: schemaOf(inMap) },
        ),
      ).rejects.toThrow(message(4, 0));
      await expect(
        db.createTable(
          "vector_lengths_map_short",
          [
            { id: 1, v: new Map([["a", [1, 2, 3]]]) },
            { id: 2, v: new Map([["a", [1, 2]]]) },
          ],
          { schema: schemaOf(inMap) },
        ),
      ).rejects.toThrow(message(2, 1));

      const listOfStructs = new arrow.List(
        new arrow.Field("item", inStruct, true),
      );
      await expect(
        db.createTable(
          "vector_lengths_list_struct",
          [
            { id: 1, v: [null, { e: [1, 2, 3] }] },
            { id: 2, v: [{ e: [1, 2, 3, 4] }] },
          ],
          { schema: schemaOf(listOfStructs) },
        ),
      ).rejects.toThrow(message(4, 1));

      const fslOfStructs = new arrow.FixedSizeList(
        1,
        new arrow.Field("item", inStruct, true),
      );
      await expect(
        db.createTable(
          "vector_lengths_fsl_struct",
          [{ id: 1, v: [{ e: [1, 2] }] }],
          { schema: schemaOf(fslOfStructs) },
        ),
      ).rejects.toThrow(message(2, 0));
    });

    it("writes ArrayBuffer values to binary columns", async () => {
      const db = await connect(tmpDir.name);
      const schema = new arrow.Schema([
        new arrow.Field("id", new arrow.Int32(), true),
        new arrow.Field("v", new arrow.Binary(), true),
        new arrow.Field("fixed", new arrow.FixedSizeBinary(2), true),
      ]);
      const row = (id: number, ...bytes: number[]) => {
        const v = new Uint8Array(bytes).buffer;
        return { id, v, fixed: v };
      };
      const table = await db.createTable("array_buffers", [row(1, 1, 2)], {
        schema,
      });
      await table.add([row(2, 3, 4), { id: 3, v: null, fixed: null }]);
      await table
        .mergeInsert("id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute([row(3, 5, 6), row(4, 7, 8)]);

      const stored = await table.query().toArray();
      stored.sort((a, b) => a.id - b.id);
      expect(stored.map(({ v }) => Array.from(v))).toEqual([
        [1, 2],
        [3, 4],
        [5, 6],
        [7, 8],
      ]);
      expect(stored.map(({ fixed }) => Array.from(fixed))).toEqual(
        stored.map(({ v }) => Array.from(v)),
      );
    });

    it("rejects binary values whose length differs from the column", async () => {
      const db = await connect(tmpDir.name);
      const binary = new arrow.FixedSizeBinary(4);
      const schemaOf = (type: arrow.DataType) =>
        new arrow.Schema([
          new arrow.Field("id", new arrow.Int32(), true),
          new arrow.Field("v", type, true),
        ]);
      const message = (length: number, row: number, column = "v") =>
        `Expected a binary value of 4 bytes for column '${column}' but found ${length} bytes at row ${row}`;

      const schema = schemaOf(binary);
      const table = await db.createTable(
        "binary_lengths",
        [{ id: 1, v: Buffer.from([1, 2, 3, 4]) }],
        { schema },
      );
      for (const v of [Buffer.from([5, 6]), new Uint8Array([5, 6, 7, 8, 9])]) {
        const rows = [
          { id: 2, v: null },
          { id: 3, v },
        ];
        const error = message(v.length, 1);
        await expect(table.add(rows)).rejects.toThrow(error);
        await expect(
          table
            .mergeInsert("id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute(rows),
        ).rejects.toThrow(error);
        await expect(
          db.createTable("binary_lengths_new", rows, { schema }),
        ).rejects.toThrow(error);
        expect(() => makeArrowTable(rows, { schema })).toThrow(error);
      }
      await table.add([{ id: 2, v: new Uint8Array([5, 6, 7, 8]) }]);
      const stored = await table.query().toArray();
      expect(stored.map((row) => Array.from(row.v))).toEqual([
        [1, 2, 3, 4],
        [5, 6, 7, 8],
      ]);

      // Binary values inside lists, structs and maps
      const field = (name: string) => new arrow.Field(name, binary, true);
      const nested: [arrow.DataType, unknown, string][] = [
        [
          new arrow.List(field("item")),
          [Buffer.alloc(4), Buffer.alloc(2)],
          "v",
        ],
        [new arrow.Struct([field("e")]), { e: Buffer.alloc(2) }, "v.e"],
        [
          new arrow.Map_(
            new arrow.Field(
              "entries",
              new arrow.Struct([
                new arrow.Field("key", new arrow.Utf8(), false),
                field("value"),
              ]),
              false,
            ),
          ),
          new Map([["k", Buffer.alloc(2)]]),
          "v",
        ],
      ];
      for (const [type, v, column] of nested) {
        await expect(
          db.createTable("binary_lengths_nested", [{ id: 1, v }], {
            schema: schemaOf(type),
          }),
        ).rejects.toThrow(message(2, 0, column));
      }

      // Structs given as a Map or a positional array, inside a list or as
      // the value of a map
      const struct = new arrow.Struct([field("e")]);
      const structTypes = [
        new arrow.List(new arrow.Field("item", struct, true)),
        new arrow.Map_(
          new arrow.Field(
            "entries",
            new arrow.Struct([
              new arrow.Field("key", new arrow.Utf8(), false),
              new arrow.Field("value", struct, true),
            ]),
            false,
          ),
        ),
      ];
      for (const e of [Buffer.alloc(2), Buffer.alloc(6)]) {
        // Arrow reads a Map subclass by property, not with get()
        const MapRow = class extends Map {
          e = e;
        };
        for (const structValue of [new Map([["e", e]]), [e], new MapRow()]) {
          const values = [[structValue], new Map([["k", structValue]])];
          for (const [i, type] of structTypes.entries()) {
            const rows = [{ id: 1, v: values[i] }];
            expect(() =>
              makeArrowTable(rows, { schema: schemaOf(type) }),
            ).toThrow(message(e.length, 0));
          }
        }
      }
    });

    it("finds dates in second and nanosecond columns by their value", async () => {
      const db = await connect(tmpDir.name);
      const schema = new arrow.Schema([
        new arrow.Field("id", new arrow.Int32(), true),
        new arrow.Field("s", new arrow.TimestampSecond(), true),
        new arrow.Field("ns", new arrow.TimestampNanosecond(), true),
      ]);
      const date = new Date("2026-12-11T10:00:00.123Z");
      const row = { id: 1, s: date, ns: date };
      const table = await db.createTable("date_units", [row], { schema });
      const found = () =>
        table.countRows(
          "s = timestamp '2026-12-11 10:00:00' AND ns = timestamp '2026-12-11 10:00:00.123'",
        );

      expect(await found()).toBe(1);
      await table
        .mergeInsert("id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute([row, { ...row, id: 2 }]);
      expect(await found()).toBe(2);
      // `update` stores the same values
      await table.update({ values: { s: date, ns: date } });
      expect(await found()).toBe(2);
    });

    it("finds the same timestamp in mixed and separate writes", async () => {
      const db = await connect(tmpDir.name);
      const schema = new arrow.Schema([
        new arrow.Field("at", new arrow.TimestampNanosecond(), true),
      ]);
      const whole = { at: 1_700_000_000_123 };
      const fractional = { at: whole.at + 0.5 };
      const mixed = await db.createTable("mixed", [whole, fractional], {
        schema,
      });
      const separate = await db.createTable("separate", [whole], { schema });
      await separate.add([fractional]);

      const filter = "at = timestamp '2023-11-14 22:13:20.123'";
      expect(await separate.countRows(filter)).toBe(1);
      expect(await mixed.countRows(filter)).toBe(1);
    });

    it("rejects timestamp overflow in map values during createTable", async () => {
      const db = await connect(tmpDir.name);
      const schema = new arrow.Schema([
        new arrow.Field(
          "events",
          new arrow.Map_(
            new arrow.Field(
              "entries",
              new arrow.Struct([
                new arrow.Field("key", new arrow.Utf8(), false),
                new arrow.Field("value", new arrow.TimestampNanosecond(), true),
              ]),
              false,
            ),
            false,
          ),
          true,
        ),
      ]);

      await expect(
        db.createTable(
          "map_timestamp_overflow",
          [{ events: new Map([["event", new Date("2500-01-01T00:00:00Z")]]) }],
          { schema },
        ),
      ).rejects.toThrow(/out of range/);
      expect(await db.tableNames()).not.toContain("map_timestamp_overflow");

      const inRange = new Date("2025-01-01T00:00:00Z");
      const table = await db.createTable(
        "map_timestamp_in_range",
        [{ events: new Map([["event", inRange]]) }],
        { schema },
      );
      expect(await table.countRows()).toBe(1);
    });

    it("rejects invalid dates in map values during add", async () => {
      const db = await connect(tmpDir.name);
      const schema = new arrow.Schema([
        new arrow.Field(
          "events",
          new arrow.Map_(
            new arrow.Field(
              "entries",
              new arrow.Struct([
                new arrow.Field("key", new arrow.Utf8(), false),
                new arrow.Field("value", new arrow.DateDay(), true),
              ]),
              false,
            ),
            false,
          ),
          true,
        ),
      ]);
      const row = (day: Date) => ({ events: new Map([["day", day]]) });
      const table = await db.createTable(
        "map_date_validation",
        [row(new Date("2025-01-02T00:00:00Z"))],
        { schema },
      );

      await expect(table.add([row(new Date("invalid"))])).rejects.toThrow(
        /Invalid Date/,
      );
      expect(await table.countRows()).toBe(1);
    });

    it("preserves signed zero in floating-point updates", async () => {
      const db = await connect(tmpDir.name);
      const schema = new arrow.Schema([
        new arrow.Field("f32", new arrow.Float32(), true),
        new arrow.Field("f64", new arrow.Float64(), true),
        new arrow.Field(
          "samples",
          new arrow.List(new arrow.Field("item", new arrow.Float64(), true)),
          true,
        ),
      ]);
      const table = await db.createTable(
        "signed_zero",
        [{ f32: 1, f64: 1, samples: [1, 1] }],
        { schema },
      );

      await table.update({ values: { f32: -0, f64: -0, samples: [0, -0] } });

      const [row] = await table.query().toArray();
      expect(row.f32).toBe(-0);
      expect(row.f64).toBe(-0);
      expect(row.samples.get(0)).toBe(0);
      expect(row.samples.get(1)).toBe(-0);
    });

    it.each(["+010000-02-03T04:05:06.789Z", "-000001-12-31T21:00:00.123Z"])(
      "updates temporal columns with a Date outside four-digit years (%s)",
      async (iso) => {
        const db = await connect(tmpDir.name);
        const timestamp = new arrow.TimestampMillisecond("UTC");
        const seconds = new arrow.TimestampSecond();
        const schema = new arrow.Schema([
          new arrow.Field("at", timestamp, true),
          new arrow.Field("day", new arrow.DateDay(), true),
          new arrow.Field(
            "history",
            new arrow.List(new arrow.Field("item", timestamp, true)),
            true,
          ),
          new arrow.Field("atSeconds", seconds, true),
          new arrow.Field(
            "historySeconds",
            new arrow.List(new arrow.Field("item", seconds, true)),
            true,
          ),
          new arrow.Field("label", new arrow.Utf8(), true),
        ]);
        const at = new Date(iso);
        const ordinary = new Date("2025-01-02T03:04:05.123Z");
        const table = await db.createTable(
          "extended_year_dates",
          [
            {
              at,
              day: at,
              history: [ordinary, at],
              atSeconds: at,
              historySeconds: [ordinary, at],
              label: "initial",
            },
          ],
          { schema },
        );

        const values = {
          at,
          day: at,
          history: [ordinary.toISOString(), at, null],
          atSeconds: at,
          historySeconds: [ordinary, at, null],
          label: at,
        };
        await table.update({
          values: iso.startsWith("-")
            ? new Map(Object.entries(values))
            : values,
        });

        const [row] = await table.query().toArray();
        expect(row.at).toBe(at.getTime());
        expect(row.day).toBe(
          Math.floor(at.getTime() / 86_400_000) * 86_400_000,
        );
        expect(Array.from(row.history)).toEqual([
          ordinary.getTime(),
          at.getTime(),
          null,
        ]);
        expect(row.atSeconds).toBe(Math.floor(at.getTime() / 1000) * 1000);
        expect(Array.from(row.historySeconds)).toEqual([
          Math.floor(ordinary.getTime() / 1000) * 1000,
          Math.floor(at.getTime() / 1000) * 1000,
          null,
        ]);
        expect(row.label).toBe(iso);
      },
    );

    it("updates arrays containing SQL expressions through values", async () => {
      const db = await connect(tmpDir.name);
      const element = new arrow.Field("item", new arrow.Float64(), true);
      const floats = new arrow.List(element);
      const nested = new arrow.List(new arrow.Field("item", floats, true));
      const table = await db.createTable(
        "list_updates",
        new arrow.Table({
          id: arrow.vectorFromArray([1, 2], new arrow.Int32()),
          floats: arrow.vectorFromArray([[0], [9]], floats),
          nested: arrow.vectorFromArray([[[0]], [[9]]], nested),
        }),
      );

      await table.update({
        where: "id = 1",
        values: {
          floats: [NaN, Infinity, -Infinity, null, 1.5],
          nested: [[1], [2, 3]],
        },
      });

      const rows = (await table.query().toArray()).sort((a, b) => a.id - b.id);
      expect(rows.map((row) => Array.from(row.floats))).toEqual([
        [NaN, Infinity, -Infinity, null, 1.5],
        [9],
      ]);
      expect(
        rows.map((row) =>
          Array.from(row.nested, (list) =>
            Array.from(list as Iterable<number>),
          ),
        ),
      ).toEqual([[[1], [2, 3]], [[9]]]);
    });

    // https://github.com/lancedb/lancedb/issues/1293
    test.each([new arrow.Float16(), new arrow.Float32(), new arrow.Float64()])(
      "can create empty table with non default float type: %s",
      async (floatType) => {
        const db = await connect(tmpDir.name);

        const data = [
          { text: "hello", vector: Array(512).fill(1.0) },
          { text: "hello world", vector: Array(512).fill(1.0) },
        ];
        const f64Schema = new arrow.Schema([
          new arrow.Field("text", new arrow.Utf8(), true),
          new arrow.Field(
            "vector",
            new arrow.FixedSizeList(512, new arrow.Field("item", floatType)),
            true,
          ),
        ]);

        const f64Table = await db.createEmptyTable("f64", f64Schema, {
          mode: "overwrite",
        });
        try {
          await f64Table.add(data);
          const res = await f64Table.query().toArray();
          expect(res.length).toBe(2);
        } catch (e) {
          expect(e).toBeUndefined();
        }
      },
    );

    it("should be able to omit nullable fields", async () => {
      const db = await connect(tmpDir.name);
      const schema = new arrow.Schema([
        new arrow.Field(
          "vector",
          new arrow.FixedSizeList(
            2,
            new arrow.Field("item", new arrow.Float64()),
          ),
          true,
        ),
        new arrow.Field("item", new arrow.Utf8(), true),
        new arrow.Field("price", new arrow.Float64(), false),
      ]);
      const table = await db.createEmptyTable("test", schema);

      const data1 = { item: "foo", price: 10.0 };
      await table.add([data1]);
      const data2 = { vector: [3.1, 4.1], price: 2.0 };
      await table.add([data2]);
      const data3 = { vector: [5.9, 26.5], item: "bar", price: 3.0 };
      await table.add([data3]);

      let res = await table.query().limit(10).toArray();
      const resVector = res.map((r) =>
        r.vector ? Array.from(r.vector) : null,
      );
      expect(resVector).toEqual([null, data2.vector, data3.vector]);
      const resItem = res.map((r) => r.item);
      expect(resItem).toEqual(["foo", null, "bar"]);
      const resPrice = res.map((r) => r.price);
      expect(resPrice).toEqual([10.0, 2.0, 3.0]);

      const data4 = { item: "foo" };
      // We can't omit a column if it's not nullable
      await expect(table.add([data4])).rejects.toThrow(
        "Append with different schema",
      );

      // But we can alter columns to make them nullable
      await table.alterColumns([{ path: "price", nullable: true }]);
      await table.add([data4]);

      res = (await table.query().limit(10).toArray()).map((r) => ({
        ...r.toJSON(),
        vector: r.vector ? Array.from(r.vector) : null,
      }));
      // Rust fills missing nullable fields with null
      expect(res).toEqual([
        { ...data1, vector: null },
        { ...data2, item: null },
        data3,
        { ...data4, price: null, vector: null },
      ]);
    });

    it("should be able to insert nullable data for non-nullable fields", async () => {
      const db = await connect(tmpDir.name);
      const schema = new arrow.Schema([
        new arrow.Field("x", new arrow.Float64(), false),
        new arrow.Field("id", new arrow.Utf8(), false),
      ]);
      const table = await db.createEmptyTable("test", schema);

      const data1 = { x: 4.1, id: "foo" };
      await table.add([data1]);
      const res = (await table.query().toArray())[0];
      expect(res.x).toEqual(data1.x);
      expect(res.id).toEqual(data1.id);

      const data2 = { x: null, id: "bar" };
      await expect(table.add([data2])).rejects.toThrow(
        "declared as non-nullable but contains null values",
      );

      // But we can alter columns to make them nullable
      await table.alterColumns([{ path: "x", nullable: true }]);
      await table.add([data2]);

      const res2 = await table.query().toArray();
      expect(res2.length).toBe(2);
      expect(res2[0].x).toEqual(data1.x);
      expect(res2[0].id).toEqual(data1.id);
      expect(res2[1].x).toBeNull();
      expect(res2[1].id).toEqual(data2.id);
    });

    it.each([
      ["Int32", new arrow.Int32(), 7],
      ["Int64", new arrow.Int64(), 7n],
      ["Float64", new arrow.Float64(), 7.5],
      ["Utf8", new arrow.Utf8(), "seven"],
      ["Bool", new arrow.Bool(), true],
      ["Binary", new arrow.Binary(), Buffer.from("seven")],
      ["Date32", new arrow.DateDay(), new Date("2026-12-11")],
      [
        "List",
        new arrow.List(new arrow.Field("item", new arrow.Int32(), true)),
        [7],
      ],
      [
        "Struct child",
        new arrow.Struct([
          new arrow.Field("child", new arrow.Int32(), false),
          new arrow.Field("other", new arrow.Int32(), true),
        ]),
        { child: 7, other: 8 },
      ],
    ])(
      "rejects rows that omit a non-nullable %s value",
      async (_name, type, value) => {
        const db = await connect(tmpDir.name);
        const schema = new arrow.Schema([
          new arrow.Field("id", new arrow.Int32(), true),
          new arrow.Field("required", type, false),
        ]);
        const full = { id: 1, required: value };
        const omitted =
          type instanceof arrow.Struct
            ? { id: 2, required: { other: 8 } }
            : { id: 2 };
        const table = await db.createTable("required", [full], { schema });
        const before = (await table.query().toArrow()).toString();

        for (const rows of [
          [full, omitted],
          [omitted, full],
        ]) {
          const error = /non-nullable/;
          await expect(table.add(rows)).rejects.toThrow(error);
          await expect(
            table
              .mergeInsert("id")
              .whenMatchedUpdateAll()
              .whenNotMatchedInsertAll()
              .execute(rows),
          ).rejects.toThrow(error);
          await expect(
            db.createTable("required_new", rows, { schema }),
          ).rejects.toThrow(error);
        }
        expect((await table.query().toArrow()).toString()).toEqual(before);
      },
    );

    it.each([
      ["Int32", new arrow.Int32(), 7],
      ["Int64", new arrow.Int64(), 7n],
      ["Float64", new arrow.Float64(), 7.5],
      ["Utf8", new arrow.Utf8(), "seven"],
      ["Bool", new arrow.Bool(), true],
      ["Binary", new arrow.Binary(), Buffer.from("seven")],
      ["Date32", new arrow.DateDay(), new Date("2026-12-11")],
      [
        "List",
        new arrow.List(new arrow.Field("item", new arrow.Int32(), true)),
        [7],
      ],
    ])(
      "stores null for a %s field that a struct in a list or map leaves out",
      async (_name, type, value) => {
        const db = await connect(tmpDir.name);
        const schemaWith = (nullable: boolean) => {
          const struct = new arrow.Struct([
            new arrow.Field("key", new arrow.Int32(), true),
            new arrow.Field("value", type, nullable),
          ]);
          const entry = new arrow.Struct([
            new arrow.Field("key", new arrow.Utf8(), false),
            new arrow.Field("value", struct, true),
          ]);
          return new arrow.Schema([
            new arrow.Field("id", new arrow.Int32(), true),
            new arrow.Field(
              "list",
              new arrow.List(new arrow.Field("item", struct, true)),
              true,
            ),
            new arrow.Field(
              "map",
              new arrow.Map_(new arrow.Field("entries", entry, false)),
              true,
            ),
          ]);
        };
        const full = { key: 1, value };
        const partial = { key: 2 };
        const rows = [
          { id: 1, list: [full, partial], map: new Map([["a", full]]) },
          { id: 2, list: [partial], map: new Map([["a", partial]]) },
        ];

        const table = await db.createTable("partial", rows, {
          schema: schemaWith(true),
        });
        await table.add(rows);
        const stored = await table.query().toArray();
        expect(stored).toHaveLength(4);
        for (const row of stored) {
          const items = [...row.list];
          const last = items[items.length - 1];
          expect(last.key).toBe(2);
          expect(last.value).toBeNull();
          const [[, inMap]] = [...row.map];
          if (row.id === 1) {
            expect(items[0].value).not.toBeNull();
            expect(inMap.value).not.toBeNull();
          } else {
            expect(inMap.key).toBe(2);
            expect(inMap.value).toBeNull();
          }
        }

        for (const column of ["list", "map"] as const) {
          await expect(
            db.createTable(
              "partial_required",
              rows.map((row) => ({ id: row.id, [column]: row[column] })),
              { schema: schemaWith(false) },
            ),
          ).rejects.toThrow(/non-nullable/);
        }
      },
    );

    it("stores null for undefined elements and omitted struct fields in non-float FixedSizeList", async () => {
      const db = await connect(tmpDir.name);
      const itemStruct = (nullable: boolean) =>
        new arrow.Struct([
          new arrow.Field("role", new arrow.Utf8(), true),
          new arrow.Field("content", new arrow.Utf8(), nullable),
          new arrow.Field("tokens", new arrow.Int32(), nullable),
          new arrow.Field("ok", new arrow.Bool(), nullable),
        ]);
      const schemaWith = (nullable: boolean) =>
        new arrow.Schema([
          new arrow.Field("id", new arrow.Int32(), true),
          new arrow.Field(
            "nums",
            new arrow.FixedSizeList(
              2,
              new arrow.Field("item", new arrow.Int32(), nullable),
            ),
            true,
          ),
          new arrow.Field(
            "bigs",
            new arrow.FixedSizeList(
              2,
              new arrow.Field("item", new arrow.Int64(), nullable),
            ),
            true,
          ),
          new arrow.Field(
            "bools",
            new arrow.FixedSizeList(
              2,
              new arrow.Field("item", new arrow.Bool(), nullable),
            ),
            true,
          ),
          new arrow.Field(
            "items",
            new arrow.FixedSizeList(
              1,
              new arrow.Field("item", itemStruct(nullable), true),
            ),
            true,
          ),
        ]);

      const rows = [
        {
          id: 0,
          nums: [1, 2],
          bigs: [1n, 2n],
          bools: [false, true],
          items: [{ role: "user", content: "hi", tokens: 3, ok: true }],
        },
        {
          id: 1,
          nums: [1, undefined],
          bigs: [1n, undefined],
          bools: [true, undefined],
          items: [{ role: "assistant" }],
        },
        {
          id: 2,
          nums: null,
          bigs: null,
          bools: null,
          items: null,
        },
      ];

      const table = await db.createTable("fsl_undefined", rows, {
        schema: schemaWith(true),
      });
      await table.add(rows);
      const stored = await table.query().toArray();
      expect(stored).toHaveLength(6);
      for (const row of stored) {
        if (row.id === 0) {
          expect([...row.nums]).toEqual([1, 2]);
          expect([...row.bigs]).toEqual([1n, 2n]);
          expect([...row.bools]).toEqual([false, true]);
          const [item] = [...row.items];
          expect(item.role).toBe("user");
          expect(item.content).toBe("hi");
          expect(item.tokens).toBe(3);
          expect(item.ok).toBe(true);
        } else if (row.id === 1) {
          expect([...row.nums]).toEqual([1, null]);
          expect([...row.bigs]).toEqual([1n, null]);
          expect([...row.bools]).toEqual([true, null]);
          const [item] = [...row.items];
          expect(item.role).toBe("assistant");
          expect(item.content).toBeNull();
          expect(item.tokens).toBeNull();
          expect(item.ok).toBeNull();
        } else {
          expect(row.nums).toBeNull();
          expect(row.bigs).toBeNull();
          expect(row.bools).toBeNull();
          expect(row.items).toBeNull();
        }
      }

      // Also verify string FixedSizeList via makeArrowTable (Lance file v2.2
      // does not yet encode FixedSizeList<Utf8> on disk).
      const strSchema = new arrow.Schema([
        new arrow.Field(
          "strs",
          new arrow.FixedSizeList(
            2,
            new arrow.Field("item", new arrow.Utf8(), true),
          ),
          true,
        ),
      ]);
      const strTable = makeArrowTable(
        [{ strs: ["a", undefined] }, { strs: null }],
        { schema: strSchema },
      );
      expect([...strTable.get(0)!.strs]).toEqual(["a", null]);
      expect(strTable.get(1)!.strs).toBeNull();

      await expect(
        db.createTable("fsl_undefined_required", rows.slice(0, 2), {
          schema: schemaWith(false),
        }),
      ).rejects.toThrow(/non-nullable/);

      // All-null Boolean children (both direct FixedSizeList<Bool> and Bool
      // fields nested inside FixedSizeList<Struct>) must serialize as valid
      // Arrow IPC on Arrow 15-20 as well as Arrow 21 across create, add, and
      // mergeInsert.
      const allNullBoolRows = [
        {
          id: 10,
          nums: [1, undefined],
          bigs: [1n, undefined],
          bools: [undefined, undefined],
          items: [{ role: "assistant" }],
        },
        {
          id: 11,
          nums: null,
          bigs: null,
          bools: null,
          items: null,
        },
      ];
      const allNullTable = await db.createTable(
        "fsl_all_null_bool",
        allNullBoolRows,
        { schema: schemaWith(true) },
      );
      await allNullTable.add([
        {
          id: 12,
          nums: [undefined, undefined],
          bigs: [undefined, undefined],
          bools: [undefined, undefined],
          items: [{ role: "system" }],
        },
      ]);
      await allNullTable
        .mergeInsert("id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute([
          {
            id: 13,
            nums: [2, undefined],
            bigs: [2n, undefined],
            bools: [undefined, undefined],
            items: [{ role: "tool" }],
          },
        ]);
      const allNullStored = (await allNullTable.query().toArray()).sort(
        (a, b) => a.id - b.id,
      );
      expect(allNullStored.map((r) => r.id)).toEqual([10, 11, 12, 13]);
      expect([...allNullStored[0].bools]).toEqual([null, null]);
      expect([...allNullStored[0].items][0].ok).toBeNull();
      expect(allNullStored[1].bools).toBeNull();
      expect(allNullStored[1].items).toBeNull();
      expect([...allNullStored[2].bools]).toEqual([null, null]);
      expect([...allNullStored[2].items][0].ok).toBeNull();
      expect([...allNullStored[3].bools]).toEqual([null, null]);
      expect([...allNullStored[3].items][0].ok).toBeNull();

      await expect(
        db.createTable(
          "fsl_all_null_bool_required",
          allNullBoolRows.slice(0, 1),
          {
            schema: schemaWith(false),
          },
        ),
      ).rejects.toThrow(/non-nullable/);

      // Nested List<Bool> inside FixedSizeList<Struct> triggers writer-side
      // child.slice(...) in Arrow 15-20; all-null flags must still serialize
      // cleanly across create, add, and mergeInsert.
      const nestedListBoolSchema = new arrow.Schema([
        new arrow.Field("id", new arrow.Int32(), true),
        new arrow.Field(
          "items",
          new arrow.FixedSizeList(
            1,
            new arrow.Field(
              "item",
              new arrow.Struct([
                new arrow.Field(
                  "flags",
                  new arrow.List(
                    new arrow.Field("item", new arrow.Bool(), true),
                  ),
                  true,
                ),
              ]),
              true,
            ),
          ),
          true,
        ),
      ]);
      const nestedListBoolTable = await db.createTable(
        "fsl_nested_list_bool",
        [{ id: 1, items: [{ flags: [undefined] }] }],
        { schema: nestedListBoolSchema },
      );
      await nestedListBoolTable.add([
        { id: 2, items: [{ flags: [undefined, undefined] }] },
      ]);
      await nestedListBoolTable
        .mergeInsert("id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute([{ id: 3, items: [{ flags: [undefined] }] }]);
      const nestedStored = (await nestedListBoolTable.query().toArray()).sort(
        (a, b) => a.id - b.id,
      );
      expect([...[...nestedStored[0].items][0].flags]).toEqual([null]);
      expect([...[...nestedStored[1].items][0].flags]).toEqual([null, null]);
      expect([...[...nestedStored[2].items][0].flags]).toEqual([null]);

      // Empty Arrow tables built from host-runtime vectors must still
      // serialize cleanly (including on Arrow 15-20 where empty vector-backed
      // tables carry Vector children rather than Data children).
      if (arrow.Table === ArrowTable) {
        const emptyInput = new arrow.Table({
          id: arrow.vectorFromArray([], new arrow.Int32()),
        });
        const emptyTable = await db.createTable(
          "fsl_empty_vector_table",
          emptyInput,
        );
        expect(await emptyTable.countRows()).toBe(0);
        await emptyTable.add([{ id: 1 }]);
        expect(await emptyTable.countRows()).toBe(1);
      }
    });

    it("stores an empty object in a struct column", async () => {
      const conn = await connect(tmpDir.name);
      const docs = await conn.createTable("docs", [
        { id: 1, metadata: { source: "a.pdf" } },
        { id: 2, metadata: {} },
      ]);
      await docs.add([{ id: 3, metadata: {} }]);
      await docs
        .mergeInsert("id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute([
          { id: 1, metadata: {} },
          { id: 4, metadata: {} },
        ]);

      const rows = await docs.query().toArray();
      expect(
        rows
          .map((row) => [row.id, row.metadata?.toJSON()])
          .sort(([a], [b]) => a - b),
      ).toEqual([1, 2, 3, 4].map((id) => [id, { source: null }]));
    });

    it("rejects unknown fields of structs inside lists and maps", async () => {
      const db = await connect(tmpDir.name);
      const item = new arrow.Struct([
        new arrow.Field("id", new arrow.Int32(), true),
        new arrow.Field("name", new arrow.Utf8(), true),
      ]);
      const list = new arrow.List(new arrow.Field("item", item, true));
      const entry = new arrow.Struct([
        new arrow.Field("key", new arrow.Utf8(), false),
        new arrow.Field("value", item, true),
      ]);
      const keyed = new arrow.Struct([
        new arrow.Field("key", item, false),
        new arrow.Field("value", new arrow.Int32(), true),
      ]);
      const schema = new arrow.Schema([
        new arrow.Field("id", new arrow.Int32(), true),
        new arrow.Field("list", list, true),
        new arrow.Field(
          "keyed",
          new arrow.Map_(new arrow.Field("entries", keyed, false)),
          true,
        ),
        new arrow.Field(
          "fixed",
          new arrow.FixedSizeList(1, new arrow.Field("item", item, true)),
          true,
        ),
        new arrow.Field(
          "nested",
          new arrow.List(new arrow.Field("item", list, true)),
          true,
        ),
        new arrow.Field(
          "struct",
          new arrow.Struct([new arrow.Field("list", list, true)]),
          true,
        ),
        new arrow.Field(
          "map",
          new arrow.Map_(new arrow.Field("entries", entry, false)),
          true,
        ),
      ]);
      const known = { id: 1, name: "a" };
      const unknown = { id: 2, title: "b" };
      const rowsWith = (second: Record<string, unknown>) => [
        { id: 1, list: [known] },
        { id: 2, ...second },
      ];

      const table = await db.createEmptyTable("unknown_fields", schema);
      for (const [second, path] of [
        [{ list: [known, unknown] }, "list[1].title"],
        [{ fixed: [unknown] }, "fixed[0].title"],
        [{ nested: [[], [unknown]] }, "nested[1][0].title"],
        [{ struct: { list: [unknown] } }, "struct.list[0].title"],
        [{ map: new Map([["k", unknown]]) }, "map[k].title"],
        // Arrow reads a Map given for a struct like an object.
        [
          { map: new Map([["k", new Map(Object.entries(unknown))]]) },
          "map[k].title",
        ],
        [{ keyed: new Map([[unknown, 1]]) }, "keyed[0].title"],
      ] as [Record<string, unknown>, string][]) {
        const message = `Found field not in schema: ${path} at row 1`;
        const rows = rowsWith(second);
        await expect(table.add(rows)).rejects.toThrow(message);
        await expect(
          table.mergeInsert("id").whenNotMatchedInsertAll().execute(rows),
        ).rejects.toThrow(message);
        await expect(
          db.createTable("unknown_fields_create", rows, { schema }),
        ).rejects.toThrow(message);
      }
      expect(await table.countRows()).toBe(0);

      // An undefined value is the same as a field that is left out, and the
      // keys of a map are not fields.
      await table.add(
        rowsWith({
          list: [null, { ...known, title: undefined }],
          map: new Map([["title", known]]),
          keyed: new Map([[known, 1]]),
        }),
      );
      expect(await table.countRows()).toBe(2);
    });

    it("keeps all struct fields when a value is given as a Map", async () => {
      const inner = new arrow.Struct([
        new arrow.Field("p", new arrow.Int32(), true),
        new arrow.Field("q", new arrow.Utf8(), true),
      ]);
      const meta = new arrow.Struct([
        new arrow.Field("a", new arrow.Int32(), true),
        new arrow.Field("inner", inner, true),
      ]);
      const schema = new arrow.Schema([
        new arrow.Field("id", new arrow.Int32(), true),
        new arrow.Field("meta", meta, true),
      ]);
      const partial = new Map([["a", 1]]);
      const db = await connect(tmpDir.name);
      const tbl = await db.createTable(
        "map_struct",
        [
          { id: 1, meta: partial },
          { id: 2, meta: new Map([["inner", { p: 2 }]]) },
          { id: 3, meta: { inner: new Map([["p", 3]]) } },
        ],
        { schema },
      );
      expect([...partial.keys()]).toEqual(["a"]);

      // The first row of this call is an empty Map.
      await tbl.add([
        { id: 4, meta: new Map() },
        { id: 5, meta: { a: 5, inner: { p: 5, q: "five" } } },
      ]);

      const rows = (await tbl.query().toArray()).sort((x, y) => x.id - y.id);
      expect(
        rows.map((r) => [r.meta.a, r.meta.inner.p, r.meta.inner.q]),
      ).toEqual([
        [1, null, null],
        [null, 2, null],
        [null, 3, null],
        [null, null, null],
        [5, 5, "five"],
      ]);
    });

    it("round-trips plain objects for string-keyed map columns", async () => {
      const intMap = new arrow.Map_(
        new arrow.Field(
          "entries",
          new arrow.Struct([
            new arrow.Field("key", new arrow.Utf8(), false),
            new arrow.Field("value", new arrow.Int32(), true),
          ]),
          false,
        ),
      );
      const structMap = new arrow.Map_(
        new arrow.Field(
          "entries",
          new arrow.Struct([
            new arrow.Field("key", new arrow.Utf8(), false),
            new arrow.Field(
              "value",
              new arrow.Struct([
                new arrow.Field("id", new arrow.Int32(), true),
              ]),
              true,
            ),
          ]),
          false,
        ),
      );
      const schema = new arrow.Schema([
        new arrow.Field("id", new arrow.Int32(), false),
        new arrow.Field("m", intMap, true),
        new arrow.Field("ms", structMap, true),
      ]);
      const db = await connect(tmpDir.name);
      const tbl = await db.createEmptyTable("plain_obj_map", schema);
      await tbl.add([
        { id: 1, m: { a: 1 }, ms: { k: { id: 10 } } },
        { id: 2, m: {}, ms: {} },
      ]);
      await tbl
        .mergeInsert("id")
        .whenNotMatchedInsertAll()
        .execute([{ id: 3, m: { b: 2 }, ms: { k: {} } }]);

      const jsonRows = JSON.parse(JSON.stringify(await tbl.query().toArray()));
      const created = await db.createTable("plain_obj_map_create", jsonRows, {
        schema,
      });
      await created.add([{ id: 4, m: { c: 3 }, ms: { z: { id: 40 } } }]);

      const read = (rows: Record<string, unknown>[]) =>
        rows
          .sort((a, b) => Number(a.id) - Number(b.id))
          .map((row) => ({
            id: row.id,
            m: Array.from(row.m as Iterable<[string, number]>),
            ms: Array.from(
              row.ms as Iterable<[string, Record<string, unknown>]>,
              ([k, v]) => [k, { id: v.id }],
            ),
          }));
      expect(read(await created.query().toArray())).toEqual([
        { id: 1, m: [["a", 1]], ms: [["k", { id: 10 }]] },
        { id: 2, m: [], ms: [] },
        { id: 3, m: [["b", 2]], ms: [["k", { id: null }]] },
        { id: 4, m: [["c", 3]], ms: [["z", { id: 40 }]] },
      ]);

      await expect(
        tbl.add([{ id: 5, m: {}, ms: { k: { id: 1, extra: 2 } } }]),
      ).rejects.toThrow("Found field not in schema: ms[k].extra at row 0");
    });

    it("should support take queries", async () => {
      await table.add([{ id: 1 }, { id: 2 }, { id: 3 }]);
      const res = await table.takeOffsets([1, 2]).toArrow();
      expect(res.getChild("id")?.toJSON()).toEqual([2, 3]);
    });

    it.each([1.7, -1, Number.NaN, Number.POSITIVE_INFINITY, 2 ** 53 + 2])(
      "should reject invalid takeOffsets value %p",
      (offset) => {
        expect(() => table.takeOffsets([0, offset])).toThrow(
          `Offset at index 1 must be a non-negative safe integer, got ${String(offset)}`,
        );
      },
    );

    it("should identify the invalid takeOffsets index", () => {
      expect(() => table.takeOffsets([0, 1, -2])).toThrow(
        "Offset at index 2 must be a non-negative safe integer, got -2",
      );
    });

    it.each([
      ["Int64", new arrow.Int64(), 64],
      ["Uint64", new arrow.Uint64(), 64],
      ["Int32", new arrow.Int32(), 32],
    ])(
      "accepts number and bigint for %s values inside lists, maps and structs",
      async (_name, type, bitWidth) => {
        const db = await connect(tmpDir.name);
        const listOf = (item: arrow.DataType) =>
          new arrow.List(new arrow.Field("item", item, true));
        const struct = new arrow.Struct([
          new arrow.Field("n", type, true),
          new arrow.Field("label", new arrow.Utf8(), true),
        ]);
        const entry = new arrow.Struct([
          new arrow.Field("key", type, false),
          new arrow.Field("value", type, true),
        ]);
        const schema = new arrow.Schema([
          new arrow.Field("id", new arrow.Int32(), true),
          new arrow.Field("list", listOf(type), true),
          new arrow.Field("typed", listOf(type), true),
          new arrow.Field(
            "fixed",
            new arrow.FixedSizeList(2, new arrow.Field("item", type, true)),
            true,
          ),
          new arrow.Field("nested", listOf(listOf(type)), true),
          new arrow.Field("structs", listOf(struct), true),
          new arrow.Field(
            "map",
            new arrow.Map_(new arrow.Field("entries", entry, false)),
            true,
          ),
        ]);
        const rows = [
          {
            id: 1,
            list: [1, 2n, null],
            typed: new Int32Array([1, 2]),
            fixed: [1, 2n],
            nested: [[1], null, [2n]],
            structs: [{ n: 1, label: "a" }, { n: 2n }, null],
            map: new Map<unknown, unknown>([
              [1, 2n],
              [2n, 1],
            ]),
          },
          { id: 2, list: null, typed: new BigInt64Array([3n]), fixed: [3, 4] },
        ];

        const table = await db.createTable("integers", rows, { schema });
        await table.add(rows);
        await table
          .mergeInsert("id")
          .whenMatchedUpdateAll()
          .execute([{ ...rows[0], list: [3] }]);

        const int = (value: number) =>
          bitWidth === 64 ? BigInt(value) : value;
        const stored = await table.query().where("id = 1").toArray();
        expect(stored).toHaveLength(2);
        for (const row of stored) {
          expect([...row.list]).toEqual([int(3)]);
          expect([...row.typed]).toEqual([int(1), int(2)]);
          expect([...row.fixed]).toEqual([int(1), int(2)]);
          const [first, missing, last] = [...row.nested];
          expect([...first]).toEqual([int(1)]);
          expect(missing).toBeNull();
          expect([...last]).toEqual([int(2)]);
          const structs = [...row.structs];
          expect(structs.map((item) => item?.n ?? null)).toEqual([
            int(1),
            int(2),
            null,
          ]);
          expect(structs[0].label).toBe("a");
          expect([...row.map].map(([, value]) => value)).toEqual([
            int(2),
            int(1),
          ]);
        }
        const [second] = await table.query().where("id = 2").toArray();
        expect(second.list).toBeNull();
        expect([...second.typed]).toEqual([int(3)]);

        if (bitWidth === 64) {
          await expect(table.add([{ id: 3, list: [1.5] }])).rejects.toThrow(
            "not an integer",
          );
        }
      },
    );

    it.each([
      ["Duration", new arrow.DurationMillisecond(), 64],
      ["Time64", new arrow.TimeNanosecond(), 64],
      ["Time32", new arrow.TimeMillisecond(), 32],
    ])(
      "accepts number and bigint for %s values",
      async (_name, type, bitWidth) => {
        const db = await connect(tmpDir.name);
        const schema = new arrow.Schema([
          new arrow.Field("id", new arrow.Int32(), true),
          new arrow.Field("value", type, true),
          new arrow.Field(
            "list",
            new arrow.List(new arrow.Field("item", type, true)),
            true,
          ),
          new arrow.Field(
            "struct",
            new arrow.Struct([new arrow.Field("v", type, true)]),
            true,
          ),
        ]);
        const rows = [
          { id: 1, value: 5, list: [1, 2n, null], struct: { v: 3 } },
          { id: 2, value: 6n, list: null, struct: { v: 4n } },
        ];

        const table = await db.createTable("times", rows, { schema });
        await table.add(rows);
        await table
          .mergeInsert("id")
          .whenMatchedUpdateAll()
          .execute([{ ...rows[0], value: 7 }]);

        const int = (value: number) =>
          bitWidth === 64 ? BigInt(value) : value;
        const first = await table.query().where("id = 1").toArray();
        expect(first).toHaveLength(2);
        for (const row of first) {
          expect(row.value).toEqual(int(7));
          expect([...row.list]).toEqual([int(1), int(2), null]);
          expect(row.struct.v).toEqual(int(3));
        }
        const second = await table.query().where("id = 2").toArray();
        expect(second).toHaveLength(2);
        for (const row of second) {
          expect(row.value).toEqual(int(6));
          expect(row.list).toBeNull();
          expect(row.struct.v).toEqual(int(4));
        }

        if (bitWidth === 64) {
          await expect(table.add([{ id: 3, value: 1.5 }])).rejects.toThrow(
            "not an integer",
          );
        }
      },
    );

    it("accepts numbers, strings and bigints for decimal values", async () => {
      const db = await connect(tmpDir.name);
      const type = new arrow.Decimal(2, 10, 128);
      const schema = new arrow.Schema([
        new arrow.Field("id", new arrow.Int32(), true),
        new arrow.Field("value", type, true),
        new arrow.Field(
          "list",
          new arrow.List(new arrow.Field("item", type, true)),
          true,
        ),
        new arrow.Field(
          "struct",
          new arrow.Struct([new arrow.Field("v", type, true)]),
          true,
        ),
      ]);
      const rows = [
        { id: 1, value: 1.25, list: ["1.25", 2n, null], struct: { v: -0.5 } },
        { id: 2, value: "-1.25", list: null, struct: { v: null } },
        { id: 3, value: 3n, list: [], struct: { v: "0.01" } },
        { id: 4, value: null, list: [null], struct: { v: 0 } },
      ];
      // Arrow prints a decimal as its unscaled integer.
      const text = (value: unknown) => (value == null ? null : String(value));
      const stored = async (table: Table) =>
        (await table.query().toArray())
          .sort((a, b) => a.id - b.id)
          .map(({ value, list, struct }) => [
            text(value),
            list && Array.from(list, text),
            text(struct.v),
          ]);
      const expected = [
        ["125", ["125", "200", null], "-50"],
        ["-125", null, null],
        ["300", [], "1"],
        [null, [null], "0"],
      ];

      const created = await db.createTable("created", rows, { schema });
      expect(await stored(created)).toEqual(expected);
      const added = await db.createEmptyTable("added", schema);
      await added.add(rows);
      expect(await stored(added)).toEqual(expected);

      // Rows that a query returned can be written again.
      const merged = await db.createEmptyTable("merged", schema);
      for (const data of [rows, await created.query().toArray()]) {
        await merged
          .mergeInsert("id")
          .whenMatchedUpdateAll()
          .whenNotMatchedInsertAll()
          .execute(data);
        expect(await stored(merged)).toEqual(expected);
      }

      // Text is rounded like in an update.
      for (const value of ["1.255", "-1.255", "1.2549"]) {
        await merged.update({ where: "id = 1", values: { value } });
        await added.delete("id = 1");
        await added.add([{ ...rows[0], value }]);
        expect(await stored(added)).toEqual(await stored(merged));
      }

      await expect(added.add([{ id: 5, value: 1e8 }])).rejects.toThrow(
        "100000000 does not fit in Decimal128(10, 2)",
      );
      expect(await added.countRows()).toBe(4);
    });

    it.each([
      ["Float64", new arrow.Float64()],
      ["Float32", new arrow.Float32()],
      ["Float16", new arrow.Float16()],
    ])("accepts bigint for %s values", async (_name, type) => {
      const db = await connect(tmpDir.name);
      const schema = new arrow.Schema([
        new arrow.Field("id", new arrow.Int32(), true),
        new arrow.Field("value", type, true),
        new arrow.Field(
          "vector",
          new arrow.FixedSizeList(2, new arrow.Field("item", type, true)),
          true,
        ),
        new arrow.Field(
          "list",
          new arrow.List(new arrow.Field("item", type, true)),
          true,
        ),
        new arrow.Field(
          "struct",
          new arrow.Struct([new arrow.Field("v", type, true)]),
          true,
        ),
      ]);
      const rows = [
        {
          id: 1,
          value: 5n,
          vector: [1, 2.5],
          list: [1.5, 2n, null],
          struct: { v: 3n },
        },
        { id: 2, value: 6, vector: [3, 4], list: null, struct: { v: 4.5 } },
      ];

      const table = await db.createTable("floats", rows, { schema });
      await table.add(rows);
      await table
        .mergeInsert("id")
        .whenMatchedUpdateAll()
        .execute([{ ...rows[0], value: 7n }]);

      const first = await table.query().where("id = 1").toArray();
      expect(first).toHaveLength(2);
      for (const row of first) {
        expect(row.value).toBe(7);
        expect([...row.vector]).toEqual([1, 2.5]);
        expect([...row.list]).toEqual([1.5, 2, null]);
        expect(row.struct.v).toBe(3);
      }
      const second = await table.query().where("id = 2").toArray();
      expect(second).toHaveLength(2);
      for (const row of second) {
        expect(row.value).toBe(6);
        expect([...row.vector]).toEqual([3, 4]);
        expect(row.list).toBeNull();
        expect(row.struct.v).toBe(4.5);
      }

      // Int64 values come back from a query as bigint.
      const ints = await db.createTable("ints", [{ id: 3, value: 8n }], {
        schema: new arrow.Schema([
          new arrow.Field("id", new arrow.Int32(), true),
          new arrow.Field("value", new arrow.Int64(), true),
        ]),
      });
      await table.add(await ints.query().toArray());
      const [copied] = await table.query().where("id = 3").toArray();
      expect(copied.value).toBe(8);
    });

    it.each([
      ["Int8", new arrow.Int8(), -128n, 127n],
      ["Uint8", new arrow.Uint8(), 0n, 255n],
      ["Int16", new arrow.Int16(), -32768n, 32767n],
      ["Uint16", new arrow.Uint16(), 0n, 65535n],
      ["Int32", new arrow.Int32(), -(2n ** 31n), 2n ** 31n - 1n],
      ["Uint32", new arrow.Uint32(), 0n, 2n ** 32n - 1n],
      ["Int64", new arrow.Int64(), -(2n ** 63n), 2n ** 63n - 1n],
      ["Uint64", new arrow.Uint64(), 0n, 2n ** 64n - 1n],
      ["Time32", new arrow.TimeSecond(), -(2n ** 31n), 2n ** 31n - 1n],
    ])(
      "rejects %s values the column cannot hold",
      async (name, type, min, max) => {
        const bitWidth = (type as arrow.Int).bitWidth ?? 32;
        const int = (value: bigint) =>
          bitWidth === 64 ? value : Number(value);
        const struct = new arrow.Struct([
          new arrow.Field("n", type, true),
          new arrow.Field("label", new arrow.Utf8(), true),
        ]);
        const schema = new arrow.Schema([
          new arrow.Field("id", new arrow.Int32(), true),
          new arrow.Field("value", type, true),
          new arrow.Field(
            "fixed",
            new arrow.FixedSizeList(2, new arrow.Field("item", type, true)),
            true,
          ),
          new arrow.Field(
            "list",
            new arrow.List(new arrow.Field("item", type, true)),
            true,
          ),
          new arrow.Field(
            "structs",
            new arrow.List(new arrow.Field("item", struct, true)),
            true,
          ),
          new arrow.Field(
            "map",
            new arrow.Map_(
              new arrow.Field(
                "entries",
                new arrow.Struct([
                  new arrow.Field("key", new arrow.Utf8(), false),
                  new arrow.Field("value", type, true),
                ]),
                false,
              ),
            ),
            true,
          ),
        ]);
        const db = await connect(tmpDir.name);
        // The smallest and largest values are kept, also when given as
        // bigint, number, numeric string or inside a struct given as a Map
        // or an array (the forms Arrow's StructBuilder reads).
        const rows = [
          {
            id: 1,
            value: min,
            fixed: [int(min), String(max)],
            // A typed array: the whole range of the column's integers
            list:
              bitWidth < 64
                ? new Float64Array([Number(min), Number(max)])
                : min < 0n
                  ? new BigInt64Array([min, max])
                  : new BigUint64Array([min, max]),
            structs: [
              new Map<string, unknown>([
                ["n", int(max)],
                ["label", "a"],
              ]),
              [int(min), "b"],
              { n: 7 },
            ],
            map: new Map([["a", int(max)]]),
          },
        ];
        const table = await db.createTable("integers", rows, { schema });
        const [stored] = await table.query().toArray();
        expect(stored.value).toEqual(int(min));
        expect([...stored.fixed]).toEqual([int(min), int(max)]);
        expect([...stored.list]).toEqual([int(min), int(max)]);
        const structs = [...stored.structs];
        expect(structs.map((item) => item.n)).toEqual([
          int(max),
          int(min),
          int(7n),
        ]);
        expect(structs.map((item) => item.label)).toEqual(["a", "b", null]);
        expect([...stored.map].map(([, value]) => value)).toEqual([int(max)]);

        // Typed arrays whose first item fits and the second does not.
        const fraction = new Float64Array([1, 1.5]);
        const nan = new Float64Array([1, Number.NaN]);
        const tooLarge =
          bitWidth < 64
            ? new Float64Array([1, Number(max) + 1])
            : min < 0n
              ? new BigUint64Array([1n, max + 1n])
              : new BigInt64Array([1n, -1n]);
        const bad: [string, Record<string, unknown>][] = [
          ["not an integer", { value: 1.5 }],
          ["not an integer", { value: Number.NaN }],
          ["not an integer", { value: "abc" }],
          ["not an integer", { value: "" }],
          ["not an integer", { value: "  " }],
          ["not an integer", { fixed: fraction }],
          ["not an integer", { fixed: nan }],
          ["out of range", { fixed: tooLarge }],
          ["not an integer", { list: fraction }],
          ["not an integer", { list: nan }],
          ["out of range", { list: tooLarge }],
          ["out of range", { value: max + 1n }],
          ["out of range", { value: min - 1n }],
          ["out of range", { value: Number(max) * 2 }],
          ["not an integer", { fixed: [1, 2.5] }],
          ["out of range", { fixed: [1, max + 1n] }],
          ["not an integer", { structs: [{ n: 0.5 }] }],
          ["not an integer", { structs: [new Map([["n", 0.5]])] }],
          ["out of range", { structs: [[min - 1n, "x"]] }],
          ["not an integer", { map: new Map([["a", "1.5"]]) }],
        ];
        for (const [message, fields] of bad) {
          const row = { id: 2, ...fields };
          await expect(table.add([row])).rejects.toThrow(message);
          await expect(table.add([row])).rejects.toThrow(String(type));
          expect(() => makeArrowTable([row], { schema })).toThrow(message);
          await expect(
            db.createTable(`bad_${name}`, [row], { schema }),
          ).rejects.toThrow(message);
        }
        expect(await table.countRows()).toBe(1);
      },
    );

    it("rejects integers in a Map subclass used as a struct", () => {
      // Arrow reads a Map subclass by property, not with get()
      class Row extends Map {
        n = 300;
      }
      class OkRow extends Map {
        n = 7;
      }
      const struct = new arrow.Struct([
        new arrow.Field("n", new arrow.Int8(), true),
      ]);
      const schema = new arrow.Schema([
        new arrow.Field(
          "v",
          new arrow.List(new arrow.Field("item", struct, true)),
          true,
        ),
      ]);
      expect(() => makeArrowTable([{ v: [new Row()] }], { schema })).toThrow(
        /out of range for Int8/,
      );
      const table = makeArrowTable([{ v: [new OkRow()] }], { schema });
      expect(table.getChild("v")?.get(0)?.get(0)?.n).toBe(7);
    });

    it("rejects integers a dictionary column cannot hold", async () => {
      const schema = new arrow.Schema([
        new arrow.Field(
          "code",
          new arrow.Dictionary(new arrow.Int8(), new arrow.Int32()),
          true,
        ),
      ]);
      const table = makeArrowTable([{ code: 5 }, { code: -128 }, { code: 5 }], {
        schema,
      });
      expect([...(table.getChild("code") ?? [])]).toEqual([5, -128, 5]);
      for (const code of [300, 1.5, ""]) {
        expect(() => makeArrowTable([{ code }], { schema })).toThrow("Int8");
      }
    });

    it("keeps distinct nested dictionary values apart", async () => {
      const entries = new arrow.Struct([
        new arrow.Field("key", new arrow.Utf8(), false),
        new arrow.Field("value", new arrow.Int8(), true),
      ]);
      const map = new arrow.Map_(
        new arrow.Field("entries", entries, false),
        false,
      );
      const item = new arrow.Dictionary(map, new arrow.Int32());
      const schema = new arrow.Schema([
        new arrow.Field(
          "items",
          new arrow.List(new arrow.Field("item", item, true)),
          true,
        ),
      ]);
      const table = makeArrowTable(
        [{ items: [{ a: 1 }, new Map([["a", 2]])] }],
        { schema },
      );
      const values = table.getChild("items")?.get(0);
      expect([values?.get(0)?.a, values?.get(1)?.a]).toEqual([1, 2]);
      // Nested values are still checked.
      expect(() =>
        makeArrowTable([{ items: [{ a: 300 }] }], { schema }),
      ).toThrow("Int8");
    });

    it("writes converted nested dictionary values without merging them", async () => {
      const dictList = (type: arrow.DataType) => {
        const item = new arrow.Dictionary(type, new arrow.Int32());
        return new arrow.Schema([
          new arrow.Field(
            "v",
            new arrow.List(new arrow.Field("item", item, true)),
            true,
          ),
        ]);
      };
      const read = async (type: arrow.DataType, v: unknown[]) => {
        const schema = dictList(type);
        const tables = [
          makeArrowTable([{ v }], { schema }),
          arrow.tableFromIPC(
            await fromRecordsToBuffer([{ v }], undefined, schema),
          ),
        ];
        return tables.map((table) => table.getChild("v")?.get(0));
      };

      const struct = new arrow.Struct([
        new arrow.Field("n", new arrow.Int8(), true),
      ]);
      const rows = [
        runInNewContext("new Map([['n', 7]])"),
        new Map([["n", 8]]),
        { n: 9 },
        { n: 10 },
        [11],
        { n: 7 },
      ];
      for (const v of await read(struct, rows)) {
        expect(Array.from(rows, (_, i) => v?.get(i)?.n)).toEqual([
          7, 8, 9, 10, 11, 7,
        ]);
        // Equal values share one entry, however they were given.
        expect(v?.data[0].dictionary?.length).toBe(5);
      }

      const half = new arrow.List(
        new arrow.Field("item", new arrow.Float16(), true),
      );
      for (const v of await read(half, [[1.9998, 2049], [3], [2, 2048]])) {
        expect([0, 1, 2].map((i) => [...(v?.get(i) ?? [])])).toEqual([
          [2, 2048],
          [3],
          [2, 2048],
        ]);
      }

      const int64 = new arrow.List(
        new arrow.Field("item", new arrow.Int64(), true),
      );
      for (const v of await read(int64, [[1], [2n]])) {
        expect([0, 1].map((i) => [...(v?.get(i) ?? [])])).toEqual([[1n], [2n]]);
      }

      // Lists with the same string form, "a,b".
      const text = new arrow.List(
        new arrow.Field("item", new arrow.Utf8(), true),
      );
      for (const v of await read(text, [["a,b"], ["a", "b"]])) {
        expect([0, 1].map((i) => [...(v?.get(i) ?? [])])).toEqual([
          ["a,b"],
          ["a", "b"],
        ]);
      }
    });

    it("keys nested dictionary values by what Arrow writes", async () => {
      const list = (type: arrow.DataType) =>
        new arrow.List(new arrow.Field("item", type, true));
      const write = (type: arrow.DataType, values: unknown[]) => {
        const item = new arrow.Dictionary(type, new arrow.Int32());
        const schema = new arrow.Schema([new arrow.Field("v", item, true)]);
        return makeArrowTable(
          values.map((v) => ({ v })),
          { schema },
        ).getChild("v");
      };
      const read = (type: arrow.DataType, values: unknown[]) =>
        Array.from(write(list(type), values) ?? [], (v) => [...v]);

      const date = new Date(1);
      for (const type of [new arrow.Utf8(), new arrow.LargeUtf8()]) {
        expect(read(type, [[date], ["1"], [-0], ["-0"]])).toEqual([
          [String(date)],
          ["1"],
          ["0"],
          ["-0"],
        ]);
      }
      expect(read(new arrow.Float64(), [[0], [-0], [1.5]])).toEqual([
        [0],
        [-0],
        [1.5],
      ]);

      // Arrow writes the string "0" as false.
      const flags = [["0"], [true], ["1"], [false]];
      const written = [[false], [true], [true], [false]];
      expect(read(new arrow.Bool(), flags)).toEqual(written);
      expect(read(new arrow.Bool(), [...flags].reverse())).toEqual(
        [...written].reverse(),
      );

      // The key grows with the value, not exponentially with its depth.
      let type: arrow.DataType = new arrow.Utf8();
      let a: unknown = "x";
      let b: unknown = "y";
      for (let depth = 0; depth < 40; depth++) {
        type = list(type);
        a = [a];
        b = [b];
      }
      expect(write(type, [a, b, a])?.data[0].dictionary?.length).toBe(2);
    });

    it("keeps all properties of structs whose integers are converted", async () => {
      const struct = new arrow.Struct([
        new arrow.Field("n", new arrow.Int64(), true),
        new arrow.Field("label", new arrow.Utf8(), true),
        new arrow.Field("__proto__", new arrow.Utf8(), true),
      ]);
      const schema = new arrow.Schema([
        new arrow.Field(
          "structs",
          new arrow.List(new arrow.Field("item", struct, true)),
          true,
        ),
      ]);
      const hidden = Object.defineProperty(
        { n: 1, ["__proto__"]: "also kept" },
        "label",
        { value: "kept" },
      );

      const db = await connect(tmpDir.name);
      const table = await db.createTable("hidden", [{ structs: [hidden] }], {
        schema,
      });
      const stored = (await table.query().toArrow())
        .getChild("structs")
        ?.get(0);
      expect(stored?.getChild("n")?.get(0)).toBe(1n);
      expect(stored?.getChild("label")?.get(0)).toBe("kept");
      expect(stored?.getChild("__proto__")?.get(0)).toBe("also kept");
    });

    it("should support takeRowIds with bigint array", async () => {
      await table.add([{ id: 1 }, { id: 2 }, { id: 3 }]);
      // Get actual row IDs using withRowId()
      const allRows = await table.query().withRowId().toArray();
      const rowIds = allRows.map((row) => row._rowid) as bigint[];

      // Verify row IDs are bigint
      expect(typeof rowIds[0]).toBe("bigint");

      // Use takeRowIds with bigint array (the main use case from issue #2722)
      const res = await table.takeRowIds([rowIds[0], rowIds[2]]).toArray();
      expect(res.map((r) => r.id)).toEqual([1, 3]);
    });

    it("should support takeRowIds with number array for backwards compatibility", async () => {
      await table.add([{ id: 1 }, { id: 2 }, { id: 3 }]);
      // Small row IDs can be passed as numbers
      const res = await table.takeRowIds([0, 2]).toArray();
      expect(res.map((r) => r.id)).toEqual([1, 3]);
    });

    it("should support takeRowIds with mixed bigint and number array", async () => {
      await table.add([{ id: 1 }, { id: 2 }, { id: 3 }]);
      // Mixed array of bigint and number
      const res = await table.takeRowIds([0n, 1, 2n]).toArray();
      expect(res.map((r) => r.id)).toEqual([1, 2, 3]);
    });

    it("should throw for non-integer number in takeRowIds", () => {
      expect(() => table.takeRowIds([1.5])).toThrow(
        "Row id must be an integer (or bigint)",
      );
      expect(() => table.takeRowIds([0, 1.1, 2])).toThrow(
        "Row id must be an integer (or bigint)",
      );
    });

    it("should expose useRTE on takeRowIds as the base-only escape hatch", async () => {
      await table.add([{ id: 1 }, { id: 2 }, { id: 3 }]);
      // useRTE(false) is reachable on TakeQuery (the escape hatch for RTE tables,
      // where take-by-row-id auto-routes to the LSM scanner and is rejected).
      const res = await table.takeRowIds([0, 2]).useRTE(false).toArray();
      expect(res.map((r) => r.id)).toEqual([1, 3]);
    });

    it("should throw for negative number in takeRowIds", () => {
      expect(() => table.takeRowIds([-1])).toThrow("Row id cannot be negative");
      expect(() => table.takeRowIds([0, -5, 2])).toThrow(
        "Row id cannot be negative",
      );
    });

    it("should throw for unsafe large number in takeRowIds", () => {
      // Number.MAX_SAFE_INTEGER + 1 is not safe
      const unsafeNumber = Number.MAX_SAFE_INTEGER + 1;
      expect(() => table.takeRowIds([unsafeNumber])).toThrow(
        "Row id is too large for number; use bigint instead",
      );
    });

    it("should reject negative bigint in takeRowIds", async () => {
      await table.add([{ id: 1 }]);
      // Negative bigint should be rejected by the Rust layer
      expect(() => {
        table.takeRowIds([-1n]);
      }).toThrow("Row id cannot be negative");
    });

    it("should return the table as an instance of an arrow table", async () => {
      const arrowTbl = await table.toArrow();
      expect(arrowTbl).toBeInstanceOf(ArrowTable);
    });

    it("writes back rows returned by a query", async () => {
      const conn = await connect(tmpDir.name);
      const data = [
        { id: 1, vector: [1, 2], tags: ["a"], metadata: { pages: [1, 2] } },
        { id: 2, vector: [3, 4], tags: [], metadata: { pages: [3] } },
      ];
      const docs = await conn.createTable("docs", data);
      const read = async (name: string) => {
        const rows = await (await conn.openTable(name)).query().toArray();
        return JSON.parse(JSON.stringify(rows)).sort(
          (a: { id: number }, b: { id: number }) => a.id - b.id,
        );
      };

      const rows = await docs.query().toArray();
      await conn.createTable("copy", rows);
      expect(await read("copy")).toEqual(data);
      await conn.createTable("copy", rows, {
        mode: "overwrite",
        schema: await docs.schema(),
      });
      expect(await read("copy")).toEqual(data);

      await docs
        .mergeInsert("id")
        .whenMatchedUpdateAll()
        .execute(rows.map((row) => ({ ...row, tags: [...row.tags, "new"] })));
      await docs.add(rows.map((row) => ({ ...row, id: row.id + 2 })));
      expect(await read("docs")).toEqual([
        { ...data[0], tags: ["a", "new"] },
        { ...data[1], tags: ["new"] },
        { ...data[0], id: 3 },
        { ...data[1], id: 4 },
      ]);
    });

    it("writes back queried rows whose columns match prototype names", async () => {
      const conn = await connect(tmpDir.name);
      const { Field, Float64, Int32, List, Schema, Struct, Utf8 } = arrow;
      const nestedType = new Struct([
        new Field("toString", new Utf8(), true),
        new Field("valueOf", new Int32(), true),
      ]);
      const stringColumns = ["constructor", "toString", "toJSON"];
      const schema = new Schema([
        new Field("id", new Int32(), false),
        ...stringColumns.map((name) => new Field(name, new Utf8(), true)),
        new Field("valueOf", new Float64(), true),
        new Field("details", nestedType, true),
        new Field("items", new List(new Field("item", nestedType, true)), true),
      ]);
      const nested = { toString: "inner", valueOf: 9 };
      const first: Record<string, unknown> = {
        id: 1,
        constructor: "MyClass",
        valueOf: 42.5,
        toString: "hello",
        toJSON: "world",
        details: nested,
        items: [nested, null],
      };
      const second = { id: 2, details: null, items: [] };
      const inputRows = [first, second];
      const opts = { schema };
      const source = await conn.createTable("proto_src", inputRows, opts);
      const queried = await source.query().toArray();
      const copied = await conn.createTable("proto_copy", queried, opts);
      const added = await conn.createEmptyTable("proto_add", schema);
      await added.add(queried);
      const merged = await conn.createTable("proto_merge", [second], opts);
      await merged
        .mergeInsert("id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute(queried);

      const expected = Object.entries(nested);
      for (const written of [copied, added, merged]) {
        const result = await written.query().toArrow();
        const ids = [...result.getChild("id")!];
        const firstRow = ids.indexOf(1);
        for (const name of [...stringColumns, "valueOf"]) {
          expect(result.getChild(name)?.get(firstRow)).toBe(first[name]);
        }
        expect([...result.getChild("details")!.get(firstRow)!]).toEqual(
          expected,
        );
        expect(result.getChild("details")?.get(ids.indexOf(2))).toBeNull();
        expect([...result.getChild("items")!.get(firstRow)!.get(0)!]).toEqual(
          expected,
        );
      }

      // Values that the caller sets on a queried row are kept.
      const [edited] = await copied.query().where("id = 1").toArray();
      Object.assign(edited, { toString: "a longer text", valueOf: 1.5 });
      await added.add([edited]);
      const changed = await added.query().where("valueOf = 1.5").toArrow();
      expect(changed.getChild("toString")?.get(0)).toBe("a longer text");
      expect(changed.getChild("constructor")?.get(0)).toBe("MyClass");
    });

    it("stores null for a column that queried rows do not have", async () => {
      const conn = await connect(tmpDir.name);
      const { Field, Int32, Schema, Struct, Utf8 } = arrow;
      const names = ["constructor", "toString", "toJSON"];
      const id = new Field("id", new Int32(), true);
      const missing = names.map((name) => new Field(name, new Utf8(), true));
      const wide = [id, ...missing];
      const from = new Schema([id, new Field("s", new Struct([id]), true)]);
      const to = new Schema([...wide, new Field("s", new Struct(wide), true)]);
      const input = [{ id: 1, s: { id: 2 } }];
      const source = await conn.createTable("few", input, { schema: from });
      const rows = await source.query().toArray();
      const copy = await conn.createTable("many", rows, { schema: to });
      const stored = await copy.query().toArrow();
      const nested = stored.getChild("s")!.get(0)!;
      const nulls = names.map((name) => [name, null]);
      expect([...nested]).toEqual([["id", 2], ...nulls]);
      expect([...stored.get(0)!].slice(0, 4)).toEqual([["id", 1], ...nulls]);
    });

    it("writes back queried rows with a __proto__ column", async () => {
      const conn = await connect(tmpDir.name);
      const { Field, Int32, Schema, Struct } = arrow;
      const nested = new Struct([new Field("a", new Int32(), true)]);
      const schema = new Schema([new Field("__proto__", nested, true)]);
      const row = { ["__proto__"]: { a: 1 } };
      const source = await conn.createTable("own_proto", [row], { schema });
      const rows = await source.query().toArray();
      const copy = await conn.createTable("own_proto2", rows, { schema });
      const stored = await copy.query().toArrow();
      expect([...stored.getChild("__proto__")!.get(0)!]).toEqual([["a", 1]]);
    });

    it("writes back Map rows returned by toArray({ parseJson: true })", async () => {
      const conn = await connect(tmpDir.name);
      const entryValue = new arrow.Struct([
        new arrow.Field(
          "meta",
          new arrow.Utf8(),
          true,
          new Map([["ARROW:extension:name", "arrow.json"]]),
        ),
        new arrow.Field(
          "tags",
          new arrow.List(new arrow.Field("item", new arrow.Utf8(), true)),
          true,
        ),
      ]);
      const schema = new arrow.Schema([
        new arrow.Field("id", new arrow.Int32(), true),
        new arrow.Field(
          "byKey",
          new arrow.Map_(
            new arrow.Field(
              "entries",
              new arrow.Struct([
                new arrow.Field("key", new arrow.Utf8(), false),
                new arrow.Field("value", entryValue, true),
              ]),
              false,
            ),
          ),
          true,
        ),
      ]);
      const tbl = await conn.createEmptyTable("map_json_roundtrip", schema);
      await tbl.add([
        {
          id: 1,
          byKey: new Map([["a", { meta: '{"ok":true}', tags: ["x", "y"] }]]),
        },
      ]);

      const parsedRows = await tbl.query().toArray({ parseJson: true });
      const [row] = parsedRows;
      expect(row.byKey).toBeInstanceOf(Map);
      expect(row.byKey.get("a").meta).toEqual({ ok: true });

      const copy = await conn.createTable(
        "map_json_copy",
        [
          {
            id: row.id,
            byKey: new Map([
              [
                "a",
                {
                  meta: JSON.stringify(row.byKey.get("a").meta),
                  tags: row.byKey.get("a").tags,
                },
              ],
            ]),
          },
        ],
        { schema },
      );
      const [copied] = await copy.query().toArray({ parseJson: true });
      expect(copied.byKey.get("a").meta).toEqual({ ok: true });
      expect([...copied.byKey.get("a").tags]).toEqual(["x", "y"]);
    });

    it("should be able to handle missing fields", async () => {
      const schema = new arrow.Schema([
        new arrow.Field("id", new arrow.Int32(), true),
        new arrow.Field("y", new arrow.Int32(), true),
        new arrow.Field("z", new arrow.Int64(), true),
      ]);
      const db = await connect(tmpDir.name);
      const table = await db.createEmptyTable("testNull", schema);
      await table.add([{ id: 1, y: 2 }]);
      await table.add([{ id: 2 }]);

      await table
        .mergeInsert("id")
        .whenNotMatchedInsertAll()
        .execute([
          { id: 3, z: 3 },
          { id: 4, z: 5 },
        ]);

      const res = await table.query().toArrow();
      expect(res.getChild("id")?.toJSON()).toEqual([1, 2, 3, 4]);
      expect(res.getChild("y")?.toJSON()).toEqual([2, null, null, null]);
      expect(res.getChild("z")?.toJSON()).toEqual([null, null, 3n, 5n]);
    });

    it("should handle null vectors at end of data", async () => {
      // https://github.com/lancedb/lancedb/issues/2240
      const data = [{ vector: [1, 2, 3] }, { vector: null }];
      const db = await connect("memory://");

      const table = await db.createTable("my_table", data);
      expect(await table.countRows()).toEqual(2);
    });

    it("should handle null rows at the end of vectors that are not floats", async () => {
      const db = await connect("memory://");
      const cases: [string, unknown, unknown[]][] = [
        ["uint8", new arrow.Uint8(), [1, 2]],
        ["int32", new arrow.Int32(), [-1, 2]],
        ["int64", new arrow.Int64(), [1n, 2n]],
        ["bool", new arrow.Bool(), [true, false]],
      ];
      for (const [name, itemType, vector] of cases) {
        const vectorType = new arrow.FixedSizeList(
          2,
          // biome-ignore lint/suspicious/noExplicitAny: skip
          new arrow.Field("item", itemType as any, true),
        );
        const schema = new arrow.Schema([
          new arrow.Field("id", new arrow.Int32(), true),
          new arrow.Field("vector", vectorType, true),
          new arrow.Field(
            "nested",
            new arrow.Struct([new arrow.Field("vector", vectorType, true)]),
            true,
          ),
        ]);
        const table = await db.createEmptyTable(name, schema);
        await table.add([
          { id: 0, vector, nested: { vector } },
          { id: 1, vector: null, nested: { vector: null } },
          { id: 2, nested: { vector: undefined } },
        ]);

        const rows = await table.query().toArray();
        rows.sort((a, b) => a.id - b.id);
        const expected = [vector, null, null];
        const toValues = (v: Iterable<unknown> | null) => v && Array.from(v);
        expect(rows.map((r) => toValues(r.vector))).toEqual(expected);
        expect(rows.map((r) => toValues(r.nested.vector))).toEqual(expected);
      }
    });

    it("should add a batch with only null integer vectors", async () => {
      const db = await connect("memory://");
      const schema = new arrow.Schema([
        new arrow.Field(
          "vector",
          new arrow.FixedSizeList(
            8,
            new arrow.Field("item", new arrow.Uint8(), true),
          ),
          true,
        ),
      ]);
      const table = await db.createEmptyTable("only_nulls", schema);
      await table.add([{ vector: null }, { vector: null }]);

      const rows = await table.query().toArray();
      expect(rows.map((r) => r.vector)).toEqual([null, null]);
    });

    it("should handle null vectors at the end of lists and structs", async () => {
      const db = await connect("memory://");
      // Long enough that the padding of Arrow buffers does not hide missing
      // values.
      const vector = new Array(32).fill(0.5);
      const vectorType = new arrow.FixedSizeList(
        32,
        new arrow.Field("item", new arrow.Float32(), true),
      );
      const chunkType = new arrow.Struct([
        new arrow.Field("text", new arrow.Utf8(), true),
        new arrow.Field("embedding", vectorType, true),
      ]);
      const chunksType = new arrow.List(
        new arrow.Field("item", chunkType, true),
      );
      const schema = new arrow.Schema([
        new arrow.Field("id", new arrow.Int32(), true),
        new arrow.Field("chunks", chunksType, true),
        new arrow.Field(
          "multivector",
          new arrow.List(new arrow.Field("item", vectorType, true)),
          true,
        ),
        new arrow.Field(
          "doc",
          new arrow.Struct([new arrow.Field("chunks", chunksType, true)]),
          true,
        ),
      ]);
      const chunks = [
        { text: "a", embedding: vector },
        { text: "b", embedding: null },
      ];
      const table = await db.createEmptyTable("nested_nulls", schema);
      await table.add([
        { id: 0, chunks, multivector: [vector, null], doc: { chunks } },
        { id: 1, chunks: [{ text: "c" }], multivector: [null], doc: null },
        { id: 2, chunks: [], multivector: null, doc: { chunks: null } },
      ]);

      const rows = await table.query().toArray();
      rows.sort((a, b) => a.id - b.id);
      expect(JSON.parse(JSON.stringify(rows))).toEqual([
        { id: 0, chunks, multivector: [vector, null], doc: { chunks } },
        {
          id: 1,
          chunks: [{ text: "c", embedding: null }],
          multivector: [null],
          doc: null,
        },
        { id: 2, chunks: [], multivector: null, doc: { chunks: null } },
      ]);
    });

    it("should allow undefined and omitted nullable vector fields", async () => {
      // Test for the bug: can't pass undefined or omit vector column
      const db = await connect("memory://");
      const schema = new arrow.Schema([
        new arrow.Field("id", new arrow.Int32(), true),
        new arrow.Field(
          "vector",
          new arrow.FixedSizeList(
            32,
            new arrow.Field("item", new arrow.Float32(), true),
          ),
          true, // nullable = true
        ),
      ]);
      const table = await db.createEmptyTable("test_table", schema);

      // Should not throw error for undefined value
      await table.add([{ id: 0, vector: undefined }]);

      // Should not throw error for omitted field
      await table.add([{ id: 1 }]);

      // Should still work for null
      await table.add([{ id: 2, vector: null }]);

      // Should still work for actual vector
      const testVector = new Array(32).fill(0.5);
      await table.add([{ id: 3, vector: testVector }]);
      expect(await table.countRows()).toEqual(4);

      const res = await table.query().limit(10).toArray();
      const resVector = res.map((r) =>
        r.vector ? Array.from(r.vector) : null,
      );
      expect(resVector).toEqual([null, null, null, testVector]);
    });
  },
);

// https://github.com/lancedb/lancedb/issues/1963
// These types were added in Arrow 21, so they are built with a second copy of
// that release rather than the per-version matrix above, and reading them back
// needs the library's own Arrow to know them too.
const hostArrowSupportsViewTypes =
  typeof (arrow as unknown as Record<string, unknown>).Utf8View === "function";
(hostArrowSupportsViewTypes ? it : it.skip)(
  "creates and adds tables with LargeList, Utf8View and BinaryView columns",
  async () => {
    const tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(tmpDir.name);
    const makeData = () =>
      new latestArrow.Table({
        id: latestArrow.vectorFromArray([1, 2], new latestArrow.Int32()),
        tags: latestArrow.vectorFromArray(
          [["a", "b"], ["c"]],
          new latestArrow.LargeList(
            new latestArrow.Field("item", new latestArrow.Utf8(), true),
          ),
        ),
        text: latestArrow.vectorFromArray(
          ["short", "a string that is longer than the twelve inline bytes"],
          new latestArrow.Utf8View(),
        ),
        bytes: latestArrow.vectorFromArray(
          [new Uint8Array([1, 2, 3]), new Uint8Array(20).fill(7)],
          new latestArrow.BinaryView(),
        ),
      });
    const table = await db.createTable("views", makeData());
    await table.add(makeData());

    const schema = await table.schema();
    // Take the enum from the Arrow 21 copy: the host Arrow may predate
    // `Type.LargeList`, and this file still has to type-check there.
    expect(schema.fields.map((f) => f.type.typeId)).toEqual([
      latestArrow.Type.Int,
      latestArrow.Type.LargeList,
      // Lance stores the view types as their offset-based equivalents.
      latestArrow.Type.Utf8,
      latestArrow.Type.Binary,
    ]);
    const rows = await table.query().toArrow();
    expect(rows.numRows).toBe(4);
    const row = rows.get(1)!.toJSON();
    expect(row.id).toBe(2);
    expect(row.tags.toJSON()).toEqual(["c"]);
    expect(row.text).toBe(
      "a string that is longer than the twelve inline bytes",
    );
    expect(Array.from(row.bytes)).toEqual(Array(20).fill(7));

    // Arrow JS 21 serializes a *sliced* view column with a truncated views
    // buffer; the library rebuilds view columns as Utf8/Binary so this works.
    const sliced = makeData().slice(1, 2);
    expect(sliced.getChild("text")!.data[0].offset).toBe(1);
    const slicedTable = await db.createTable("views_sliced", sliced);
    await slicedTable.add(sliced);
    const slicedRows = await slicedTable.query().toArrow();
    expect(slicedRows.numRows).toBe(2);
    for (const i of [0, 1]) {
      const r = slicedRows.get(i)!.toJSON();
      expect(r.id).toBe(2);
      expect(r.text).toBe(
        "a string that is longer than the twelve inline bytes",
      );
      expect(Array.from(r.bytes)).toEqual(Array(20).fill(7));
    }

    // Regression: a field with an integer-like name. JavaScript enumerates
    // such keys first, so a key-ordered rebuild would pair "1" with the text
    // column's values. The batches are built explicitly to pin field order.
    const numericSchema = new latestArrow.Schema([
      new latestArrow.Field("text", new latestArrow.Utf8View(), true),
      new latestArrow.Field("1", new latestArrow.Utf8View(), true),
      new latestArrow.Field("n", new latestArrow.Int32(), true),
    ]);
    const column = (
      values: unknown[],
      type: InstanceType<typeof latestArrow.DataType>,
    ) => latestArrow.vectorFromArray(values, type).data[0];
    const numericBatch = new latestArrow.RecordBatch(
      numericSchema,
      latestArrow.makeData({
        type: new latestArrow.Struct(numericSchema.fields),
        length: 3,
        nullCount: 0,
        children: [
          column(["t0", "t1", "t2"], new latestArrow.Utf8View()),
          column(["one0", "one1", "one2"], new latestArrow.Utf8View()),
          column([0, 1, 2], new latestArrow.Int32()),
        ],
      }),
    );
    const numericData = new latestArrow.Table(numericSchema, [numericBatch]);
    const numericTable = await db.createTable("views_numeric", numericData);
    await numericTable.add(numericData.slice(1));
    const numericRows = (await numericTable.query().toArrow()).toArray();
    expect(numericRows.map((r) => r.toJSON())).toEqual([
      { text: "t0", "1": "one0", n: 0 },
      { text: "t1", "1": "one1", n: 1 },
      { text: "t2", "1": "one2", n: 2 },
      { text: "t1", "1": "one1", n: 1 },
      { text: "t2", "1": "one2", n: 2 },
    ]);
    tmpDir.removeCallback();
  },
);

(hostArrowSupportsViewTypes ? it : it.skip)(
  "materializes nested and dictionary Utf8View and BinaryView columns including sliced batches",
  async () => {
    const tmpDir = tmp.dirSync({ unsafeCleanup: true });
    try {
      const db = await connect(tmpDir.name);
      const longA = "first string longer than twelve inline bytes";
      const longB = "second string longer than twelve inline bytes";
      const binA = new Uint8Array(20).fill(5);
      const binB = new Uint8Array(20).fill(9);

      const structType = new latestArrow.Struct([
        new latestArrow.Field("s", new latestArrow.Utf8View(), true),
        new latestArrow.Field("b", new latestArrow.BinaryView(), true),
      ]);
      const listType = new latestArrow.List(
        new latestArrow.Field("item", new latestArrow.Utf8View(), true),
      );
      const largeListType = new latestArrow.LargeList(
        new latestArrow.Field("item", new latestArrow.Utf8View(), true),
      );
      const mapEntriesType = new latestArrow.Struct([
        new latestArrow.Field("key", new latestArrow.Utf8(), false),
        new latestArrow.Field("value", new latestArrow.Utf8View(), true),
      ]);
      const mapType = new latestArrow.Map_(
        new latestArrow.Field("entries", mapEntriesType, false),
        false,
      );
      const nestedStructListType = new latestArrow.Struct([
        new latestArrow.Field("items", listType, true),
      ]);
      const dictType = new latestArrow.Dictionary(
        new latestArrow.Utf8View(),
        new latestArrow.Int32(),
      );

      const tableData = new latestArrow.Table({
        id: latestArrow.vectorFromArray([1, 2, 3], new latestArrow.Int32()),
        rec: latestArrow.vectorFromArray(
          [{ s: "drop", b: new Uint8Array([1]) }, null, { s: longA, b: binA }],
          structType,
        ),
        lst: latestArrow.vectorFromArray(
          [["drop"], [longA], [longB, "short"]],
          listType,
        ),
        llst: latestArrow.vectorFromArray(
          [["drop"], [longA], [longB]],
          largeListType,
        ),
        mp: latestArrow.vectorFromArray(
          [
            new Map([["k", "drop"]]),
            new Map([["k", longA]]),
            new Map([["k", longB]]),
          ],
          mapType,
        ),
        deep: latestArrow.vectorFromArray(
          [{ items: ["drop"] }, { items: [longA] }, { items: [longB] }],
          nestedStructListType,
        ),
        dict: latestArrow.vectorFromArray(["drop", longA, longB], dictType),
      });

      // Unsliced table (tests Dictionary<Int32, Utf8View> schema compatibility)
      const fullTable = await db.createTable("nested_views_full", tableData);
      expect(await fullTable.countRows()).toBe(3);

      // Sliced table (offset = 1, includes null Struct row and long out-of-line views)
      const sliced = tableData.slice(1);
      const slicedTable = await db.createTable("nested_views_sliced", sliced);
      await slicedTable.add(sliced);

      const rows = (await slicedTable.query().toArrow()).toArray();
      expect(rows).toHaveLength(4);

      const row0 = rows[0].toJSON();
      expect(row0.id).toBe(2);
      expect(row0.rec).toBeNull();
      expect(row0.lst.toJSON()).toEqual([longA]);
      expect(row0.llst.toJSON()).toEqual([longA]);
      expect(row0.mp.toJSON()).toEqual({ k: longA });
      expect(row0.deep.toJSON().items.toJSON()).toEqual([longA]);
      expect(row0.dict).toBe(longA);

      const row1 = rows[1].toJSON();
      expect(row1.id).toBe(3);
      expect(row1.rec.s).toBe(longA);
      expect(Array.from(row1.rec.b)).toEqual(Array.from(binA));
      expect(row1.lst.toJSON()).toEqual([longB, "short"]);
      expect(row1.llst.toJSON()).toEqual([longB]);
      expect(row1.mp.toJSON()).toEqual({ k: longB });
      expect(row1.deep.toJSON().items.toJSON()).toEqual([longB]);
      expect(row1.dict).toBe(longB);

      // Verify BinaryView inside Struct also works with another binary value
      const binTable = new latestArrow.Table({
        rec: latestArrow.vectorFromArray(
          [
            { s: "a", b: binA },
            { s: longB, b: binB },
          ],
          structType,
        ),
      });
      const binSliced = await db.createTable(
        "nested_bin_view_sliced",
        binTable.slice(1),
      );
      const binRows = (await binSliced.query().toArrow()).toArray();
      expect(binRows).toHaveLength(1);
      expect(binRows[0].toJSON().rec.s).toBe(longB);
      expect(Array.from(binRows[0].toJSON().rec.b)).toEqual(Array.from(binB));
    } finally {
      tmpDir.removeCallback();
    }
  },
);

(hostArrowSupportsViewTypes ? it : it.skip)(
  "parses JSON values in LargeList columns only when requested",
  async () => {
    const tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(tmpDir.name);
    const jsonItem = new latestArrow.Field(
      "item",
      new latestArrow.Utf8(),
      true,
      new Map([["ARROW:extension:name", "arrow.json"]]),
    );
    const schema = new latestArrow.Schema([
      new latestArrow.Field("items", new latestArrow.LargeList(jsonItem), true),
    ]);
    const table = await db.createEmptyTable("json_large_list", schema);
    await table.add([{ items: ['{"value":1}', null] }]);

    const [defaultRow] = await table.query().toArray();
    expect(defaultRow.items.toArray()).toEqual(['{"value":1}', null]);

    const [parsedRow] = await table.query().toArray({ parseJson: true });
    expect(parsedRow.items).toEqual([{ value: 1 }, null]);

    db.close();
    tmpDir.removeCallback();
  },
);

(hostArrowSupportsViewTypes ? it : it.skip)(
  "rejects vectors in LargeList columns whose length differs from the column",
  async () => {
    const tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(tmpDir.name);
    const vector = new latestArrow.FixedSizeList(
      3,
      new latestArrow.Field("item", new latestArrow.Float32(), true),
    );
    const list = new latestArrow.LargeList(
      new latestArrow.Field("item", vector, true),
    );
    const nested = new latestArrow.LargeList(
      new latestArrow.Field("item", list, true),
    );
    const valid = [
      [1, 2, 3],
      [4, 5, 6],
    ];

    for (const [name, type, wrap] of [
      ["large_list", list, (v: number[][]) => v],
      ["nested_large_list", nested, (v: number[][]) => [v]],
    ] as const) {
      const schema = new latestArrow.Schema([
        new latestArrow.Field("vector", type, true),
      ]);
      const table = await db.createTable(name, [{ vector: wrap(valid) }], {
        schema,
      });
      for (const wrong of [
        [4, 5],
        [4, 5, 6, 7],
      ]) {
        await expect(
          table.add([
            { vector: wrap(valid) },
            { vector: wrap([[1, 2, 3], wrong]) },
          ]),
        ).rejects.toThrow(
          `Expected a vector of length 3 for column 'vector' but found length ${wrong.length} at row 1`,
        );
      }
      expect(await table.countRows()).toBe(1);
    }

    db.close();
    tmpDir.removeCallback();
  },
);

it("should query documents with LangChain PDF metadata", async () => {
  const tmpDir = tmp.dirSync({ unsafeCleanup: true });
  try {
    const db = await connect(tmpDir.name);
    const documents = [
      {
        text: "first page",
        vector: [1, 0],
        source: "first.pdf",
        loc: { pageNumber: 1, lines: { from: 1, to: 12 } },
        pdf: {
          version: "1.10.100",
          info: {
            format: "PDF 1.7",
            producer: "pdf.js",
            creator: "Writer",
          },
          totalPages: 2,
        },
      },
      {
        text: "second page",
        vector: [0, 1],
        source: "second.pdf",
        loc: { pageNumber: 2, lines: { from: 13, to: 24 } },
        pdf: {
          version: "1.10.100",
          info: {
            format: "PDF 1.7",
            producer: "pdf.js",
            creator: "Writer",
          },
          totalPages: 2,
        },
      },
    ];
    const documentsTable = await db.createTable("documents", documents);

    const results = await documentsTable.query().toArray();

    expect(results).toHaveLength(2);
    expect(results[0].source).toBe("first.pdf");
    expect(results[0].pdf.info.producer).toBe("pdf.js");
    expect(results[1].loc.pageNumber).toBe(2);
  } finally {
    tmpDir.removeCallback();
  }
});

describe("merge insert", () => {
  let tmpDir: tmp.DirResult;
  let conn: Connection;
  let table: Table;

  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    conn = await connect(tmpDir.name);

    table = await conn.createTable("some_table", [
      { a: 1, b: "a" },
      { a: 2, b: "b" },
      { a: 3, b: "c" },
    ]);
  });
  afterEach(() => tmpDir.removeCallback());

  test("upsert", async () => {
    const newData = [
      { a: 2, b: "x" },
      { a: 3, b: "y" },
      { a: 4, b: "z" },
    ];
    const mergeInsertRes = await table
      .mergeInsert("a")
      .whenMatchedUpdateAll()
      .whenNotMatchedInsertAll()
      .useIndex(false)
      .execute(newData, { timeoutMs: 10_000, retries: 0 });
    expect(mergeInsertRes).toHaveProperty("version");
    expect(mergeInsertRes.version).toBe(2);
    expect(mergeInsertRes.numInsertedRows).toBe(1);
    expect(mergeInsertRes.numUpdatedRows).toBe(2);
    expect(mergeInsertRes.numDeletedRows).toBe(0);

    const expected = [
      { a: 1, b: "a" },
      { a: 2, b: "x" },
      { a: 3, b: "y" },
      { a: 4, b: "z" },
    ];

    const result = (await table.toArrow()).toArray().sort((a, b) => a.a - b.a);

    expect(result.map((row) => ({ ...row }))).toEqual(expected);
  });
  test("partial record merges preserve omitted non-nullable vectors", async () => {
    const schema = new Schema([
      new Field("id", new Int32(), false),
      new Field("title", new Utf8(), false),
      new Field(
        "vector",
        new FixedSizeList(2, new Field("item", new Float32(), true)),
        false,
      ),
    ]);
    const documents = await conn.createTable(
      "documents",
      [{ id: 1, title: "before", vector: [1, 2] }],
      { schema },
    );

    const result = await documents
      .mergeInsert("id")
      .whenMatchedUpdateAll()
      .writeMode("rewrite_columns")
      .execute([{ id: 1, title: "after" }]);
    expect(result.numUpdatedRows).toBe(1);
    await expect(
      documents
        .mergeInsert("id")
        .whenNotMatchedInsertAll()
        .execute([{ id: 2, title: "new" }]),
    ).rejects.toThrow();
    const rows = await documents.query().toArray();
    expect(
      rows.map(({ id, title, vector }) => ({ id, title, vector: [...vector] })),
    ).toEqual([{ id: 1, title: "after", vector: [1, 2] }]);
  });

  test("upsert on a composite key", async () => {
    const composite = await conn.createTable("composite", [
      { shard: "a", id: 1, val: "x" },
      { shard: "a", id: 2, val: "y" },
      { shard: "b", id: 1, val: "z" },
    ]);

    // ("a", 1) matches an existing row and updates it. ("b", 2) agrees with an
    // existing row on each key column separately but on neither pair, so it is
    // an insert.
    const mergeInsertRes = await composite
      .mergeInsert(["shard", "id"])
      .whenMatchedUpdateAll()
      .whenNotMatchedInsertAll()
      .execute([
        { shard: "a", id: 1, val: "X" },
        { shard: "b", id: 2, val: "W" },
      ]);
    expect(mergeInsertRes.numUpdatedRows).toBe(1);
    expect(mergeInsertRes.numInsertedRows).toBe(1);

    const result = (await composite.toArrow())
      .toArray()
      .sort((a, b) => a.shard.localeCompare(b.shard) || a.id - b.id);

    expect(result.map((row) => ({ ...row }))).toEqual([
      { shard: "a", id: 1, val: "X" },
      { shard: "a", id: 2, val: "y" },
      { shard: "b", id: 1, val: "z" },
      { shard: "b", id: 2, val: "W" },
    ]);
  });
  test("conditional update", async () => {
    const newData = [
      { a: 2, b: "x" },
      { a: 3, b: "y" },
      { a: 4, b: "z" },
    ];
    const mergeInsertRes = await table
      .mergeInsert("a")
      .whenMatchedUpdateAll({ where: "target.b = 'b'" })
      .execute(newData);
    expect(mergeInsertRes).toHaveProperty("version");
    expect(mergeInsertRes.version).toBe(2);

    const expected = [
      { a: 1, b: "a" },
      { a: 2, b: "x" },
      { a: 3, b: "c" },
    ];
    // round trip to arrow and back to json to avoid comparing arrow objects to js object
    // biome-ignore lint/suspicious/noExplicitAny: test
    let res: any[] = JSON.parse(
      JSON.stringify((await table.toArrow()).toArray()),
    );
    res = res.sort((a, b) => a.a - b.a);

    expect(res).toEqual(expected);
  });

  test("insert if not exists", async () => {
    const newData = [
      { a: 2, b: "x" },
      { a: 3, b: "y" },
      { a: 4, b: "z" },
    ];
    await table.mergeInsert("a").whenNotMatchedInsertAll().execute(newData);
    const expected = [
      { a: 1, b: "a" },
      { a: 2, b: "b" },
      { a: 3, b: "c" },
      { a: 4, b: "z" },
    ];
    // biome-ignore lint/suspicious/noExplicitAny: <explanation>
    let res: any[] = JSON.parse(
      JSON.stringify((await table.toArrow()).toArray()),
    );
    res = res.sort((a, b) => a.a - b.a);
    expect(res).toEqual(expected);
  });
  test("replace range", async () => {
    const newData = [
      { a: 2, b: "x" },
      { a: 4, b: "z" },
    ];
    await table
      .mergeInsert("a")
      .whenMatchedUpdateAll()
      .whenNotMatchedInsertAll()
      .whenNotMatchedBySourceDelete({ where: "a > 2" })
      .execute(newData);

    const expected = [
      { a: 1, b: "a" },
      { a: 2, b: "x" },
      { a: 4, b: "z" },
    ];
    // biome-ignore lint/suspicious/noExplicitAny: <explanation>
    let res: any[] = JSON.parse(
      JSON.stringify((await table.toArrow()).toArray()),
    );
    res = res.sort((a, b) => a.a - b.a);
    expect(res).toEqual(expected);
  });
  test("replace range no condition", async () => {
    const newData = [
      { a: 2, b: "x" },
      { a: 4, b: "z" },
    ];
    await table
      .mergeInsert("a")
      .whenMatchedUpdateAll()
      .whenNotMatchedInsertAll()
      .whenNotMatchedBySourceDelete()
      .execute(newData);

    const expected = [
      { a: 2, b: "x" },
      { a: 4, b: "z" },
    ];

    // biome-ignore lint/suspicious/noExplicitAny: test
    let res: any[] = JSON.parse(
      JSON.stringify((await table.toArrow()).toArray()),
    );
    res = res.sort((a, b) => a.a - b.a);
    expect(res).toEqual(expected);
  });

  test("timeout", async () => {
    const newData = [
      { a: 2, b: "x" },
      { a: 4, b: "z" },
    ];
    await expect(
      table
        .mergeInsert("a")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute(newData, { timeoutMs: 0 }),
    ).rejects.toThrow("merge insert timed out");
  });

  test("useIndex", async () => {
    const newData = [
      { a: 2, b: "x" },
      { a: 4, b: "z" },
    ];

    // Test with useIndex(true) - should work fine
    const result1 = await table
      .mergeInsert("a")
      .whenNotMatchedInsertAll()
      .useIndex(true)
      .execute(newData);

    expect(result1.numInsertedRows).toBe(1); // Only a=4 should be inserted

    // Test with useIndex(false) - should also work fine
    const newData2 = [{ a: 5, b: "w" }];
    const result2 = await table
      .mergeInsert("a")
      .whenNotMatchedInsertAll()
      .useIndex(false)
      .execute(newData2);

    expect(result2.numInsertedRows).toBe(1); // a=5 should be inserted
  });

  class ScaledLength extends TextEmbeddingFunction {
    scale: number;
    constructor(options: { scale?: number } = {}) {
      super();
      this.scale = (this.resolveVariables(options).scale as number) ?? 1;
    }
    ndims() {
      return 1;
    }
    async generateEmbeddings(texts: string[]) {
      return texts.map((text) => [text.length * this.scale]);
    }
  }

  function scaledSchema(scale: number) {
    const func = new ScaledLength({ scale });
    return LanceSchema({
      id: new Int64(),
      text: func.sourceField(),
      vector: func.vectorField(),
    });
  }

  async function reusedMerge(
    schema: Schema,
    change: (db: Connection, table: Table) => Promise<unknown>,
    row: Record<string, unknown>,
  ) {
    const db = await connect(tmpDir.name, { readConsistencyInterval: 0 });
    const table = await db.createTable("reused", [{ id: 1, text: "a" }], {
      schema,
    });
    const merge = table.mergeInsert("id").whenNotMatchedInsertAll();
    await merge.execute([{ id: 2, text: "b" }]);
    await change(db, table);
    await merge.execute([row]);
    const current = await db.openTable("reused");
    const [stored] = await current.query().where("id = 3").toArray();
    return stored.toJSON();
  }

  it("uses the current columns when a builder is reused", async () => {
    const stored = await reusedMerge(
      new Schema([
        new Field("id", new Int64(), false),
        new Field("text", new Utf8(), false),
      ]),
      async (db, table) => {
        const other = await db.openTable("reused");
        await other.addColumns([{ name: "added", valueSql: "id * 10" }]);
        await table.alterColumns([
          { path: "text", rename: "renamed", nullable: true },
        ]);
      },
      { id: 3, renamed: null, added: 30 },
    );
    expect(stored).toEqual({ id: 3n, renamed: null, added: 30n });
  });

  it("uses the current embedding settings after the table is closed", async () => {
    getRegistry().reset();
    register("scaled-length", { safeToRestore: true })(ScaledLength);
    try {
      const stored = await reusedMerge(
        scaledSchema(1),
        async (db, table) => {
          await db.createEmptyTable("reused", scaledSchema(2), {
            mode: "overwrite",
          });
          table.close();
        },
        { id: 3, text: "abc" },
      );
      expect([...stored.vector]).toEqual([6]);
    } finally {
      getRegistry().reset();
    }
  });
});

describe("When creating an index", () => {
  let tmpDir: tmp.DirResult;
  const schema = new Schema([
    new Field("id", new Int32(), true),
    new Field("vec", new FixedSizeList(32, new Field("item", new Float32()))),
    new Field("tags", new List(new Field("item", new Utf8(), true))),
  ]);
  let tbl: Table;
  let queryVec: number[];

  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(tmpDir.name);
    const data = makeArrowTable(
      Array(300)
        .fill(1)
        .map((_, i) => ({
          id: i,
          vec: Array(32)
            .fill(1)
            .map(() => Math.random()),
          tags: ["tag1", "tag2", "tag3"],
        })),
      {
        schema,
      },
    );
    queryVec = data.toArray()[5].vec.toJSON();
    tbl = await db.createTable("test", data);
  });
  afterEach(() => tmpDir.removeCallback());

  it("should create a vector index on vector columns", async () => {
    const job = await tbl.createIndexAsync("vec");
    expect(job.id).toBeNull();
    await job.wait();
    // Cancelling a job that already finished succeeds and does nothing.
    await job.cancel();

    // check index directory
    const indexDir = path.join(tmpDir.name, "test.lance", "_indices");
    expect(fs.readdirSync(indexDir)).toHaveLength(1);
    const indices = await tbl.listIndices();
    expect(indices.length).toBe(1);
    expect(indices[0]).toEqual(
      expect.objectContaining({
        name: "vec_idx",
        indexType: "IvfPq",
        columns: ["vec"],
      }),
    );
    const stats = await tbl.indexStats("vec_idx");
    expect(stats).toBeDefined();

    // Search without specifying the column
    let rst = await tbl
      .query()
      .limit(2)
      .nearestTo(queryVec)
      .distanceType("dot")
      .toArrow();
    expect(rst.numRows).toBe(2);

    // Search using `vectorSearch`
    rst = await tbl.vectorSearch(queryVec).limit(2).toArrow();
    expect(rst.numRows).toBe(2);

    // Search with specifying the column
    const rst2 = await tbl
      .query()
      .limit(2)
      .nearestTo(queryVec)
      .column("vec")
      .toArrow();
    expect(rst2.numRows).toBe(2);
    expect(rst.toString()).toEqual(rst2.toString());

    // test offset
    rst = await tbl.query().limit(2).offset(1).nearestTo(queryVec).toArrow();
    expect(rst.numRows).toBe(2);

    // test nprobes
    rst = await tbl.query().nearestTo(queryVec).limit(2).nprobes(50).toArrow();
    expect(rst.numRows).toBe(2);
    rst = await tbl
      .query()
      .nearestTo(queryVec)
      .limit(2)
      .minimumNprobes(15)
      .toArrow();
    expect(rst.numRows).toBe(2);
    rst = await tbl
      .query()
      .nearestTo(queryVec)
      .limit(2)
      .minimumNprobes(10)
      .maximumNprobes(20)
      .toArrow();
    expect(rst.numRows).toBe(2);

    expect(() => tbl.vectorSearch(queryVec).nprobes(0)).toThrow(
      "Invalid input, nprobes must be greater than 0",
    );
    expect(() =>
      tbl.query().nearestTo(queryVec).fullTextSearch("dog").nprobes(0),
    ).toThrow("Invalid input, nprobes must be greater than 0");
    expect(() => tbl.query().nearestTo(queryVec).minimumNprobes(0)).toThrow(
      "Invalid input, minimum_nprobes must be greater than 0",
    );
    expect(() =>
      tbl.query().nearestTo(queryVec).minimumNprobes(10).maximumNprobes(5),
    ).toThrow(
      "Invalid input, maximum_nprobes must be greater than or equal to minimum_nprobes",
    );

    await tbl.dropIndex("vec_idx");
    const indices2 = await tbl.listIndices();
    expect(indices2.length).toBe(0);
  });

  it.each([
    ["Index.ngram()", () => Index.ngram()],
    ['Index.plugin("ngram")', () => Index.plugin("ngram")],
  ])("uses an NGram index for substring search via %s", async (_, config) => {
    const db = await connect(tmpDir.name);
    const ngramTable = await db.createTable("ngram_table", [
      { id: 0, text: "abcd" },
      // Contains both trigrams but fails the exact substring predicate.
      { id: 1, text: "abcXbcd" },
      { id: 2, text: "prefix abcd suffix" },
      { id: 3, text: "unrelated" },
    ]);
    await ngramTable.createIndex("text", { config: config() });

    const indices = await ngramTable.listIndices();
    expect(indices).toEqual([
      expect.objectContaining({ indexType: "NGram", columns: ["text"] }),
    ]);
    const stats = await ngramTable.indexStats(indices[0].name);
    expect(stats?.numIndexedRows).toBe(4);

    const query = ngramTable.query().where("contains(text, 'abcd')");
    expect(await query.explainPlan(true)).toContain("ScalarIndexQuery");
    const rows = await query.toArray();
    expect(rows.map((row) => row.id).sort((a, b) => a - b)).toEqual([0, 2]);
  });

  it("should preserve canonical nested field paths across index lifecycle", async () => {
    const db = await connect(tmpDir.name);
    const nestedSchema = new Schema([
      new Field("rowId", new Int32(), true),
      new Field("row-id", new Int32(), true),
      new Field("userId", new Int32(), true),
      new Field(
        "metadata",
        new Struct([new Field("user_id", new Int32(), true)]),
        true,
      ),
      new Field(
        "MetaData",
        new Struct([new Field("userId", new Int32(), true)]),
        true,
      ),
      new Field(
        "image",
        new Struct([
          new Field(
            "embedding",
            new FixedSizeList(2, new Field("item", new Float32(), true)),
            true,
          ),
        ]),
        true,
      ),
      new Field(
        "payload",
        new Struct([new Field("text", new Utf8(), true)]),
        true,
      ),
      new Field(
        "meta-data",
        new Struct([new Field("user-id", new Int32(), true)]),
        true,
      ),
      new Field(
        "literal",
        new Struct([new Field("a.b", new Int32(), true)]),
        true,
      ),
    ]);
    const nestedTable = await db.createTable(
      "nested_field_index_lifecycle",
      makeArrowTable(
        Array.from({ length: 300 }, (_, rowId) => ({
          rowId,
          "row-id": rowId,
          userId: rowId,
          metadata: { ["user_id"]: rowId },
          ["MetaData"]: { userId: rowId },
          image: { embedding: [rowId, rowId + 1] },
          payload: { text: `document ${rowId}` },
          "meta-data": { "user-id": rowId },
          literal: { "a.b": rowId },
        })),
        { schema: nestedSchema },
      ),
    );

    await nestedTable.createIndex("rowId", {
      config: Index.btree(),
      name: "row_id_idx",
    });
    await nestedTable.createIndex("`row-id`", {
      config: Index.btree(),
      name: "row_dash_id_idx",
    });
    await nestedTable.createIndex("userId", {
      config: Index.btree(),
      name: "top_user_id_idx",
    });
    await nestedTable.createIndex("metadata.user_id", {
      config: Index.btree(),
      name: "nested_user_id_idx",
    });
    await nestedTable.createIndex("MetaData.userId", {
      config: Index.btree(),
      name: "mixed_case_metadata_user_id_idx",
    });
    await nestedTable.createIndex("`meta-data`.`user-id`", {
      config: Index.btree(),
      name: "escaped_names_idx",
    });
    await nestedTable.createIndex("literal.`a.b`", {
      config: Index.btree(),
      name: "literal_dot_idx",
    });
    await nestedTable.createIndex("image.embedding", {
      name: "image_embedding_idx",
    });
    await nestedTable.createIndex("payload.text", {
      config: Index.fts({ withPosition: false }),
      name: "payload_text_idx",
    });

    const indices = await nestedTable.listIndices();
    expect(indices).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          name: "row_id_idx",
          indexType: "BTree",
          columns: ["rowId"],
        }),
        expect.objectContaining({
          name: "row_dash_id_idx",
          indexType: "BTree",
          columns: ["`row-id`"],
        }),
        expect.objectContaining({
          name: "top_user_id_idx",
          indexType: "BTree",
          columns: ["userId"],
        }),
        expect.objectContaining({
          name: "nested_user_id_idx",
          indexType: "BTree",
          columns: ["metadata.user_id"],
        }),
        expect.objectContaining({
          name: "mixed_case_metadata_user_id_idx",
          indexType: "BTree",
          columns: ["MetaData.userId"],
        }),
        expect.objectContaining({
          name: "escaped_names_idx",
          indexType: "BTree",
          columns: ["`meta-data`.`user-id`"],
        }),
        expect.objectContaining({
          name: "literal_dot_idx",
          indexType: "BTree",
          columns: ["literal.`a.b`"],
        }),
        expect.objectContaining({
          name: "image_embedding_idx",
          indexType: "IvfPq",
          columns: ["image.embedding"],
        }),
        expect.objectContaining({
          name: "payload_text_idx",
          indexType: "FTS",
          columns: ["payload.text"],
        }),
      ]),
    );

    const stats = await nestedTable.indexStats(
      "mixed_case_metadata_user_id_idx",
    );
    expect(stats?.numIndexedRows).toEqual(300);
    expect(stats?.indexType).toEqual("BTREE");

    const filtered = await nestedTable
      .query()
      .where("MetaData.userId = 42")
      .limit(1)
      .toArray();
    expect(filtered[0].MetaData.userId).toEqual(42);

    const escapedFiltered = await nestedTable
      .query()
      .where("`row-id` = 43")
      .limit(1)
      .toArray();
    expect(escapedFiltered[0]["row-id"]).toEqual(43);

    const explicit = await nestedTable
      .query()
      .nearestTo([0.0, 1.0])
      .column("image.embedding")
      .limit(1)
      .toArray();
    const inferred = await nestedTable
      .query()
      .nearestTo([0.0, 1.0])
      .limit(1)
      .toArray();
    expect(inferred[0].rowId).toEqual(explicit[0].rowId);

    await nestedTable.add([
      {
        rowId: 300,
        "row-id": 300,
        userId: 300,
        metadata: { ["user_id"]: 300 },
        ["MetaData"]: { userId: 300 },
        image: { embedding: [300.0, 301.0] },
        payload: { text: "document 300" },
        "meta-data": { "user-id": 300 },
        literal: { "a.b": 300 },
      },
    ]);
    await nestedTable.optimize();
    const indicesAfterOptimize = await nestedTable.listIndices();
    expect(indicesAfterOptimize).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          name: "mixed_case_metadata_user_id_idx",
          indexType: "BTree",
          columns: ["MetaData.userId"],
        }),
        expect.objectContaining({
          name: "image_embedding_idx",
          indexType: "IvfPq",
          columns: ["image.embedding"],
        }),
      ]),
    );
  });

  it("should report multiple nested vector candidates", async () => {
    const db = await connect(tmpDir.name);
    const nestedSchema = new Schema([
      new Field(
        "image",
        new Struct([
          new Field(
            "embedding",
            new FixedSizeList(2, new Field("item", new Float32(), true)),
            true,
          ),
        ]),
        true,
      ),
      new Field(
        "text",
        new Struct([
          new Field(
            "embedding",
            new FixedSizeList(2, new Field("item", new Float32(), true)),
            true,
          ),
        ]),
        true,
      ),
    ]);
    const nestedTable = await db.createTable(
      "multiple_nested_vectors",
      makeArrowTable(
        [
          {
            image: { embedding: [0.0, 1.0] },
            text: { embedding: [2.0, 3.0] },
          },
        ],
        { schema: nestedSchema },
      ),
    );

    await expect(
      nestedTable.query().nearestTo([0.0, 1.0]).limit(1).toArray(),
    ).rejects.toThrow(/image\.embedding.*text\.embedding/);
  });

  it("should report when no default vector column exists", async () => {
    const db = await connect(tmpDir.name);
    const noVectorTable = await db.createTable(
      "no_vector",
      makeArrowTable([{ id: 0, label: "cat" }]),
    );

    await expect(
      noVectorTable.query().nearestTo([0.0, 1.0]).limit(1).toArray(),
    ).rejects.toThrow(/No vector column/);
  });

  it("should wait for index readiness", async () => {
    // Create an index and then wait for it to be ready
    await tbl.createIndex("vec");
    const indices = await tbl.listIndices();
    expect(indices.length).toBeGreaterThan(0);
    const idxName = indices[0].name;
    await expect(tbl.waitForIndex([idxName], 5)).resolves.toBeUndefined();
  });

  it("should search with distance range", async () => {
    await tbl.createIndex("vec");

    const rst = await tbl.query().limit(10).nearestTo(queryVec).toArrow();
    const distanceColumn = rst.getChild("_distance");
    let minDist = undefined;
    let maxDist = undefined;
    if (distanceColumn) {
      minDist = distanceColumn.get(0);
      maxDist = distanceColumn.get(9);
    }

    const rst2 = await tbl
      .query()
      .limit(10)
      .nearestTo(queryVec)
      .distanceRange(minDist, maxDist)
      .toArrow();
    const distanceColumn2 = rst2.getChild("_distance");
    expect(distanceColumn2).toBeDefined();
    if (distanceColumn2) {
      for await (const d of distanceColumn2) {
        expect(d).toBeGreaterThanOrEqual(minDist);
        expect(d).toBeLessThan(maxDist);
      }
    }

    const rst3 = await tbl
      .query()
      .limit(10)
      .nearestTo(queryVec)
      .distanceRange(maxDist, undefined)
      .toArrow();
    const distanceColumn3 = rst3.getChild("_distance");
    expect(distanceColumn3).toBeDefined();
    if (distanceColumn3) {
      for await (const d of distanceColumn3) {
        expect(d).toBeGreaterThanOrEqual(maxDist);
      }
    }

    const rst4 = await tbl
      .query()
      .limit(10)
      .nearestTo(queryVec)
      .distanceRange(undefined, minDist)
      .toArrow();
    const distanceColumn4 = rst4.getChild("_distance");
    expect(distanceColumn4).toBeDefined();
    if (distanceColumn4) {
      for await (const d of distanceColumn4) {
        expect(d).toBeLessThan(minDist);
      }
    }
  });

  it("should create and search IVF_HNSW indices", async () => {
    await tbl.createIndex("vec", {
      config: Index.hnswSq(),
    });

    // check index directory
    const indexDir = path.join(tmpDir.name, "test.lance", "_indices");
    expect(fs.readdirSync(indexDir)).toHaveLength(1);
    const indices = await tbl.listIndices();
    expect(indices.length).toBe(1);
    expect(indices[0]).toEqual(
      expect.objectContaining({
        name: "vec_idx",
        indexType: "IvfHnswSq",
        columns: ["vec"],
      }),
    );

    // Search without specifying the column
    let rst = await tbl
      .query()
      .limit(2)
      .nearestTo(queryVec)
      .distanceType("dot")
      .toArrow();
    expect(rst.numRows).toBe(2);

    // Search using `vectorSearch`
    rst = await tbl.vectorSearch(queryVec).limit(2).toArrow();
    expect(rst.numRows).toBe(2);

    // Search with specifying the column
    const rst2 = await tbl
      .query()
      .limit(2)
      .nearestTo(queryVec)
      .column("vec")
      .toArrow();
    expect(rst2.numRows).toBe(2);
    expect(rst.toString()).toEqual(rst2.toString());

    // test offset
    rst = await tbl.query().limit(2).offset(1).nearestTo(queryVec).toArrow();
    expect(rst.numRows).toBe(2);

    // test ef
    rst = await tbl.query().limit(2).nearestTo(queryVec).ef(100).toArrow();
    expect(rst.numRows).toBe(2);

    // test approxMode
    for (const mode of ["fast", "normal", "accurate"] as const) {
      rst = await tbl
        .query()
        .limit(2)
        .nearestTo(queryVec)
        .approxMode(mode)
        .toArrow();
      expect(rst.numRows).toBe(2);
    }
    expect(() =>
      tbl
        .query()
        .nearestTo(queryVec)
        .approxMode("turbo" as "fast"),
    ).toThrow("approx_mode must be one of");
  });

  it("should be able to query unindexed data", async () => {
    await tbl.createIndex("vec");
    await tbl.add([
      {
        id: 300,
        vec: Array(32)
          .fill(1)
          .map(() => Math.random()),
        tags: [],
      },
    ]);

    const plan1 = await tbl.query().nearestTo(queryVec).explainPlan(true);
    expect(plan1).toMatch("LanceScan");

    const plan2 = await tbl
      .query()
      .nearestTo(queryVec)
      .fastSearch()
      .explainPlan(true);
    expect(plan2).not.toMatch("LanceScan");
  });

  it("should be able to run analyze plan", async () => {
    await tbl.createIndex("vec");
    await tbl.add([
      {
        id: 300,
        vec: Array(32)
          .fill(1)
          .map(() => Math.random()),
        tags: [],
      },
    ]);

    const plan = await tbl.query().nearestTo(queryVec).analyzePlan();
    expect(plan).toMatch("AnalyzeExec");
    expect(plan).toMatch("metrics=");
  });

  it("should be able to query with row id", async () => {
    const results = await tbl
      .query()
      .nearestTo(queryVec)
      .withRowId()
      .limit(1)
      .toArray();
    expect(results.length).toBe(1);
    expect(results[0]).toHaveProperty("_rowid");
  });

  it("should allow parameters to be specified", async () => {
    await tbl.createIndex("vec", {
      config: Index.ivfPq({
        numPartitions: 10,
      }),
    });

    // TODO: Verify parameters when we can load index config as part of list indices
  });

  it("should be able to create 4bit IVF_PQ", async () => {
    await tbl.createIndex("vec", {
      config: Index.ivfPq({
        numPartitions: 10,
        numBits: 4,
      }),
    });
  });

  it("should be able to create IVF_RQ", async () => {
    await tbl.createIndex("vec", {
      config: Index.ivfRq({
        numPartitions: 10,
        numBits: 1,
      }),
    });
  });

  it("should be able to create IVF_SQ", async () => {
    await tbl.createIndex("vec", {
      config: Index.ivfSq({
        numPartitions: 10,
      }),
    });

    const indices = await tbl.listIndices();
    expect(indices).toHaveLength(1);
    expect(indices[0].indexType).toBe("IvfSq");
    expect(indices[0].columns).toEqual(["vec"]);
  });

  it.each([
    ["IvfPq", Index.ivfPq({ targetPartitionSize: 100 })],
    ["IvfFlat", Index.ivfFlat({ targetPartitionSize: 100 })],
    ["IvfRq", Index.ivfRq({ targetPartitionSize: 100 })],
    ["IvfSq", Index.ivfSq({ targetPartitionSize: 100 })],
    ["IvfHnswPq", Index.hnswPq({ targetPartitionSize: 100 })],
    ["IvfHnswSq", Index.hnswSq({ targetPartitionSize: 100 })],
  ])("should create %s with targetPartitionSize", async (indexType, config) => {
    await tbl.createIndex("vec", { config });

    const indices = await tbl.listIndices();
    expect(indices).toHaveLength(1);
    expect(indices[0].indexType).toBe(indexType);
    expect(
      (indices[0].indexDetails as Record<string, unknown>)[
        "target_partition_size"
      ],
    ).toBe(100);
  });

  it("should prefer numPartitions over targetPartitionSize", async () => {
    await tbl.createIndex("vec", {
      config: Index.ivfFlat({ numPartitions: 2, targetPartitionSize: 100 }),
    });

    // Lance records the target size the partition count implies: 300 rows / 2.
    const indices = await tbl.listIndices();
    expect(
      (indices[0].indexDetails as Record<string, unknown>)[
        "target_partition_size"
      ],
    ).toBe(150);
  });

  it("should allow me to replace (or not) an existing index", async () => {
    await tbl.createIndex("id");
    // Default is replace=true
    await tbl.createIndex("id");
    await expect(tbl.createIndex("id", { replace: false })).rejects.toThrow(
      "already exists",
    );
    await tbl.createIndex("id", { replace: true });
  });

  it.each(["createIndex", "createIndexAsync"] as const)(
    "should keep an existing index with existOk (%s)",
    async (method) => {
      const create = async (column: string, options: Partial<IndexOptions>) => {
        if (method === "createIndex") {
          await tbl.createIndex(column, options);
        } else {
          await (await tbl.createIndexAsync(column, options)).wait();
        }
      };
      // Creates the index when it does not exist yet.
      await create("id", { existOk: true });
      const version = await tbl.version();
      const indices = await tbl.listIndices();
      expect(indices.map((index) => index.name)).toEqual(["id_idx"]);

      // existOk wins over replace and keeps the existing definition.
      await create("id", {
        config: Index.bitmap(),
        replace: true,
        existOk: true,
      });
      await create("id", { replace: false, existOk: true });
      // An existing name is kept before the new column is validated.
      await create("missing", { name: "id_idx", existOk: true });
      expect(await tbl.version()).toBe(version);
      expect(await tbl.listIndices()).toEqual(indices);

      // Without existOk the existing behavior is unchanged.
      await expect(
        create("id", { replace: false, existOk: false }),
      ).rejects.toThrow("already exists");
      await create("id", {});
      expect(await tbl.version()).toBeGreaterThan(version);
      expect((await tbl.listIndices())[0].indexUuid).not.toBe(
        indices[0].indexUuid,
      );
    },
  );

  test("should create a scalar index on scalar columns", async () => {
    await tbl.createIndex("id");
    const indexDir = path.join(tmpDir.name, "test.lance", "_indices");
    expect(fs.readdirSync(indexDir)).toHaveLength(1);

    for await (const r of tbl.query().where("id > 1").select(["id"])) {
      expect(r.numRows).toBe(298);
    }
    // should also work with 'filter' alias
    for await (const r of tbl.query().filter("id > 1").select(["id"])) {
      expect(r.numRows).toBe(298);
    }
  });

  test("create a bitmap index", async () => {
    await tbl.createIndex("id", {
      config: Index.bitmap(),
    });
    const indexDir = path.join(tmpDir.name, "test.lance", "_indices");
    expect(fs.readdirSync(indexDir)).toHaveLength(1);
  });

  test("create a ZoneMap index and use it for range filters", async () => {
    await tbl.createIndex("id", { config: Index.zoneMap() });
    expect(await tbl.listIndices()).toEqual([
      expect.objectContaining({
        indexType: "ZoneMap",
        columns: ["id"],
      }),
    ]);

    const query = tbl.query().where("id >= 100 AND id < 110").select(["id"]);
    expect(await query.explainPlan(true)).toContain("ScalarIndexQuery");
    expect(
      (await query.toArray()).map((row) => row.id).sort((a, b) => a - b),
    ).toEqual(Array.from({ length: 10 }, (_, i) => i + 100));
  });

  test.each([
    ["default", undefined],
    ["custom", { numberOfItems: 64, probability: 0.01 }],
  ])("create a BloomFilter index with %s options", async (_, options) => {
    await tbl.createIndex("id", { config: Index.bloomFilter(options) });
    expect(await tbl.listIndices()).toEqual([
      expect.objectContaining({
        indexType: "BloomFilter",
        columns: ["id"],
      }),
    ]);

    const query = tbl.query().where("id IN (42, 142, 999)").select(["id"]);
    expect(await query.explainPlan(true)).toContain("ScalarIndexQuery");
    expect(
      (await query.toArray()).map((row) => row.id).sort((a, b) => a - b),
    ).toEqual([42, 142]);
  });

  test("create a hnswPq index", async () => {
    await tbl.createIndex("vec", {
      config: Index.hnswPq({
        numPartitions: 10,
      }),
    });
    const indexDir = path.join(tmpDir.name, "test.lance", "_indices");
    expect(fs.readdirSync(indexDir)).toHaveLength(1);
  });

  test("create a HnswSq index", async () => {
    await tbl.createIndex("vec", {
      config: Index.hnswSq({
        numPartitions: 10,
      }),
    });
    const indexDir = path.join(tmpDir.name, "test.lance", "_indices");
    expect(fs.readdirSync(indexDir)).toHaveLength(1);
  });

  test("create a label list index", async () => {
    await tbl.createIndex("tags", {
      config: Index.labelList(),
    });
    const indexDir = path.join(tmpDir.name, "test.lance", "_indices");
    expect(fs.readdirSync(indexDir)).toHaveLength(1);
  });

  test("create an FM index", async () => {
    // FM-Index accelerates substring search on a string/binary column.
    const db = await connect(tmpDir.name);
    const fmTbl = await db.createTable("fm_table", [
      { id: 0, text: "hello world" },
      { id: 1, text: "foo bar" },
    ]);
    await fmTbl.createIndex("text", {
      config: Index.fm(),
    });
    const indexDir = path.join(tmpDir.name, "fm_table.lance", "_indices");
    expect(fs.readdirSync(indexDir)).toHaveLength(1);
  });

  describe("on a GeoArrow column", () => {
    // Row `10 * y + x` sits at (x, y). The triangle's bounding box covers the
    // 25 points with x <= 4 and y <= 4, but only the 15 with x + y <= 4
    // intersect the triangle itself.
    const inTriangle =
      "ST_Intersects(geom, ST_GeomFromText('POLYGON ((0 0, 4 0, 0 4, 0 0))'))";
    const triangleIds = [0, 1, 2, 3, 4, 10, 11, 12, 13, 20, 21, 22, 30, 31, 40];
    let geoTbl: Table;

    beforeEach(async () => {
      const point = new Struct([
        new Field("x", new Float64(), false),
        new Field("y", new Float64(), false),
      ]);
      const geoSchema = new Schema([
        new Field("id", new Int32(), false),
        new Field(
          "geom",
          point,
          true,
          new Map([
            ["ARROW:extension:name", "geoarrow.point"],
            ["ARROW:extension:metadata", "{}"],
          ]),
        ),
        new Field(
          "vec",
          new FixedSizeList(2, new Field("item", new Float32())),
        ),
      ]);
      const data = makeArrowTable(
        Array.from({ length: 100 }, (_, i) => ({
          id: i,
          geom: { x: i % 10, y: Math.floor(i / 10) },
          vec: [i, i],
        })),
        { schema: geoSchema },
      );
      const db = await connect(tmpDir.name);
      geoTbl = await db.createTable("points", data);
    });

    const ids = (rows: { id: number }[]) => rows.map((row) => row.id);

    test("create an RTree index and filter with it", async () => {
      await geoTbl.createIndex("geom", { config: Index.rtree() });
      expect(await geoTbl.listIndices()).toEqual([
        expect.objectContaining({
          name: "geom_idx",
          indexType: "RTree",
          columns: ["geom"],
        }),
      ]);
      const stats = await geoTbl.indexStats("geom_idx");
      expect(stats?.indexType).toEqual("RTREE");
      expect(stats?.numIndexedRows).toEqual(100);

      const query = geoTbl.query().where(inTriangle);
      expect(await query.explainPlan(true)).toContain("ScalarIndexQuery");
      expect(ids(await query.toArray()).sort((a, b) => a - b)).toEqual(
        triangleIds,
      );
    });

    test("prefilter a vector search with an RTree index", async () => {
      await geoTbl.createIndex("geom", {
        config: Index.rtree({ pageSize: 16 }),
      });
      // Row 99 sits outside the triangle; its nearest vectors are 98, 97, ...
      const prefiltered = geoTbl
        .query()
        .nearestTo([99, 99])
        .where(inTriangle)
        .limit(5);
      expect(await prefiltered.explainPlan(true)).toContain("ScalarIndexQuery");
      expect(ids(await prefiltered.toArray())).toEqual([40, 31, 30, 22, 21]);

      const postfiltered = geoTbl
        .query()
        .nearestTo([99, 99])
        .where(inTriangle)
        .postfilter()
        .limit(5);
      expect(await postfiltered.toArray()).toEqual([]);
    });

    test("reject invalid RTree options", async () => {
      for (const pageSize of [1, 0, -1, 2.5, Number.NaN, 2 ** 32]) {
        expect(() => Index.rtree({ pageSize })).toThrow(
          "page_size must be at least 2",
        );
      }
      await expect(
        geoTbl.createIndex("id", { config: Index.rtree() }),
      ).rejects.toThrow("GeoArrow");
    });
  });

  test.each([
    ["ZoneMap", undefined, "ZoneMap"],
    ["BTREE", undefined, "BTree"],
    [
      "bloomfilter",
      // biome-ignore lint/style/useNamingConvention: plugin param name
      { number_of_items: 64, probability: 0.01 },
      "BloomFilter",
    ],
    ["bloomfilter", '{"number_of_items": 64}', "BloomFilter"],
  ])(
    "create a scalar plugin index by name (%s, %p)",
    async (indexType, params, expectedType) => {
      await tbl.createIndex("id", {
        config: Index.plugin(indexType, params),
        name: "id_plugin",
      });

      const indices = await tbl.listIndices();
      expect(indices).toHaveLength(1);
      expect(indices[0].name).toBe("id_plugin");
      expect(indices[0].indexType).toBe(expectedType);
      expect(indices[0].columns).toEqual(["id"]);

      const query = tbl.query().where("id = 42");
      expect(await query.explainPlan()).toContain("ScalarIndexQuery");
      expect(await query.toArray()).toHaveLength(1);
    },
  );

  test("lists a scalar plugin without a LanceDB type by its own name", async () => {
    const db = await connect(tmpDir.name);
    const textTbl = await db.createTable("minhash", [
      { text: "alpha beta" },
      { text: "beta gamma" },
    ]);
    await textTbl.createIndex("text", { config: Index.plugin("minhashlsh") });

    const indices = await textTbl.listIndices();
    expect(indices).toHaveLength(1);
    expect(indices[0].indexType).toBe("MinHashLsh");
  });

  test("rejects invalid scalar plugin configs", async () => {
    expect(() => Index.plugin("")).toThrow("must not be empty");
    expect(() => Index.plugin("  ")).toThrow("must not be empty");
    expect(() => Index.plugin("zonemap", "[1]")).toThrow(
      "must be a JSON object, got an array",
    );
    expect(() => Index.plugin("zonemap", "null")).toThrow(
      "must be a JSON object, got null",
    );
    expect(() => Index.plugin("zonemap", "{not json")).toThrow(
      "not valid JSON",
    );
    expect(() =>
      Index.plugin("zonemap", [1] as unknown as Record<string, unknown>),
    ).toThrow("must be a JSON object, got an array");

    await expect(
      tbl.createIndex("id", { config: Index.plugin("NoSuchPlugin") }),
    ).rejects.toThrow("No scalar index plugin found for name 'nosuchplugin'");
    await expect(
      tbl.createIndex("id", { config: Index.plugin("ngram") }),
    ).rejects.toThrow(/ngram/i);
    expect(await tbl.listIndices()).toHaveLength(0);
  });

  test("should be able to get index stats", async () => {
    await tbl.createIndex("id");

    const stats = await tbl.indexStats("id_idx");
    expect(stats).toBeDefined();
    expect(stats?.numIndexedRows).toEqual(300);
    expect(stats?.numUnindexedRows).toEqual(0);
    expect(stats?.distanceType).toBeUndefined();
    expect(stats?.indexType).toEqual("BTREE");
    expect(stats?.numIndices).toEqual(1);
  });

  test("when getting stats on non-existent index", async () => {
    const stats = await tbl.indexStats("some non-existent index");
    expect(stats).toBeUndefined();
  });

  test("should support name and train parameters", async () => {
    // Test with custom name
    await tbl.createIndex("vec", {
      config: Index.ivfPq({ numPartitions: 4 }),
      name: "my_custom_vector_index",
    });

    const indices = await tbl.listIndices();
    expect(indices).toHaveLength(1);
    expect(indices[0].name).toBe("my_custom_vector_index");

    // Test scalar index with train=false
    await tbl.createIndex("id", {
      config: Index.btree(),
      name: "btree_empty",
      train: false,
    });

    const allIndices = await tbl.listIndices();
    expect(allIndices).toHaveLength(2);
    expect(allIndices.some((idx) => idx.name === "btree_empty")).toBe(true);

    // Test with both name and train=true (use tags column)
    await tbl.createIndex("tags", {
      config: Index.labelList(),
      name: "tags_trained",
      train: true,
    });

    const finalIndices = await tbl.listIndices();
    expect(finalIndices).toHaveLength(3);
    expect(finalIndices.some((idx) => idx.name === "tags_trained")).toBe(true);
  });

  test("create ivf_flat with binary vectors", async () => {
    const db = await connect(tmpDir.name);
    const binarySchema = new Schema([
      new Field("id", new Int32(), true),
      new Field("vec", new FixedSizeList(32, new Field("item", new Uint8()))),
    ]);
    const tbl = await db.createTable(
      "binary",
      makeArrowTable(
        Array(300)
          .fill(1)
          .map((_, i) => ({
            id: i,
            vec: Array(32)
              .fill(1)
              .map(() => Math.floor(Math.random() * 255)),
          })),
        { schema: binarySchema },
      ),
    );
    await tbl.createIndex("vec", {
      config: Index.ivfFlat({ numPartitions: 10, distanceType: "hamming" }),
    });

    // query with binary vectors
    const queryVec = Array(32)
      .fill(1)
      .map(() => Math.floor(Math.random() * 255));
    const rst = await tbl.query().limit(5).nearestTo(queryVec).toArrow();
    expect(rst.numRows).toBe(5);
  });

  // TODO: Move this test to the query API test (making sure we can reject queries
  // when the dimension is incorrect)
  test("two columns with different dimensions", async () => {
    const db = await connect(tmpDir.name);
    const schema = new Schema([
      new Field("id", new Int32(), true),
      new Field("vec", new FixedSizeList(32, new Field("item", new Float32()))),
      new Field(
        "vec2",
        new FixedSizeList(64, new Field("item", new Float32())),
      ),
    ]);
    const tbl = await db.createTable(
      "two_vectors",
      makeArrowTable(
        Array(300)
          .fill(1)
          .map((_, i) => ({
            id: i,
            vec: Array(32)
              .fill(1)
              .map(() => Math.random()),
            vec2: Array(64) // different dimension
              .fill(1)
              .map(() => Math.random()),
          })),
        { schema },
      ),
    );

    // Only build index over v1
    await tbl.createIndex("vec", {
      config: Index.ivfPq({ numPartitions: 2, numSubVectors: 2 }),
      waitTimeoutSeconds: 30,
    });

    const rst = await tbl
      .query()
      .limit(2)
      .nearestTo(
        Array(32)
          .fill(1)
          .map(() => Math.random()),
      )
      .toArrow();
    expect(rst.numRows).toBe(2);

    // Search with specifying the column
    await expect(
      tbl
        .query()
        .limit(2)
        .nearestTo(
          Array(64)
            .fill(1)
            .map(() => Math.random()),
        )
        .column("vec")
        .toArrow(),
    ).rejects.toThrow(
      /.* query dim\(64\) doesn't match the column vec vector dim\(32\).*/,
    );

    const query64 = Array(64)
      .fill(1)
      .map(() => Math.random());
    const rst64Query = await tbl.query().limit(2).nearestTo(query64).toArrow();
    const rst64Search = await tbl
      .query()
      .limit(2)
      .nearestTo(query64)
      .column("vec2")
      .toArrow();
    expect(rst64Query.toString()).toEqual(rst64Search.toString());
    expect(rst64Query.numRows).toBe(2);
  });

  it("should expose rich metadata fields on IndexConfig", async () => {
    await tbl.createIndex("id", { config: Index.btree() });
    await tbl.createIndex("vec");

    const indicesByName = Object.fromEntries(
      (await tbl.listIndices()).map((idx) => [idx.name, idx]),
    );

    const scalarIdx = indicesByName["id_idx"];
    expect(scalarIdx).toBeDefined();
    expect(typeof scalarIdx.indexUuid).toBe("string");
    expect(scalarIdx.numIndexedRows).toBe(300);
    expect(scalarIdx.numUnindexedRows).toBe(0);
    expect(scalarIdx.numSegments).toBeGreaterThanOrEqual(1);
    expect(scalarIdx.sizeBytes).toBeGreaterThan(0);
    // Use toString check to avoid cross-realm instanceof failures with native Date objects
    expect(Object.prototype.toString.call(scalarIdx.createdAt)).toBe(
      "[object Date]",
    );
    expect((scalarIdx.createdAt as Date).getTime()).toBeGreaterThan(0);
    expect(typeof scalarIdx.indexDetails).toBe("object");

    const vectorIdx = indicesByName["vec_idx"];
    expect(vectorIdx).toBeDefined();
    expect(typeof vectorIdx.indexUuid).toBe("string");
    expect(vectorIdx.numIndexedRows).toBe(300);
    expect(typeof vectorIdx.indexDetails).toBe("object");
  });

  describe("with the code analyzer", () => {
    const text = "def parseHTTPRequest(user_id): pass";

    async function codeTable(options: Partial<FtsOptions> & { name?: string }) {
      const db = await connect(tmpDir.name);
      const table = await db.createTable(
        "code_analyzer",
        [{ text }, { text: "unrelated" }],
        { mode: "overwrite" },
      );
      await table.createIndex("text", {
        config: Index.fts(options),
        name: options.name,
      });
      return table;
    }

    async function matches(table: Table, query: string) {
      const rows = await table.search(query, "fts").toArray();
      return rows.map((row) => row.text);
    }

    it("uses a shared code analyzer preset with extra keys", async () => {
      const preset = {
        analyzer: "code" as const,
        splitIdentifiers: true,
        splitOnNumerics: false,
        preserveOriginal: false,
        indexOperators: true,
        name: "body_fts",
      };
      const table = await codeTable(preset);

      for (const query of ["http", "request", "parseHTTPRequest"]) {
        expect(await matches(table, query)).toEqual([text]);
      }

      const input = "user_id::utf8";
      const expected = ["user", "id", "::", "utf8"];
      const indexedTokens = await table.tokenize(input, {
        indexName: preset.name,
      });
      expect(indexedTokens.map((token) => token.text)).toEqual(expected);
      const directTokens = await tokenize(input, preset);
      expect(directTokens.map((token) => token.text)).toEqual(expected);
    });

    it("keeps identifiers whole when splitting is off", async () => {
      const table = await codeTable({
        analyzer: "code",
        splitIdentifiers: false,
      });

      expect(await matches(table, "request")).toEqual([]);
      expect(await matches(table, "parseHTTPRequest")).toEqual([text]);
    });

    it("treats analyzer code like the code base tokenizer", async () => {
      const table = await codeTable({ baseTokenizer: "code" });

      expect(await matches(table, "request")).toEqual([]);
      expect(await matches(table, "parseHTTPRequest")).toEqual([text]);
    });

    it.each([
      [{ analyzer: "code", baseTokenizer: "ngram" }, "requires baseTokenizer"],
      [{ analyzer: "text", baseTokenizer: "code" }, "requires analyzer 'code'"],
      [{ analyzer: "java" }, "analyzer must be"],
      [{ splitIdentifiers: true }, "require analyzer 'code'"],
      [
        { baseTokenizer: "raw", indexOperators: true },
        "require analyzer 'code'",
      ],
    ])("rejects invalid options %j", async (options, message) => {
      const ftsOptions = options as Partial<FtsOptions>;
      expect(() => Index.fts(ftsOptions)).toThrow(message);
      await expect(tokenize("hello", ftsOptions)).rejects.toThrow(message);
    });

    it.each([{ analyzer: "code" }, { baseTokenizer: "code" }] as const)(
      "tokenizes whole identifiers with %j",
      async (options) => {
        const tokens = await tokenize("parseHTTPRequest::utf8", options);
        expect(tokens.map((token) => token.text)).toEqual([
          "parsehttprequest",
          "utf8",
        ]);
      },
    );

    it("keeps original tokens and splits numeric subwords by default", async () => {
      const tokens = await tokenize("parseHTTPRequest::utf8", {
        analyzer: "code",
        splitIdentifiers: true,
      });
      expect(tokens.map((token) => token.text)).toEqual([
        "parsehttprequest",
        "parse",
        "http",
        "request",
        "utf8",
        "utf",
        "8",
      ]);
    });

    it("allows code flags set to false on a text index", () => {
      expect(() =>
        Index.fts({ splitIdentifiers: false, indexOperators: false }),
      ).not.toThrow();
    });
  });
});

describe("When querying a table", () => {
  let tmpDir: tmp.DirResult;
  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => tmpDir.removeCallback());

  it("should throw an error when timeout is reached", async () => {
    const db = await connect(tmpDir.name);
    const data = makeArrowTable([
      { text: "a", vector: [0.1, 0.2] },
      { text: "b", vector: [0.3, 0.4] },
    ]);
    const table = await db.createTable("test", data);
    await table.createIndex("text", { config: Index.fts() });

    await expect(
      table.query().where("text != 'a'").toArray({ timeoutMs: 0 }),
    ).rejects.toThrow("Query timeout");

    await expect(
      table.query().nearestTo([0.0, 0.0]).toArrow({ timeoutMs: 0 }),
    ).rejects.toThrow("Query timeout");

    await expect(
      table.search("a", "fts").toArray({ timeoutMs: 0 }),
    ).rejects.toThrow("Query timeout");

    await expect(
      table
        .query()
        .nearestToText("a")
        .nearestTo([0.0, 0.0])
        .toArrow({ timeoutMs: 0 }),
    ).rejects.toThrow("Query timeout");
  });
});

describe("Read consistency interval", () => {
  let tmpDir: tmp.DirResult;
  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => tmpDir.removeCallback());

  // const intervals = [undefined, 0, 0.1];
  const intervals = [0];
  test.each(intervals)("read consistency interval %p", async (interval) => {
    const db = await connect(tmpDir.name);
    const table = await db.createTable("my_table", [{ id: 1 }]);

    const db2 = await connect(tmpDir.name, {
      readConsistencyInterval: interval,
    });
    const table2 = await db2.openTable("my_table");
    expect(await table2.countRows()).toEqual(await table.countRows());

    await table.add([{ id: 2 }]);

    if (interval === undefined) {
      expect(await table2.countRows()).toEqual(1);
      // TODO: once we implement time travel we can uncomment this part of the test.
      // await table2.checkout_latest();
      // expect(await table2.countRows()).toEqual(2);
    } else if (interval === 0) {
      expect(await table2.countRows()).toEqual(2);
    } else {
      // interval == 0.1
      expect(await table2.countRows()).toEqual(1);
      await new Promise((r) => setTimeout(r, 100));
      expect(await table2.countRows()).toEqual(2);
    }
  });
});

describe("automatic search schema consistency", () => {
  let tmpDir: tmp.DirResult;

  class SchemaRefreshEmbedding extends EmbeddingFunction<string> {
    ndims() {
      return 2;
    }

    embeddingDataType() {
      return new Float32();
    }

    async computeSourceEmbeddings(data: string[]) {
      return data.map((value) => [value.length, 1]);
    }

    async computeQueryEmbeddings(value: string) {
      return [value.length, 1];
    }
  }

  function embeddingSchema() {
    const func = new SchemaRefreshEmbedding();
    return LanceSchema({
      text: func.sourceField(new Utf8()),
      vector: func.vectorField(),
    });
  }

  beforeEach(() => {
    getRegistry().reset();
    register("schema-refresh")(SchemaRefreshEmbedding);
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });

  afterEach(() => {
    getRegistry().reset();
    tmpDir.removeCallback();
  });

  it("rejects explicit counts before preparing embeddings and counts automatic FTS", async () => {
    const db = await connect(tmpDir.name, { readConsistencyInterval: 0 });
    const table = await db.createTable("docs", [{ text: "dog" }], {
      schema: embeddingSchema(),
    });
    const parse = jest.spyOn(getRegistry(), "parseFunctions");
    const embed = jest.spyOn(
      SchemaRefreshEmbedding.prototype,
      "computeQueryEmbeddings",
    );
    try {
      const auto = table.search("dog").limit(1);
      const vector = table.search("dog", "vector").limit(1);
      for (const query of [auto, vector]) {
        for (const trackTotalHits of [true, 1n]) {
          await expect(query.toResult({ trackTotalHits })).rejects.toThrow(
            UnsupportedMetadataError,
          );
        }
      }
      expect(parse).not.toHaveBeenCalled();
      expect(embed).not.toHaveBeenCalled();
      for (const query of [auto, vector]) {
        const off = await query.toResult({ trackTotalHits: false });
        expect((await off.next()).value?.numRows).toBe(1);
        expect(await off.finish()).toEqual({});
        expect((await query.toArray())[0].text).toBe("dog");
      }
      expect(embed).toHaveBeenCalledTimes(2);

      const replacement = await db.createTable(
        "docs",
        [{ text: "dog fish" }, { text: "dog dog" }],
        { mode: "overwrite" },
      );
      await replacement.createIndex("text", { config: Index.fts() });
      const exact = await auto.toResult({ trackTotalHits: true });
      expect((await exact.next()).value?.numRows).toBe(1);
      expect((await exact.finish()).totalHits).toEqual({
        value: 2n,
        relation: "eq",
      });
      const capped = await auto.toResult({ trackTotalHits: 1n });
      expect((await capped.finish()).totalHits).toEqual({
        value: 1n,
        relation: "gte",
      });
      expect(embed).toHaveBeenCalledTimes(2);
    } finally {
      parse.mockRestore();
      embed.mockRestore();
      db.close();
    }
  });

  it("uses the schema refreshed from another connection", async () => {
    const first = await connect(tmpDir.name, { readConsistencyInterval: 0 });
    const second = await connect(tmpDir.name, { readConsistencyInterval: 0 });

    try {
      const stale = await first.createTable("docs", [{ text: "before" }], {
        schema: embeddingSchema(),
      });
      const replacement = await second.createTable(
        "docs",
        [{ text: "after hello" }],
        { mode: "overwrite" },
      );
      await replacement.createIndex("text", { config: Index.fts() });

      const search = stale.search("hello");
      expect(search).toBeInstanceOf(AutoQuery);
      expect(search).not.toBeInstanceOf(Query);
      expect(search).not.toBeInstanceOf(VectorQuery);
      expect("nprobes" in search).toBe(false);

      const rows = await search.toArray();
      expect(rows[0].text).toBe("after hello");
      expect((await stale.schema()).metadata.has("embedding_functions")).toBe(
        false,
      );
    } finally {
      first.close();
      second.close();
    }
  });

  it("tracks embedding metadata across checkout and restore", async () => {
    const first = await connect(tmpDir.name, { readConsistencyInterval: 0 });
    const second = await connect(tmpDir.name, { readConsistencyInterval: 0 });

    try {
      await first.createTable("docs", [{ text: "before" }], {
        schema: embeddingSchema(),
      });
      const table = await second.createTable(
        "docs",
        [{ text: "after hello" }],
        { mode: "overwrite" },
      );
      await table.createIndex("text", { config: Index.fts() });

      await table.checkout(1);
      expect((await table.search("before").toArray())[0].text).toBe("before");

      await table.checkoutLatest();
      expect((await table.search("hello").toArray())[0].text).toBe(
        "after hello",
      );

      await table.checkout(1);
      await table.restore();
      expect((await table.search("before").toArray())[0].text).toBe("before");
    } finally {
      first.close();
      second.close();
    }
  });

  it("pins automatic search while computing an embedding", async () => {
    let markStarted!: () => void;
    let releaseEmbedding!: () => void;
    const started = new Promise<void>((resolve) => {
      markStarted = resolve;
    });
    const released = new Promise<void>((resolve) => {
      releaseEmbedding = resolve;
    });

    class BlockingEmbedding extends SchemaRefreshEmbedding {
      async computeQueryEmbeddings(value: string) {
        markStarted();
        await released;
        return [value.length, 1];
      }
    }

    register("schema-refresh-blocking")(BlockingEmbedding);
    const func = new BlockingEmbedding();
    const schema = LanceSchema({
      text: func.sourceField(new Utf8()),
      vector: func.vectorField(),
    });
    const first = await connect(tmpDir.name, { readConsistencyInterval: 0 });
    const second = await connect(tmpDir.name, { readConsistencyInterval: 0 });

    try {
      const table = await first.createTable(
        "docs",
        [{ text: "hello before" }],
        { schema },
      );
      const pending = table.search("hello").toArray();
      await started;

      const replacement = await second.createTable(
        "docs",
        [{ text: "hello after" }],
        { mode: "overwrite" },
      );
      await replacement.createIndex("text", { config: Index.fts() });
      releaseEmbedding();

      expect((await pending)[0].text).toBe("hello before");
    } finally {
      releaseEmbedding();
      first.close();
      second.close();
    }
  });

  it("refreshes a reused automatic search for every execution", async () => {
    const first = await connect(tmpDir.name, { readConsistencyInterval: 0 });
    const second = await connect(tmpDir.name, { readConsistencyInterval: 0 });

    try {
      const table = await first.createTable("docs", [
        { text: "hello before", marker: "before" },
      ]);
      await table.createIndex("text", { config: Index.fts() });
      const search = table.search("hello").select(["text"]);

      const before = (await search.toArray())[0];
      expect(before.text).toBe("hello before");
      expect(before.marker).toBeUndefined();

      const replacement = await second.createTable(
        "docs",
        [{ text: "hello after", marker: "after" }],
        { mode: "overwrite" },
      );
      await replacement.createIndex("text", { config: Index.fts() });

      const after = (await search.toArray())[0];
      expect(after.text).toBe("hello after");
      expect(after.marker).toBeUndefined();
    } finally {
      first.close();
      second.close();
    }
  });
});

describe("schema evolution", function () {
  let tmpDir: tmp.DirResult;
  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => {
    tmpDir.removeCallback();
  });

  // Create a new sample table
  it("can add a new column to the schema", async function () {
    const con = await connect(tmpDir.name);
    const table = await con.createTable("vectors", [
      { id: 1n, vector: [0.1, 0.2] },
    ]);

    await table.addColumns([
      { name: "price", valueSql: "cast(10.0 as float)" },
    ]);

    const expectedSchema = new Schema([
      new Field("id", new Int64(), true),
      new Field(
        "vector",
        new FixedSizeList(2, new Field("item", new Float32(), true)),
        true,
      ),
      new Field("price", new Float32(), false),
    ]);
    expect(await table.schema()).toEqual(expectedSchema);
  });

  it("adds precomputed Arrow columns in live row order across fragments", async () => {
    const db = await connect(tmpDir.name);
    const table = await db.createTable("labels", [{ id: 1 }, { id: 2 }]);
    await table.add([{ id: 3 }, { id: 4 }]);
    await table.delete("id = 2");

    const first = arrow.tableFromArrays({ score: new Int32Array([10, 30]) });
    const last = arrow.tableFromArrays({ score: new Int32Array([40]) });
    const scores = new ArrowTable(first.schema, [
      ...first.batches,
      ...last.batches,
      first.batches[0].slice(0, 0),
    ]);
    await table.addColumns(scores);

    const rows = await table.query().toArray();
    expect(rows.map(({ id, score }) => [id, score]).sort()).toEqual([
      [1, 10],
      [3, 30],
      [4, 40],
    ]);
  });

  it("rejects precomputed Arrow columns on Enterprise before sending the data", async () => {
    const addColumnsFromData = jest.fn();
    const table = new LocalTable({
      isNative: () => false,
      addColumnsFromData,
    } as unknown as NativeTable);
    await expect(
      table.addColumns(arrow.tableFromArrays({ score: new Int32Array([10]) })),
    ).rejects.toMatchObject({
      name: NotSupportedError.name,
      message: "Adding columns from an Arrow Table requires LanceDB Embedded",
    });
    expect(addColumnsFromData).not.toHaveBeenCalled();
  });

  it.each([
    { values: [10], message: /ended before producing values/i },
    { values: [10, 20, 30], message: /more values than expected/i },
  ])(
    "rejects a mismatched precomputed Arrow column without changing the table (%#)",
    async ({ values, message }) => {
      const db = await connect(tmpDir.name);
      const table = await db.createTable("labels", [{ id: 1 }, { id: 2 }]);
      const version = await table.version();
      const score = new Int32Array(values);
      await expect(
        table.addColumns(arrow.tableFromArrays({ score })),
      ).rejects.toThrow(message);
      const reopened = await db.openTable("labels");
      expect(await reopened.version()).toBe(version);
      expect((await reopened.schema()).fields.map(({ name }) => name)).toEqual([
        "id",
      ]);
      expect(
        (await reopened.query().toArray()).map(({ id }) => id).sort(),
      ).toEqual([1, 2]);
    },
  );

  it("can add columns with schema for explicit data types", async function () {
    const con = await connect(tmpDir.name);
    const table = await con.createTable("vectors", [
      { id: 1n, vector: [0.1, 0.2] },
    ]);

    // Define schema for new columns with explicit data types
    // Note: All columns must be nullable when using addColumns with Schema
    // because they are initially populated with null values
    const newColumnsSchema = new Schema([
      new Field("price", new Float64(), true),
      new Field("category", new Utf8(), true),
      new Field("rating", new Int32(), true),
    ]);

    const result = await table.addColumns(newColumnsSchema);
    expect(result).toHaveProperty("version");
    expect(result.version).toBe(2);

    const expectedSchema = new Schema([
      new Field("id", new Int64(), true),
      new Field(
        "vector",
        new FixedSizeList(2, new Field("item", new Float32(), true)),
        true,
      ),
      new Field("price", new Float64(), true),
      new Field("category", new Utf8(), true),
      new Field("rating", new Int32(), true),
    ]);
    expect(await table.schema()).toEqual(expectedSchema);

    // Verify that new columns are populated with null values
    const results = await table.query().toArray();
    expect(results).toHaveLength(1);
    expect(results[0].price).toBeNull();
    expect(results[0].category).toBeNull();
    expect(results[0].rating).toBeNull();
  });

  it("can add a single column using Field", async function () {
    const con = await connect(tmpDir.name);
    const table = await con.createTable("vectors", [
      { id: 1n, vector: [0.1, 0.2] },
    ]);

    // Add a single field
    const priceField = new Field("price", new Float64(), true);
    const result = await table.addColumns(priceField);
    expect(result).toHaveProperty("version");
    expect(result.version).toBe(2);

    const expectedSchema = new Schema([
      new Field("id", new Int64(), true),
      new Field(
        "vector",
        new FixedSizeList(2, new Field("item", new Float32(), true)),
        true,
      ),
      new Field("price", new Float64(), true),
    ]);
    expect(await table.schema()).toEqual(expectedSchema);
  });

  it("can add multiple columns using array of Fields", async function () {
    const con = await connect(tmpDir.name);
    const table = await con.createTable("vectors", [
      { id: 1n, vector: [0.1, 0.2] },
    ]);

    // Add multiple fields as array
    const fields = [
      new Field("price", new Float64(), true),
      new Field("category", new Utf8(), true),
    ];
    const result = await table.addColumns(fields);
    expect(result).toHaveProperty("version");
    expect(result.version).toBe(2);

    const expectedSchema = new Schema([
      new Field("id", new Int64(), true),
      new Field(
        "vector",
        new FixedSizeList(2, new Field("item", new Float32(), true)),
        true,
      ),
      new Field("price", new Float64(), true),
      new Field("category", new Utf8(), true),
    ]);
    expect(await table.schema()).toEqual(expectedSchema);
  });

  it("can add columns from cross-copy apache-arrow Field, Field[], and Schema", async function () {
    for (const [idx, arrowLib] of arrowVersions.entries()) {
      // biome-ignore lint/suspicious/noExplicitAny: ApacheArrow union is not directly constructable under tsc
      const arrowCopy = arrowLib as any;
      const con = await connect(tmpDir.name);
      const table = await con.createTable(`cross_copy_${idx}`, [
        { id: 1n, vector: [0.1, 0.2] },
      ]);

      // Single Field from another copy/version of apache-arrow
      const singleField = new arrowCopy.Field(
        "price",
        new arrowCopy.Float64(),
        true,
      );
      await table.addColumns(singleField);

      // Field[] from another copy/version of apache-arrow
      const fieldArray = [
        new arrowCopy.Field("category", new arrowCopy.Utf8(), true),
        new arrowCopy.Field("rating", new arrowCopy.Int32(), true),
      ];
      await table.addColumns(fieldArray);

      // Schema from another copy/version of apache-arrow
      const foreignSchema = new arrowCopy.Schema([
        new arrowCopy.Field("score", new arrowCopy.Float32(), true),
      ]);
      await table.addColumns(foreignSchema);

      const schema = await table.schema();
      expect(schema.fields.map((f) => f.name)).toEqual([
        "id",
        "vector",
        "price",
        "category",
        "rating",
        "score",
      ]);

      const rows = await table.query().toArray();
      expect(rows).toHaveLength(1);
      expect(rows[0].price).toBeNull();
      expect(rows[0].category).toBeNull();
      expect(rows[0].rating).toBeNull();
      expect(rows[0].score).toBeNull();
    }

    // Own Schema wrapping a foreign Field (Arrow 21 `instanceof Field` hazard)
    const con = await connect(tmpDir.name);
    const mixedTable = await con.createTable("cross_copy_mixed", [
      { id: 1n, vector: [0.1, 0.2] },
    ]);
    const mixedSchema = new Schema([
      new latestArrow.Field(
        "mixed",
        new latestArrow.Float64(),
        true,
      ) as unknown as Field,
    ]);
    await mixedTable.addColumns(mixedSchema);
    expect((await mixedTable.schema()).fields.map((f) => f.name)).toEqual([
      "id",
      "vector",
      "mixed",
    ]);

    // Field[] with two columns sharing one dictionary ID must share one sanitization context
    const innerMock = {
      addColumnsWithSchema: jest.fn().mockResolvedValue({ version: 2 }),
    };
    const mockTable = new LocalTable(
      innerMock as unknown as ConstructorParameters<typeof LocalTable>[0],
    );
    const sharedDict = new latestArrow.Dictionary(
      new latestArrow.Utf8(),
      new latestArrow.Int32(),
      17,
      false,
    );
    const sharedDictFields = ["a", "b"].map(
      (name) => new latestArrow.Field(name, sharedDict, true),
    );
    await expect(mockTable.addColumns(sharedDictFields)).resolves.toEqual({
      version: 2,
    });
    expect(innerMock.addColumnsWithSchema).toHaveBeenCalledTimes(1);

    await expect(
      mixedTable.addColumns(null as unknown as Schema),
    ).rejects.toThrow("Invalid input type for addColumns");
  });

  it("can alter the columns in the schema", async function () {
    const con = await connect(tmpDir.name);
    const schema = new Schema([
      new Field("id", new Int64(), true),
      new Field(
        "vector",
        new FixedSizeList(2, new Field("item", new Float32(), true)),
        true,
      ),
      new Field("price", new Float64(), false),
    ]);
    const table = await con.createTable("vectors", [
      { id: 1n, vector: [0.1, 0.2] },
    ]);
    // Can create a non-nullable column only through addColumns at the moment.
    const addColumnsRes = await table.addColumns([
      { name: "price", valueSql: "cast(10.0 as double)" },
    ]);
    expect(addColumnsRes).toHaveProperty("version");
    expect(addColumnsRes.version).toBe(2);
    expect(await table.schema()).toEqual(schema);

    const alterColumnsRes = await table.alterColumns([
      { path: "id", rename: "new_id" },
      { path: "price", nullable: true },
    ]);
    expect(alterColumnsRes).toHaveProperty("version");
    expect(alterColumnsRes.version).toBe(3);

    const expectedSchema = new Schema([
      new Field("new_id", new Int64(), true),
      new Field(
        "vector",
        new FixedSizeList(2, new Field("item", new Float32(), true)),
        true,
      ),
      new Field("price", new Float64(), true),
    ]);
    expect(await table.schema()).toEqual(expectedSchema);

    await table.alterColumns([{ path: "new_id", dataType: "int32" }]);
    const expectedSchema2 = new Schema([
      new Field("new_id", new Int32(), true),
      new Field(
        "vector",
        new FixedSizeList(2, new Field("item", new Float32(), true)),
        true,
      ),
      new Field("price", new Float64(), true),
    ]);
    expect(await table.schema()).toEqual(expectedSchema2);

    await table.alterColumns([
      {
        path: "vector",
        dataType: new FixedSizeList(2, new Field("item", new Float64(), true)),
      },
    ]);
    const expectedSchema3 = new Schema([
      new Field("new_id", new Int32(), true),
      new Field(
        "vector",
        new FixedSizeList(2, new Field("item", new Float64(), true)),
        true,
      ),
      new Field("price", new Float64(), true),
    ]);
    expect(await table.schema()).toEqual(expectedSchema3);
  });

  it("can update field metadata", async function () {
    const con = await connect(tmpDir.name);
    const table = await con.createTable("fm", [
      { id: 1, category: "a" },
      { id: 2, category: "b" },
    ]);

    const res = await table.updateFieldMetadata([
      { path: "category", metadata: { unit: "label", pii: "false" } },
    ]);
    expect(res).toHaveProperty("version");
    expect(res.version).toBe(2);

    let cat = (await table.schema()).fields.find((f) => f.name === "category");
    expect(cat?.metadata.get("unit")).toBe("label");
    expect(cat?.metadata.get("pii")).toBe("false");

    // merge: add a key, delete one via null, keep the rest
    await table.updateFieldMetadata([
      { path: "category", metadata: { source: "import", pii: null } },
    ]);
    cat = (await table.schema()).fields.find((f) => f.name === "category");
    expect(cat?.metadata.get("unit")).toBe("label"); // preserved
    expect(cat?.metadata.get("source")).toBe("import"); // added
    expect(cat?.metadata.has("pii")).toBe(false); // deleted
  });

  it("can cast to various types", async function () {
    const con = await connect(tmpDir.name);

    // integers
    const intTypes = [
      new arrow.Int8(),
      new arrow.Int16(),
      new arrow.Int32(),
      new arrow.Int64(),
      new arrow.Uint8(),
      new arrow.Uint16(),
      new arrow.Uint32(),
      new arrow.Uint64(),
    ];
    const tableInts = await con.createTable("ints", [{ id: 1n }], {
      schema: new Schema([new Field("id", new Int64(), true)]),
    });
    for (const intType of intTypes) {
      await tableInts.alterColumns([{ path: "id", dataType: intType }]);
      const schema = new Schema([new Field("id", intType, true)]);
      expect(await tableInts.schema()).toEqual(schema);
    }

    // floats
    const floatTypes = [
      new arrow.Float16(),
      new arrow.Float32(),
      new arrow.Float64(),
    ];
    const tableFloats = await con.createTable("floats", [{ val: 2.1 }], {
      schema: new Schema([new Field("val", new Float32(), true)]),
    });
    for (const floatType of floatTypes) {
      await tableFloats.alterColumns([{ path: "val", dataType: floatType }]);
      const schema = new Schema([new Field("val", floatType, true)]);
      expect(await tableFloats.schema()).toEqual(schema);
    }

    // Lists of floats
    const listTypes = [
      new arrow.List(new arrow.Field("item", new arrow.Float32(), true)),
      new arrow.FixedSizeList(
        2,
        new arrow.Field("item", new arrow.Float64(), true),
      ),
      new arrow.FixedSizeList(
        2,
        new arrow.Field("item", new arrow.Float16(), true),
      ),
      new arrow.FixedSizeList(
        2,
        new arrow.Field("item", new arrow.Float32(), true),
      ),
    ];
    const tableLists = await con.createTable("lists", [{ val: [2.1, 3.2] }], {
      schema: new Schema([
        new Field(
          "val",
          new FixedSizeList(2, new arrow.Field("item", new Float32())),
          true,
        ),
      ]),
    });
    for (const listType of listTypes) {
      await tableLists.alterColumns([{ path: "val", dataType: listType }]);
      const schema = new Schema([new Field("val", listType, true)]);
      expect(await tableLists.schema()).toEqual(schema);
    }

    // timestamps and durations in another time unit
    const tableTimes = await con.createTable(
      "times",
      [{ ts: new Date(0), dur: 1000n }],
      {
        schema: new Schema([
          new Field("ts", new arrow.TimestampMillisecond(), true),
          new Field(
            "dur",
            new arrow.Duration(arrow.TimeUnit.MILLISECOND),
            true,
          ),
        ]),
      },
    );
    await tableTimes.alterColumns([
      { path: "ts", dataType: new arrow.TimestampMicrosecond() },
      { path: "dur", dataType: new arrow.Duration(arrow.TimeUnit.MICROSECOND) },
    ]);
    expect(await tableTimes.schema()).toEqual(
      new Schema([
        new Field("ts", new arrow.TimestampMicrosecond(null), true),
        new Field("dur", new arrow.Duration(arrow.TimeUnit.MICROSECOND), true),
      ]),
    );
  });

  it("preserves nested child field metadata in alterColumns", async function () {
    const con = await connect(tmpDir.name);
    const table = await con.createTable("list_meta", [{ val: [1.5, 2.5] }], {
      schema: new Schema([
        new Field(
          "val",
          new arrow.List(new arrow.Field("item", new arrow.Float32(), true)),
          true,
        ),
      ]),
    });

    const targetType = new arrow.List(
      new arrow.Field(
        "item",
        new arrow.Float64(),
        true,
        new Map([
          ["unit", "meters"],
          ["source", "sensor"],
        ]),
      ),
    );
    await table.alterColumns([{ path: "val", dataType: targetType }]);

    const updatedSchema = await table.schema();
    const updatedList = updatedSchema.fields[0].type as arrow.List;
    expect(updatedList.children[0].type).toEqual(new arrow.Float64());
    expect(updatedList.children[0].metadata).toEqual(
      new Map([
        ["unit", "meters"],
        ["source", "sensor"],
      ]),
    );
  });

  it("alters columns to FixedSizeBinary, Time, and LargeList types", async function () {
    const con = await connect(tmpDir.name);
    const table = await con.createEmptyTable(
      "alter_extra_types",
      new Schema([
        new Field("bin", new arrow.Binary(), true),
        new Field("t32", new arrow.TimeSecond(), true),
        new Field("t64", new arrow.TimeMicrosecond(), true),
        new Field(
          "items",
          new arrow.List(new arrow.Field("item", new arrow.Int32(), true)),
          true,
        ),
      ]),
    );

    const updates: { path: string; dataType: arrow.DataType }[] = [
      { path: "t32", dataType: new arrow.TimeMillisecond() },
      { path: "t64", dataType: new arrow.TimeNanosecond() },
    ];
    if ("LargeList" in arrow.Type) {
      const largeList = new latestArrow.LargeList(
        new latestArrow.Field("item", new latestArrow.Int64(), true),
      );
      updates.push({
        path: "items",
        dataType: largeList as unknown as arrow.DataType,
      });
    }
    await table.alterColumns(updates);

    const updated = await table.schema();
    expect(updated.fields[1].type).toEqual(new arrow.TimeMillisecond());
    expect(updated.fields[2].type).toEqual(new arrow.TimeNanosecond());
    if ("LargeList" in arrow.Type) {
      expect(updated.fields[3].type.typeId).toBe(latestArrow.Type.LargeList);
    }

    // Rust parses FixedSizeBinary JSON as FixedSizeBinary(4) rather than failing
    // with an invalid data type parse error.
    await expect(
      table.alterColumns([
        { path: "bin", dataType: new arrow.FixedSizeBinary(4) },
      ]),
    ).rejects.toThrow(
      /Cannot cast column "bin" from Binary to FixedSizeBinary\(4\)/,
    );
  });

  it("can drop a column from the schema", async function () {
    const con = await connect(tmpDir.name);
    const table = await con.createTable("vectors", [
      { id: 1n, vector: [0.1, 0.2] },
    ]);
    const dropColumnsRes = await table.dropColumns(["vector"]);
    expect(dropColumnsRes).toHaveProperty("version");
    expect(dropColumnsRes.version).toBe(2);

    const expectedSchema = new Schema([new Field("id", new Int64(), true)]);
    expect(await table.schema()).toEqual(expectedSchema);
  });
});

describe("when dealing with versioning", () => {
  let tmpDir: tmp.DirResult;
  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => {
    tmpDir.removeCallback();
  });

  it("can travel in time", async () => {
    // Setup
    const con = await connect(tmpDir.name);
    const table = await con.createTable("vectors", [
      { id: 1n, vector: [0.1, 0.2] },
    ]);
    const version = await table.version();
    await table.add([{ id: 2n, vector: [0.1, 0.2] }]);
    expect(await table.countRows()).toBe(2);
    // Make sure we can rewind
    await table.checkout(version);
    expect(await table.countRows()).toBe(1);
    // Can't add data in time travel mode
    await expect(table.add([{ id: 3n, vector: [0.1, 0.2] }])).rejects.toThrow(
      "table cannot be modified when a specific version is checked out",
    );
    // Can go back to normal mode
    await table.checkoutLatest();
    expect(await table.countRows()).toBe(2);
    // Should be able to add data again
    await table.add([{ id: 2n, vector: [0.1, 0.2] }]);
    expect(await table.countRows()).toBe(3);
    // Now checkout and restore
    await table.checkout(version);
    await table.restore();
    expect(await table.countRows()).toBe(1);
    // Should be able to add data
    await table.add([{ id: 2n, vector: [0.1, 0.2] }]);
    expect(await table.countRows()).toBe(2);
    // Can't use restore if not checked out
    await expect(table.restore()).rejects.toThrow(
      "checkout before running restore",
    );
  });

  // Keeps consecutive commits in different milliseconds
  const nextMillisecond = () => new Promise((r) => setTimeout(r, 5));

  it("can checkout by timestamp", async () => {
    const con = await connect(tmpDir.name);
    const table = await con.createTable("vectors", [{ id: 1 }]);
    await nextMillisecond();
    const between = new Date();
    await nextMillisecond();
    await table.add([{ id: 2 }]);
    await nextMillisecond();
    await table.add([{ id: 3 }]);
    const versions = await table.listVersions();

    await table.checkout(between);
    expect(await table.version()).toBe(1);
    expect(await table.countRows()).toBe(1);
    await expect(table.add([{ id: 4 }])).rejects.toThrow(
      "table cannot be modified when a specific version is checked out",
    );

    // Each version's own timestamp selects that version
    for (const { version, timestamp } of versions) {
      await table.checkout(timestamp);
      expect(await table.version()).toBe(version);
    }

    // A failed checkout leaves the handle where it was
    await table.checkout(2);
    await expect(
      table.checkout(new Date(versions[0].timestamp.getTime() - 1)),
    ).rejects.toThrow("No table version is available at or before");
    await expect(table.checkout(new Date(Number.NaN))).rejects.toThrow(
      "checkout timestamp is an invalid Date",
    );
    await expect(table.checkout(new Date(8.64e15))).rejects.toThrow(
      "checkout timestamp is out of range",
    );
    expect(await table.version()).toBe(2);

    await table.checkoutLatest();
    expect(await table.countRows()).toBe(3);
  });

  it("checks out by timestamp on the handle's branch", async () => {
    const con = await connect(tmpDir.name);
    const table = await con.createTable("vectors", [{ id: 1 }]);
    const branch = await (await table.branches()).create("exp");
    await branch.add([{ id: 2 }]);
    const branchTime = (await branch.listVersions()).at(-1)!;
    await nextMillisecond();
    await branch.add([{ id: 3 }]);
    await table.add([{ id: 4 }, { id: 5 }, { id: 6 }]);

    await branch.checkout(branchTime.timestamp);
    expect(branch.currentBranch()).toBe("exp");
    expect(await branch.version()).toBe(branchTime.version);
    expect(await branch.countRows()).toBe(2);
  });

  it("rejects a fractional checkout version", async () => {
    const con = await connect(tmpDir.name);
    const table = await con.createTable("vectors", [
      { id: 1n, vector: [0.1, 0.2] },
    ]);
    // A fractional version would be silently truncated at the N-API boundary.
    await expect(table.checkout(1.5)).rejects.toThrow(
      "version must be a non-negative integer",
    );
  });
});

function legacyBlob(name: string): Field {
  const field = blob(name);
  return new Field(
    name,
    new Struct((field.type as Struct).children.slice(0, 2)),
    field.nullable,
    field.metadata,
  );
}

describe("when dealing with blob columns", () => {
  let tmpDir: tmp.DirResult;
  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => {
    tmpDir.removeCallback();
  });

  it.each([false, true])(
    "normalizes Arrow blob layouts for append and merge (range target: %s)",
    async (wide) => {
      const db = await connect(tmpDir.name);
      const schema = (full: boolean) =>
        new Schema([
          new Field("id", new Int64(), true),
          full ? blob("image") : legacyBlob("image"),
        ]);
      const table = await db.createTable(
        "layouts",
        [{ id: 1n, image: Buffer.from("old") }],
        { schema: schema(wide) },
      );
      await table.add(
        makeArrowTable([{ id: 2n, image: Buffer.from("appended") }], {
          schema: schema(!wide),
        }),
      );
      await table
        .mergeInsert("id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute(
          makeArrowTable(
            [
              { id: 1n, image: Buffer.from("updated") },
              { id: 3n, image: Buffer.from("inserted") },
            ],
            { schema: schema(!wide) },
          ),
        );
      expect(await table.schema()).toEqual(
        new Schema(
          schema(wide).fields,
          new Map([["lance.blob.managed", "true"]]),
        ),
      );
      const rows = await table.query().withRowId().toArray();
      rows.sort((a, b) => Number(a.id - b.id));
      expect(
        await table.fetchBlobs(
          "image",
          rows.map((row) => row._rowid as bigint),
        ),
      ).toEqual([
        Buffer.from("updated"),
        Buffer.from("appended"),
        Buffer.from("inserted"),
      ]);
      if (!wide) {
        const bad = makeArrowTable(
          [
            {
              id: 1n,
              image: { uri: "s3://registered/file", position: 0, size: 6 },
            },
          ],
          { schema: schema(true) },
        );
        const version = await table.version();
        await expect(table.add(bad)).rejects.toThrow(
          /cannot store byte ranges/,
        );
        await expect(
          table
            .mergeInsert("id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute(bad),
        ).rejects.toThrow(/cannot store byte ranges/);
        expect(await table.version()).toBe(version);
        expect(await table.countRows()).toBe(3);
      }
      const replacement = makeArrowTable(
        [{ id: 4n, image: Buffer.from("replacement") }],
        { schema: schema(!wide) },
      );
      await table.add(replacement, { mode: "overwrite" });
      expect(await table.schema()).toEqual(schema(!wide));
      expect(await table.countRows()).toBe(1);
      const [row] = await table.query().withRowId().toArray();
      expect(await table.fetchBlobs("image", [row._rowid as bigint])).toEqual([
        Buffer.from("replacement"),
      ]);
    },
  );

  it("rejects unsupported blob values in createTable and add", async () => {
    const db = await connect(tmpDir.name);
    const schema = new Schema([
      new Field("id", new Int64(), true),
      blob("image"),
    ]);
    const row = { id: 1n, image: new ReadableStream() };

    await expect(db.createTable("invalid", [row], { schema })).rejects.toThrow(
      /field image at row 0/,
    );

    const table = await db.createEmptyTable("empty", schema);
    await expect(table.add([row])).rejects.toThrow(/field image at row 0/);
    await expect(table.countRows()).resolves.toBe(0);
  });

  it("supports allowExternalBlobOutsideBases in createTable and rejects it in createEmptyTable", async () => {
    const tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(tmpDir.name);
    const schema = new Schema([
      new Field("id", new Int64(), true),
      blob("payload"),
    ]);
    const externalDir = tmp.dirSync({ unsafeCleanup: true });
    const payload = new Uint8Array([9, 8, 7, 6]);
    const filePath = path.join(externalDir.name, "created.bin");
    fs.writeFileSync(filePath, payload);
    const uri = pathToFileURL(filePath).toString();

    await expect(
      db.createEmptyTable("empty_external", schema, {
        allowExternalBlobOutsideBases: true,
      }),
    ).rejects.toThrow("allowExternalBlobOutsideBases");

    await expect(
      db.createTable("rejected_default", [{ id: 1n, payload: uri }], {
        schema,
      }),
    ).rejects.toThrow("allow_external_blob_outside_bases");

    await expect(
      db.createTable("rejected_false", [{ id: 1n, payload: uri }], {
        schema,
        allowExternalBlobOutsideBases: false,
      }),
    ).rejects.toThrow("allow_external_blob_outside_bases");

    const created = await db.createTable(
      "allowed_created",
      [{ id: 1n, payload: uri }],
      {
        schema,
        allowExternalBlobOutsideBases: true,
      },
    );
    await expect(created.countRows()).resolves.toBe(1);
    created.close();

    const defaultReopened = await db.openTable("allowed_created");
    const defaultRows = await defaultReopened.query().withRowId().toArray();
    await expect(
      defaultReopened.fetchBlobs("payload", [defaultRows[0]._rowid as bigint]),
    ).rejects.toThrow("allow_external_blob_outside_bases");
    defaultReopened.close();

    const reopened = await db.openTable("allowed_created", undefined, {
      allowExternalBlobOutsideBases: true,
    });
    const rows = await reopened.query().withRowId().toArray();
    expect(rows).toHaveLength(1);
    expect(rows[0].payload.blob_uri).toBe(uri);
    const bytes = await reopened.fetchBlobs("payload", [
      rows[0]._rowid as bigint,
    ]);
    expect(bytes[0]).toEqual(Buffer.from(payload));
    reopened.close();
  });

  it("requires an explicit opt-in for blob URIs outside registered bases", async () => {
    const { table, uri } = await openExternalBlobTable();

    await expect(table.add([{ id: 1n, payload: uri }])).rejects.toThrow(
      "allow_external_blob_outside_bases",
    );
    await expect(table.countRows()).resolves.toBe(0);

    await expect(
      table.add([{ id: 2n, payload: uri }], {
        allowExternalBlobOutsideBases: false,
      }),
    ).rejects.toThrow("allow_external_blob_outside_bases");
    await expect(table.countRows()).resolves.toBe(0);
  });

  it.each([
    ["URI string", (uri: string) => uri],
    ["URI struct", (uri: string) => ({ uri })],
    ["URL", (uri: string) => new URL(uri)],
    ["URL struct", (uri: string) => ({ uri: new URL(uri) })],
  ])(
    "round-trips an external blob from a %s after reopening",
    async (_label, blobValue) => {
      const { db, table, uri, payload } = await openExternalBlobTable();

      const result = await table.add([{ id: 1n, payload: blobValue(uri) }], {
        allowExternalBlobOutsideBases: true,
      });
      expect(result.version).toBeGreaterThan(0);
      await expect(table.countRows()).resolves.toBe(1);

      table.close();
      const defaultReopened = await db.openTable("external_blobs");
      const defaultRows = await defaultReopened.query().withRowId().toArray();
      await expect(
        defaultReopened.fetchBlobs("payload", [
          defaultRows[0]._rowid as bigint,
        ]),
      ).rejects.toThrow("allow_external_blob_outside_bases");
      defaultReopened.close();

      const reopened = await db.openTable("external_blobs", undefined, {
        allowExternalBlobOutsideBases: true,
      });
      const rows = await reopened.query().withRowId().toArray();
      expect(rows).toHaveLength(1);
      expect(rows[0].payload.blob_uri).toBe(uri);
      const bytes = await reopened.fetchBlobs("payload", [
        rows[0]._rowid as bigint,
      ]);
      expect(bytes[0]).toEqual(payload);
    },
  );

  it("applies the external blob opt-in to Arrow table input", async () => {
    const { db, table, schema, uri, payload } = await openExternalBlobTable();
    const input = makeArrowTable([{ id: 1n, payload: uri }], { schema });

    const result = await table.add(input, {
      allowExternalBlobOutsideBases: true,
    });

    expect(result.version).toBeGreaterThan(0);
    const rows = await table.query().withRowId().toArray();
    expect(rows[0].payload.blob_uri).toBe(uri);
    await expect(
      table.fetchBlobs("payload", [rows[0]._rowid as bigint]),
    ).rejects.toThrow("allow_external_blob_outside_bases");

    const readable = await db.openTable("external_blobs", undefined, {
      allowExternalBlobOutsideBases: true,
    });
    const bytes = await readable.fetchBlobs("payload", [
      rows[0]._rowid as bigint,
    ]);
    expect(bytes[0]).toEqual(payload);
  });

  it("applies the external blob opt-in to one mergeInsert execution", async () => {
    const { db, table, uri, payload } = await openExternalBlobTable();
    await table.add([{ id: 1n, payload: Buffer.from("before") }]);
    const merge = table
      .mergeInsert("id")
      .whenMatchedUpdateAll()
      .whenNotMatchedInsertAll();
    const rows = [
      { id: 1n, payload: uri },
      { id: 2n, payload: uri },
    ];

    const version = await table.version();
    await expect(merge.execute(rows)).rejects.toThrow(
      "outside registered external bases",
    );
    await expect(
      merge.execute(rows, { allowExternalBlobOutsideBases: false }),
    ).rejects.toThrow("outside registered external bases");
    expect(await table.version()).toBe(version);

    const result = await merge.execute(rows, {
      allowExternalBlobOutsideBases: true,
    });
    expect(result.numUpdatedRows).toBe(1);
    expect(result.numInsertedRows).toBe(1);

    const readable = await db.openTable("external_blobs", undefined, {
      allowExternalBlobOutsideBases: true,
    });
    const results = await readable.query().withRowId().toArray();
    expect(
      await readable.fetchBlobs(
        "payload",
        results.map((r) => r._rowid as bigint),
      ),
    ).toEqual([payload, payload]);

    // Reusing the builder does not carry the opt-in over.
    await expect(merge.execute(rows)).rejects.toThrow(
      "outside registered external bases",
    );
  });

  it.each([0, 4])(
    "fetches the exact external range at position %s after reopening",
    async (position) => {
      const { db, uri, payload } = await openExternalBlobTable();
      const schema = new Schema([
        new Field("id", new Int64(), true),
        blob("payload"),
      ]);
      const rows: { id: bigint; payload: BlobInput }[] = [
        { id: 1n, payload: Buffer.from("inline") },
        { id: 2n, payload: { uri: new URL(uri), position, size: 6 } },
        { id: 3n, payload: uri },
        { id: 4n, payload: null },
      ];
      const table = await db.createTable("ranges", rows.slice(0, 1), {
        schema,
      });
      await table.add(rows.slice(1), { allowExternalBlobOutsideBases: true });
      table.close();
      const reopened = await db.openTable("ranges", undefined, {
        allowExternalBlobOutsideBases: true,
      });
      const results = await reopened.query().withRowId().toArray();
      results.sort((a, b) => Number(a.id - b.id));
      expect(results[1].payload.position).toBe(BigInt(position));
      expect(results[1].payload.size).toBe(6n);
      expect(
        await reopened.fetchBlobs(
          "payload",
          results.map((r) => r._rowid as bigint),
        ),
      ).toEqual([
        Buffer.from("inline"),
        payload.subarray(position, position + 6),
        payload,
        null,
      ]);
    },
  );

  it.each([0, 4])(
    "rejects ranges at position %s on reopened minimal tables without writing",
    async (position) => {
      const { db, uri, payload } = await openExternalBlobTable();
      const table = await db.createEmptyTable(
        "legacy_blobs",
        new Schema([new Field("id", new Int64(), true), legacyBlob("payload")]),
      );
      table.close();
      const reopened = await db.openTable("legacy_blobs", undefined, {
        allowExternalBlobOutsideBases: true,
      });
      await expect(
        reopened.add(
          [
            { id: 1n, payload: Buffer.from("inline") },
            { id: 2n, payload: { uri, position, size: 6 } },
          ],
          { allowExternalBlobOutsideBases: true },
        ),
      ).rejects.toThrow(/storage schema cannot store byte ranges/);
      expect(await reopened.countRows()).toBe(0);
      await reopened.add(
        [
          { id: 3n, payload: uri },
          { id: 4n, payload: Buffer.from("inline") },
        ],
        { allowExternalBlobOutsideBases: true },
      );
      const rows = await reopened.query().withRowId().toArray();
      rows.sort((a, b) => Number(a.id - b.id));
      expect(
        await reopened.fetchBlobs(
          "payload",
          rows.map((r) => r._rowid as bigint),
        ),
      ).toEqual([payload, Buffer.from("inline")]);
    },
  );

  it.each([{ position: 0 }, { size: 6 }, { position: 0, size: 0 }])(
    "rejects partial or empty ranges without writing: %p",
    async (range) => {
      const { db, uri } = await openExternalBlobTable();
      const table = await db.createEmptyTable(
        "invalid_ranges",
        new Schema([blob("payload")]),
      );
      await expect(
        table.add(
          [{ payload: Buffer.from("inline") }, { payload: { uri, ...range } }],
          { allowExternalBlobOutsideBases: true },
        ),
      ).rejects.toThrow(/both position and size|size must be positive/);
      expect(await table.countRows()).toBe(0);
    },
  );

  it("applies the external blob opt-in only to the current add", async () => {
    const { table, uri } = await openExternalBlobTable();

    await table.add([{ id: 1n, payload: uri }], {
      allowExternalBlobOutsideBases: true,
    });
    await expect(table.countRows()).resolves.toBe(1);

    await expect(table.add([{ id: 2n, payload: uri }])).rejects.toThrow(
      "allow_external_blob_outside_bases",
    );
    await expect(table.countRows()).resolves.toBe(1);
  });

  it("supports progress and overwrite with the external blob opt-in", async () => {
    const { db, table, uri, payload } = await openExternalBlobTable();
    await table.add([{ id: 1n, payload: Buffer.from("old") }]);

    let resolveFinal!: (progress: import("../lancedb").WriteProgress) => void;
    let rejectFinal!: (error: Error) => void;
    const finalProgress = new Promise<import("../lancedb").WriteProgress>(
      (resolve, reject) => {
        resolveFinal = resolve;
        rejectFinal = reject;
      },
    );
    const timeout = setTimeout(
      () => rejectFinal(new Error("timed out waiting for final progress")),
      5_000,
    );
    try {
      const result = await table.add([{ id: 2n, payload: uri }], {
        mode: "overwrite",
        allowExternalBlobOutsideBases: true,
        progress: (progress) => {
          if (progress.done) {
            resolveFinal(progress);
          }
        },
      });
      expect(result.version).toBeGreaterThan(0);
      const progress = await finalProgress;
      expect(progress.outputRows).toBe(1);
      expect(progress.totalRows).toBe(1);
    } finally {
      clearTimeout(timeout);
    }

    const readable = await db.openTable("external_blobs", undefined, {
      allowExternalBlobOutsideBases: true,
    });
    const rows = await readable.query().withRowId().toArray();
    expect(rows).toHaveLength(1);
    expect(rows[0].id).toBe(2n);
    const bytes = await readable.fetchBlobs("payload", [
      rows[0]._rowid as bigint,
    ]);
    expect(bytes[0]).toEqual(payload);
  });

  it("accepts ArrayBuffer, Blob, and File in createTable and add", async () => {
    const db = await connect(tmpDir.name);
    const schema = new Schema([
      new Field("id", new Int64(), true),
      blob("image"),
    ]);
    const rows: { id: bigint; image: BlobInput }[] = [
      { id: 1n, image: new TextEncoder().encode("array-buffer").buffer },
      { id: 2n, image: new Blob(["blob"]) },
      { id: 3n, image: { data: new File(["file"], "f.txt") } },
    ];
    const table = await db.createTable("widened", rows.slice(0, 2), {
      schema,
    });
    await table.add(rows.slice(2));

    const results = await table.query().select(["id"]).withRowId().toArray();
    results.sort((a, b) => Number(a.id - b.id));
    const bytes = await table.fetchBlobs(
      "image",
      results.map((row) => row._rowid as bigint),
    );
    expect(bytes.map((b) => b?.toString())).toEqual([
      "array-buffer",
      "blob",
      "file",
    ]);
  });

  it("accepts Blob values in mergeInsert", async () => {
    const db = await connect(tmpDir.name);
    const schema = new Schema([
      new Field("id", new Int64(), true),
      blob("image"),
    ]);
    const table = await db.createTable(
      "merge_blobs",
      [{ id: 1n, image: Buffer.from("old") }],
      { schema },
    );
    await table
      .mergeInsert("id")
      .whenMatchedUpdateAll()
      .whenNotMatchedInsertAll()
      .execute([
        { id: 1n, image: new Blob(["new"]) },
        { id: 2n, image: new Uint8Array([104, 105]).buffer },
      ]);
    const results = await table.query().select(["id"]).withRowId().toArray();
    results.sort((a, b) => Number(a.id - b.id));
    const bytes = await table.fetchBlobs(
      "image",
      results.map((row) => row._rowid as bigint),
    );
    expect(bytes.map((b) => b?.toString())).toEqual(["new", "hi"]);
  });

  it("fetchBlobRanges reads local ranges with order, duplicates, nulls and validation", async () => {
    const { table, rowIds } = await openBlobTable();
    const [alphaId, betaId, nullId] = rowIds;
    const requests = [
      { rowId: betaId, offset: 1n, length: 3n },
      { rowId: alphaId, offset: 0n, length: 2n },
      { rowId: nullId, offset: 0n, length: 1n },
      { rowId: alphaId, offset: 5n, length: 0n },
      { rowId: betaId, offset: 1n, length: 3n },
    ];
    expect(await table.fetchBlobRanges("image", requests)).toEqual([
      Buffer.from("eta"),
      Buffer.from("al"),
      null,
      Buffer.alloc(0),
      Buffer.from("eta"),
    ]);
    expect(await table.fetchBlobRanges("image", [])).toEqual([]);
    await expect(
      table.fetchBlobRanges("image", [
        { rowId: alphaId, offset: 4n, length: 2n },
      ]),
    ).rejects.toThrow();
    await expect(
      table.fetchBlobRanges("image", [
        { rowId: (1n << 63n) - 1n, offset: 0n, length: 1n },
      ]),
    ).rejects.toThrow();
    const controller = new AbortController();
    expect(
      await table.fetchBlobRanges("image", requests, {
        signal: controller.signal,
      }),
    ).toHaveLength(5);
    expect(getEventListeners(controller.signal, "abort")).toHaveLength(0);
  });

  it("discovers blob columns", async () => {
    const { table } = await openBlobTable();
    expect(await table.blobColumns()).toEqual(["image"]);
  });

  it("preserves order, duplicates, and nulls", async () => {
    const { table, rowIds } = await openBlobTable();
    const [alphaId, betaId, nullId] = rowIds;
    const bytes = await table.fetchBlobs("image", [
      betaId,
      alphaId,
      betaId,
      nullId,
    ]);
    expect(bytes.map((b) => (b == null ? null : b.toString()))).toEqual([
      "beta",
      "alpha",
      "beta",
      null,
    ]);
    const files = await table.fetchBlobFiles("image", [
      betaId,
      nullId,
      alphaId,
    ]);
    expect(files.map((f) => f == null)).toEqual([false, true, false]);
  });

  it("reads full blob contents", async () => {
    const { table, rowIds, alpha, beta } = await openBlobTable();
    const bytes = await table.fetchBlobs("image", rowIds);
    expect(bytes[0]!.equals(alpha)).toBe(true);
    expect(bytes[1]!.equals(beta)).toBe(true);
    const files = await table.fetchBlobFiles("image", rowIds);
    expect(files[0]!.size()).toBe(BigInt(alpha.length));
    expect(Buffer.from(await files[0]!.read()).toString()).toBe("alpha");
    expect(Buffer.from(await files[1]!.read()).toString()).toBe("beta");
  });

  it("rejects a whole blob read batch when one row ID was deleted", async () => {
    const { table, rowIds } = await openBlobTable();
    await table.delete("id = 2");

    await expect(table.fetchBlobs("image", rowIds)).rejects.toThrow(
      `first missing row ids: [${rowIds[1]}]`,
    );
    await expect(table.fetchBlobFiles("image", rowIds)).rejects.toThrow(
      `first missing row ids: [${rowIds[1]}]`,
    );
  });

  it("adds a LargeBinary Arrow column to a blob table", async () => {
    const db = await connect(tmpDir.name);
    const schema = new Schema([new Field("id", new Int64()), blob("image")]);
    const table = await db.createTable(
      "blobs",
      [{ id: 1n, image: Buffer.from("alpha") }],
      { schema },
    );
    const payload = Buffer.from("beta");
    const data = new arrow18.Table({
      id: arrow18.vectorFromArray([2n], new arrow18.Int64()),
      image: arrow18.vectorFromArray([payload], new arrow18.LargeBinary()),
    });
    await table.add(data);

    const rows = await table.query().withRowId().toArray();
    const rowId = rows.find((row) => row.id === 2n)!._rowid as bigint;
    const [actual] = await table.fetchBlobs("image", [rowId]);
    expect(actual).toEqual(payload);
  });

  it("reads a half-open range", async () => {
    const { table, rowIds } = await openBlobTable();
    const files = await table.fetchBlobFiles("image", rowIds);
    expect(Buffer.from(await files[0]!.readRange(0n, 2n)).toString()).toBe(
      "al",
    );
  });

  it("readRange does not move the cursor", async () => {
    const { table, rowIds, alpha } = await openBlobTable();
    const [handle] = await table.fetchBlobFiles("image", rowIds);
    expect((await handle!.readRange(1n, 3n)).toString()).toBe("lp");
    expect(await handle!.read()).toEqual(alpha);
    expect(await handle!.read()).toEqual(Buffer.alloc(0));
  });

  it("fails when readRange end is past the blob size", async () => {
    const { table, rowIds, alpha } = await openBlobTable();
    const files = await table.fetchBlobFiles("image", rowIds);
    await expect(
      files[0]!.readRange(0n, BigInt(alpha.length + 1)),
    ).rejects.toThrow(/exceeds blob size/);
  });

  it("reads at most maxBytes and advances the cursor", async () => {
    const { table, rowIds } = await openBlobTable();
    const [handle] = await table.fetchBlobFiles("image", rowIds);
    expect((await handle!.read(2n)).toString()).toBe("al");
    expect(await handle!.tell()).toBe(2n);
    expect((await handle!.read(2n)).toString()).toBe("ph");
    expect((await handle!.read(10n)).toString()).toBe("a");
    expect(await handle!.tell()).toBe(5n);
    expect(await handle!.read(1n)).toEqual(Buffer.alloc(0));
  });

  it("seeks the cursor", async () => {
    const { table, rowIds, alpha } = await openBlobTable();
    const [handle] = await table.fetchBlobFiles("image", rowIds);
    await handle!.seek(3n);
    expect(await handle!.tell()).toBe(3n);
    expect((await handle!.read()).toString()).toBe("ha");
    await handle!.seek(0n);
    expect(await handle!.read()).toEqual(alpha);
  });

  it("rejects a negative seek position", async () => {
    const { table, rowIds } = await openBlobTable();
    const [handle] = await table.fetchBlobFiles("image", rowIds);
    await expect(handle!.seek(-1n)).rejects.toThrow(/cannot be negative/);
  });

  it("readRanges returns one buffer per range in order", async () => {
    const { table, rowIds } = await openBlobTable();
    const [handle] = await table.fetchBlobFiles("image", rowIds);
    const buffers = await handle!.readRanges([
      { start: 3n, end: 5n },
      { start: 0n, end: 2n },
      { start: 3n, end: 5n },
    ]);
    expect(buffers.map((b) => b.toString())).toEqual(["ha", "al", "ha"]);
    expect(await handle!.tell()).toBe(0n);
  });

  it("fails when a readRanges end is past the blob size", async () => {
    const { table, rowIds, alpha } = await openBlobTable();
    const [handle] = await table.fetchBlobFiles("image", rowIds);
    await expect(
      handle!.readRanges([
        { start: 0n, end: 1n },
        { start: 0n, end: BigInt(alpha.length + 1) },
      ]),
    ).rejects.toThrow(/exceeds blob size/);
  });

  it("fails reads after close and closes once", async () => {
    const { table, rowIds } = await openBlobTable();
    const [handle] = await table.fetchBlobFiles("image", rowIds);
    expect(handle!.isClosed()).toBe(false);
    await handle!.close();
    expect(handle!.isClosed()).toBe(true);
    await expect(handle!.close()).resolves.toBeUndefined();
    await expect(handle!.read()).rejects.toThrow(/already closed/);
    await expect(handle!.read(1n)).rejects.toThrow(/already closed/);
    await expect(handle!.readRange(0n, 1n)).rejects.toThrow(/already closed/);
    await expect(handle!.readRanges([{ start: 0n, end: 1n }])).rejects.toThrow(
      /already closed/,
    );
    await expect(handle!.seek(0n)).rejects.toThrow(/already closed/);
    await expect(handle!.tell()).rejects.toThrow(/already closed/);
    expect(handle!.size()).toBe(5n);
  });

  it("rejects reads with an already aborted signal", async () => {
    const { table, rowIds, alpha } = await openBlobTable();
    const [handle] = await table.fetchBlobFiles("image", rowIds);
    const signal = AbortSignal.abort();
    const abortError = { name: "AbortError" };
    await expect(handle!.read(undefined, { signal })).rejects.toMatchObject(
      abortError,
    );
    await expect(handle!.read(2n, { signal })).rejects.toMatchObject(
      abortError,
    );
    await expect(handle!.readRange(0n, 1n, { signal })).rejects.toMatchObject(
      abortError,
    );
    await expect(
      handle!.readRanges([{ start: 0n, end: 1n }], { signal }),
    ).rejects.toMatchObject(abortError);
    await expect(
      table.fetchBlobs("image", rowIds, { signal }),
    ).rejects.toMatchObject(abortError);
    await expect(
      table.fetchBlobFiles("image", rowIds, { signal }),
    ).rejects.toMatchObject(abortError);
    expect(await handle!.read()).toEqual(alpha);
  });

  it("rejects with the abort reason", async () => {
    const { table, rowIds } = await openBlobTable();
    const [handle] = await table.fetchBlobFiles("image", rowIds);
    const reason = new Error("caller gave up");
    await expect(
      handle!.readRange(0n, 1n, { signal: AbortSignal.abort(reason) }),
    ).rejects.toBe(reason);
  });

  it("reads with a signal and removes its abort listener", async () => {
    const { table, rowIds, alpha, beta } = await openBlobTable();
    const controller = new AbortController();
    const { signal } = controller;
    const [handle] = await table.fetchBlobFiles("image", rowIds, { signal });
    expect((await handle!.readRange(0n, 2n, { signal })).toString()).toBe("al");
    expect(await table.fetchBlobs("image", rowIds, { signal })).toEqual([
      alpha,
      beta,
      null,
    ]);
    expect(getEventListeners(signal, "abort")).toHaveLength(0);
    controller.abort();
    expect(await handle!.read()).toEqual(alpha);
  });

  it("toArrow returns blob bytes with blobMode bytes", async () => {
    const { table, alpha, beta } = await openBlobTable();
    const result = await table.query().toArrow({ blobMode: "bytes" });
    const field = result.schema.fields.find((f) => f.name === "image")!;
    expect(arrow.DataType.isLargeBinary(field.type)).toBe(true);
    expect(isBlobField(field)).toBe(false);
    expect(result.schema.fields.map((f) => f.name)).toEqual(["id", "image"]);
    const byId = new Map(
      result.toArray().map((row) => [Number(row.id), row.image]),
    );
    expect(Buffer.from(byId.get(1)!)).toEqual(alpha);
    expect(Buffer.from(byId.get(2)!)).toEqual(beta);
    expect(byId.get(3)).toBeNull();
  });

  it("toArray returns blob bytes and keeps _rowid only when asked", async () => {
    const { table, rowIds, alpha } = await openBlobTable();
    const [plain] = await table
      .query()
      .where("id = 1")
      .select(["id", "image"])
      .toArray({ blobMode: "bytes" });
    expect(Object.keys(plain)).toEqual(["id", "image"]);
    expect(Buffer.from(plain.image)).toEqual(alpha);

    const [withRowId] = await table
      .query()
      .where("id = 1")
      .withRowId()
      .toArray({ blobMode: "bytes" });
    expect(withRowId._rowid).toBe(rowIds[0]);
    expect(Buffer.from(withRowId.image)).toEqual(alpha);
  });

  it("preserves explicitly selected _rowid in blobMode bytes", async () => {
    const { table, rowIds, alpha } = await openBlobTable();
    for (const selection of [
      ["_rowid", "image"],
      { _rowid: "_rowid", image: "image" },
      { _rowid: "`_rowid`", image: "image" },
      { _rowid: col("_rowid"), image: "image" },
    ]) {
      const [row] = await table
        .query()
        .where("id = 1")
        .select(selection)
        .toArray({ blobMode: "bytes" });
      expect(Object.keys(row)).toEqual(["_rowid", "image"]);
      expect(row._rowid).toBe(rowIds[0]);
      expect(Buffer.from(row.image)).toEqual(alpha);
    }

    const [taken] = await table
      .takeRowIds([rowIds[0]])
      .select(["_rowid", "image"])
      .toArray({ blobMode: "bytes" });
    expect(Object.keys(taken)).toEqual(["_rowid", "image"]);
    expect(taken._rowid).toBe(rowIds[0]);
    expect(Buffer.from(taken.image)).toEqual(alpha);
  });

  it("fills a renamed blob column with bytes", async () => {
    const { table, beta } = await openBlobTable();
    const [row] = await table
      .query()
      .where("id = 2")
      .select(
        new Map([
          ["key", "id"],
          ["picture", "image"],
        ]),
      )
      .toArray({ blobMode: "bytes" });
    expect(Number(row.key)).toBe(2);
    expect(Buffer.from(row.picture)).toEqual(beta);
  });

  it("returns blob bytes from a take query", async () => {
    const { table, rowIds, alpha, beta } = await openBlobTable();
    const rows = await table
      .takeRowIds([rowIds[1], rowIds[0]])
      .toArray({ blobMode: "bytes" });
    const byId = new Map(rows.map((row) => [Number(row.id), row]));
    expect(Buffer.from(byId.get(1)!.image)).toEqual(alpha);
    expect(Buffer.from(byId.get(2)!.image)).toEqual(beta);
    expect(Object.keys(rows[0])).not.toContain("_rowid");
  });

  it("does not change later executions of the same query", async () => {
    const { table } = await openBlobTable();
    const query = table.query().where("id = 1");
    await query.toArray({ blobMode: "bytes" });
    const [row] = await query.toArray();
    expect(Object.keys(row)).not.toContain("_rowid");
    expect(Number(row.image.size)).toBe(5);
  });

  it("skips row ids when no blob column is selected", async () => {
    const { table } = await openBlobTable();
    const result = await table
      .query()
      .select(["id"])
      .toArrow({ blobMode: "bytes" });
    expect(result.schema.fields.map((f) => f.name)).toEqual(["id"]);
    expect(result.numRows).toBe(3);
  });

  it("returns an empty bytes column for an empty result", async () => {
    const { table } = await openBlobTable();
    const result = await table
      .query()
      .where("id > 100")
      .toArrow({ blobMode: "bytes" });
    expect(result.numRows).toBe(0);
    expect(result.schema.fields.map((f) => f.name)).toEqual(["id", "image"]);
    const field = result.schema.fields.find((f) => f.name === "image")!;
    expect(arrow.DataType.isLargeBinary(field.type)).toBe(true);
    expect(isBlobField(field)).toBe(false);
  });

  it("keeps the descriptor schema for an empty result", async () => {
    const { table } = await openBlobTable();
    const result = await table.query().where("id > 100").toArrow();
    expect(result.numRows).toBe(0);
    expect(result.schema.fields.map((f) => f.name)).toEqual(["id", "image"]);
    const field = result.schema.fields.find((f) => f.name === "image")!;
    expect(arrow.DataType.isStruct(field.type)).toBe(true);
  });

  it("rejects an unknown blobMode", async () => {
    const { table } = await openBlobTable();
    await expect(
      table.query().toArray({ blobMode: "lazy" as BlobMode }),
    ).rejects.toThrow(/blobMode must be/);
  });

  it.each([false, true])(
    "keeps a joined row and blob on the starting snapshot across an update (nested: %s)",
    async (nested) => {
      const { table, native, update } = await openVersionedBlobTable(nested);
      const querySnapshot = native.querySnapshot.bind(native);
      const snapshotSpy = jest
        .spyOn(native, "querySnapshot")
        .mockImplementationOnce(async () => {
          const snapshot = await querySnapshot();
          await update(2n, "new");
          return snapshot;
        });
      try {
        const query = table.query();
        const [before] = await query.toArray({ blobMode: "bytes" });
        expect(before.generation).toBe(1n);
        expect(
          Buffer.from(nested ? before.info.image : before.image).toString(),
        ).toBe("old");

        const [after] = await query.toArray({ blobMode: "bytes" });
        expect(after.generation).toBe(2n);
        expect(
          Buffer.from(nested ? after.info.image : after.image).toString(),
        ).toBe("new");
      } finally {
        snapshotSpy.mockRestore();
      }
    },
  );

  it("rejects fetchBlobs on a non-blob column", async () => {
    const { table, rowIds } = await openBlobTable();
    await expect(table.fetchBlobs("id", rowIds)).rejects.toThrow(/blob/i);
  });

  it("discovers and fetches nested blob columns", async () => {
    const db = await connect(tmpDir.name);
    const schema = new Schema([
      new Field("id", new Int64(), true),
      new Field("info", new Struct([blob("image")]), true),
    ]);
    const payload = Buffer.from("nested");
    const table = await db.createTable(
      "nested_blobs",
      [{ id: 1n, info: { image: payload } }],
      { schema },
    );
    expect(await table.blobColumns()).toEqual(["info.image"]);
    const rows = await table.query().withRowId().toArray();
    const bytes = await table.fetchBlobs("info.image", [
      rows[0]._rowid as bigint,
    ]);
    expect(bytes[0]!.equals(payload)).toBe(true);
  });

  it("returns bytes for blobs nested in structs", async () => {
    const { table, alpha, empty } = await openNestedBlobTable();
    const rows = await table.query().toArray({ blobMode: "bytes" });
    const byId = new Map(rows.map((row) => [Number(row.id), row]));
    expect(Buffer.from(byId.get(1)!.info.image)).toEqual(alpha);
    expect(byId.get(1)!.info.caption).toBe("one");
    expect(byId.get(2)!.info.image).toBeNull();
    expect(byId.get(2)!.info.caption).toBe("two");
    expect(byId.get(3)!.info).toBeNull();
    expect(Buffer.from(byId.get(4)!.info.image)).toEqual(empty);
  });

  it("lines up nested rows and bytes across single-row batches", async () => {
    const { table, alpha, empty } = await openNestedBlobTable();
    const result = await table
      .query()
      .toArrow({ blobMode: "bytes", maxBatchLength: 1 });
    expect(result.batches.length).toBe(4);
    const byId = new Map(result.toArray().map((row) => [Number(row.id), row]));
    expect(Buffer.from(byId.get(1)!.info.image)).toEqual(alpha);
    expect(byId.get(1)!.info.caption).toBe("one");
    expect(byId.get(2)!.info.image).toBeNull();
    expect(byId.get(2)!.info.caption).toBe("two");
    expect(byId.get(3)!.info).toBeNull();
    expect(Buffer.from(byId.get(4)!.info.image)).toEqual(empty);
  });

  it("handles struct fields named like Object prototypes", async () => {
    const db = await connect(tmpDir.name);
    const schema = new Schema([
      new Field("id", new Int64(), true),
      new Field(
        "info",
        new Struct([
          new Field("constructor", new Struct([blob("image")]), true),
        ]),
        true,
      ),
    ]);
    const payload = Buffer.from("proto");
    const table = await db.createTable(
      "prototype_named_blobs",
      [{ id: 1n, info: { constructor: { image: payload } } }],
      { schema },
    );
    expect(await table.blobColumns()).toEqual(["info.constructor.image"]);
    const [row] = await table.query().toArray({ blobMode: "bytes" });
    // Arrow's StructRow shadows the `constructor` property, so read the
    // field through the JSON form instead of property access.
    const info = JSON.parse(JSON.stringify(row.info));
    expect(Buffer.from(Object.values<number>(info.constructor.image))).toEqual(
      payload,
    );
    const copied = await db.createTable("proto_blobs_copy", [row], { schema });
    const [copiedRow] = await copied.query().toArray({ blobMode: "bytes" });
    const copiedInfo = JSON.parse(JSON.stringify(copiedRow.info));
    expect(
      Buffer.from(Object.values<number>(copiedInfo.constructor.image)),
    ).toEqual(payload);
  });

  it("returns nested blob bytes for a struct selection", async () => {
    const { table, alpha } = await openNestedBlobTable();
    const [row] = await table
      .query()
      .where("id = 1")
      .select(["info"])
      .toArray({ blobMode: "bytes" });
    expect(Object.keys(row)).toEqual(["info"]);
    expect(Buffer.from(row.info.image)).toEqual(alpha);
    expect(row.info.caption).toBe("one");
  });

  it("returns nested blob bytes through aliases", async () => {
    const { table, alpha } = await openNestedBlobTable();
    const [row] = await table
      .query()
      .where("id = 1")
      .select(
        new Map([
          ["picture", "info.image"],
          ["details", "info"],
        ]),
      )
      .toArray({ blobMode: "bytes" });
    expect(Buffer.from(row.picture)).toEqual(alpha);
    expect(Buffer.from(row.details.image)).toEqual(alpha);
    expect(row.details.caption).toBe("one");
  });

  it("returns a nested bytes schema for an empty result", async () => {
    const { table } = await openNestedBlobTable();
    const result = await table
      .query()
      .where("id > 100")
      .toArrow({ blobMode: "bytes" });
    expect(result.numRows).toBe(0);
    const field = result.schema.fields.find((f) => f.name === "info")!;
    expect(arrow.DataType.isStruct(field.type)).toBe(true);
    const image = (field.type as Struct).children.find(
      (f) => f.name === "image",
    )!;
    expect(arrow.DataType.isLargeBinary(image.type)).toBe(true);
    expect(isBlobField(image)).toBe(false);
  });

  it("creates list blobs without advertising unfetchable elements", async () => {
    const db = await connect(tmpDir.name);
    const schema = new Schema([
      new Field("id", new Int64(), true),
      new Field("images", new List(blob("image")), true),
    ]);
    const alpha = Buffer.from("alpha");
    const beta = Buffer.from("beta");
    const gamma = Buffer.from("gamma");
    const table = await db.createTable(
      "list_blobs",
      [{ id: 1n, images: [alpha, beta] }],
      { schema },
    );
    await table.add([
      { id: 2n, images: null },
      { id: 3n, images: [gamma, null] },
      { id: 4n, images: [] },
    ]);
    expect(await table.blobColumns()).toEqual([]);
    const [first] = await table.query().withRowId().toArray();
    for (const column of ["images", "images.image"]) {
      await expect(
        table.fetchBlobs(column, [first._rowid as bigint]),
      ).rejects.toThrow(/blobs inside lists cannot be fetched/);
      await expect(
        table.fetchBlobFiles(column, [first._rowid as bigint]),
      ).rejects.toThrow(/blobs inside lists cannot be fetched/);
    }
    const rows = await table.query().toArray();
    const byId = new Map(rows.map((row) => [Number(row.id), row]));
    expect(descriptorSizes(byId.get(1)!.images)).toEqual([
      alpha.length,
      beta.length,
    ]);
    expect(byId.get(2)!.images).toBeNull();
    expect(descriptorSizes(byId.get(3)!.images)).toEqual([gamma.length, null]);
    expect(Array.from(byId.get(4)!.images as Iterable<unknown>)).toHaveLength(
      0,
    );
  });

  it("creates and adds list struct blob columns", async () => {
    const db = await connect(tmpDir.name);
    const schema = new Schema([
      new Field("id", new Int64(), true),
      new Field(
        "items",
        new List(
          new Field(
            "item",
            new Struct([new Field("name", new Utf8(), true), blob("image")]),
            true,
          ),
        ),
        true,
      ),
    ]);
    const alpha = Buffer.from("nested-alpha");
    const beta = Buffer.from("nested-beta");
    const table = await db.createTable(
      "list_struct_blobs",
      [{ id: 1n, items: [{ name: "one", image: alpha }] }],
      { schema },
    );
    await table.add([
      {
        id: 2n,
        items: [
          { name: "two", image: beta },
          { name: "three", image: null },
        ],
      },
    ]);
    expect(await table.blobColumns()).toEqual([]);
    const rows = await table.query().toArray();
    const byId = new Map(rows.map((row) => [Number(row.id), row]));
    expect(
      descriptorSizes(
        Array.from(byId.get(1)!.items as Iterable<{ image: unknown }>).map(
          (item) => item.image,
        ),
      ),
    ).toEqual([alpha.length]);
    expect(
      descriptorSizes(
        Array.from(byId.get(2)!.items as Iterable<{ image: unknown }>).map(
          (item) => item.image,
        ),
      ),
    ).toEqual([beta.length, null]);
  });

  it("stores null for structs left out of lists with blobs", async () => {
    const db = await connect(tmpDir.name);
    const meta = new Field(
      "meta",
      new Struct([
        new Field("score", new Int32(), false),
        new Field("price", new Float64(), false),
        new Field("note", new Utf8(), false),
        new Field("ok", new arrow.Bool(), false),
        new Field("tag", new Utf8(), true),
      ]),
      true,
    );
    const blobList = (name: string, ...more: Field[]) =>
      new Field(
        name,
        new List(
          new Field("item", new Struct([blob("image"), meta, ...more]), true),
        ),
        true,
      );
    const schema = new Schema([
      new Field("id", new Int32(), true),
      blobList("items", blobList("parts")),
    ]);
    const image = Buffer.from("alpha");
    const set = { score: 7, price: 1.5, note: "n", ok: true };
    const otherRealmMap = runInNewContext("new Map()") as Map<string, unknown>;
    otherRealmMap.set("image", image);
    const table = await db.createTable(
      "list_blobs_left_out",
      [
        {
          id: 1,
          items: [
            { image, meta: set, parts: [{ image, meta: set }, { image }] },
            { image },
            { image, meta: undefined },
            [image],
            new Map([["image", image]]),
            otherRealmMap,
            undefined,
          ],
        },
      ],
      { schema },
    );
    await table.add([{ id: 2, items: [{ image }] }]);

    type Item = { meta: object | null; parts?: Iterable<Item> | null };
    const metas = (items: Iterable<Item | null>) =>
      Array.from(items, (item) =>
        item === null ? "null item" : item.meta && { ...item.meta },
      );
    const rows = (await table.query().toArray()).sort((a, b) => a.id - b.id);
    const stored = { ...set, tag: null };
    expect(metas(rows[0].items)).toEqual([
      stored,
      null,
      null,
      null,
      null,
      null,
      "null item",
    ]);
    expect(metas(rows[0].items.get(0).parts)).toEqual([stored, null]);
    expect(metas(rows[1].items)).toEqual([null]);

    // A struct that is set still has to set its non-nullable fields.
    await expect(
      table.add([{ id: 3, items: [{ image, meta: { score: 7 } }] }]),
    ).rejects.toThrow(/unmasked nulls for non-nullable/);
  });

  (hostArrowSupportsViewTypes ? it : it.skip)(
    "stores blob fields inside LargeList columns including Web Blob inputs",
    async () => {
      const db = await connect(tmpDir.name);
      const alpha = Buffer.from("large-list-alpha");
      const beta = Buffer.from("large-list-beta-bytes");
      // This test only runs on Arrow 21+, where `blob()` returns a compatible Field.
      const blobField = (name: string) =>
        blob(name) as unknown as InstanceType<typeof latestArrow.Field>;
      const schema = new latestArrow.Schema([
        new latestArrow.Field("id", new latestArrow.Int64(), true),
        new latestArrow.Field(
          "blobs",
          new latestArrow.LargeList(blobField("item")),
          true,
        ),
        new latestArrow.Field(
          "items",
          new latestArrow.LargeList(
            new latestArrow.Field(
              "item",
              new latestArrow.Struct([blobField("image")]),
              true,
            ),
          ),
          true,
        ),
      ]);
      const table = await db.createTable(
        "large_list_blobs",
        [
          {
            id: 1n,
            blobs: [alpha, new Blob([beta])],
            items: [{ image: alpha }],
          },
          {
            id: 2n,
            blobs: null,
            items: [{ image: new Blob([beta]) }, { image: null }],
          },
        ],
        { schema },
      );

      const rows = await table.query().toArray();
      const byId = new Map(rows.map((row) => [Number(row.id), row]));
      expect(
        descriptorSizes(Array.from(byId.get(1)!.blobs as Iterable<unknown>)),
      ).toEqual([alpha.length, beta.length]);
      expect(byId.get(2)!.blobs).toBeNull();
      expect(
        descriptorSizes(
          Array.from(byId.get(1)!.items as Iterable<{ image: unknown }>).map(
            (item) => item.image,
          ),
        ),
      ).toEqual([alpha.length]);
      expect(
        descriptorSizes(
          Array.from(byId.get(2)!.items as Iterable<{ image: unknown }>).map(
            (item) => item.image,
          ),
        ),
      ).toEqual([beta.length, null]);

      // Positional-array structs inside LargeList<Struct<name, image: blob>>
      // must preserve both ordinary fields and Blob payloads across reopen.
      const positionalSchema = new latestArrow.Schema([
        new latestArrow.Field("id", new latestArrow.Int64(), true),
        new latestArrow.Field(
          "items",
          new latestArrow.LargeList(
            new latestArrow.Field(
              "item",
              new latestArrow.Struct([
                new latestArrow.Field("name", new latestArrow.Utf8(), true),
                blobField("image"),
              ]),
              true,
            ),
          ),
          true,
        ),
      ]);
      await db.createTable(
        "large_list_positional_struct_blobs",
        [
          {
            id: 1n,
            items: [
              ["one", { data: alpha }],
              ["two", new Blob([beta])],
            ],
          },
        ],
        { schema: positionalSchema },
      );
      const reopened = await db.openTable("large_list_positional_struct_blobs");
      const reopenedRows = await reopened.query().toArray();
      const reopenedItems = Array.from(
        reopenedRows[0].items as Iterable<{ name: string; image: unknown }>,
      );
      expect(reopenedItems.map((item) => item.name)).toEqual(["one", "two"]);
      expect(descriptorSizes(reopenedItems.map((item) => item.image))).toEqual([
        alpha.length,
        beta.length,
      ]);

      // Struct fields named `__proto__` must survive normalization in both
      // Map and positional-array inputs (including after table reopen).
      const protoSchema = new latestArrow.Schema([
        new latestArrow.Field("id", new latestArrow.Int64(), true),
        new latestArrow.Field(
          "items",
          new latestArrow.LargeList(
            new latestArrow.Field(
              "item",
              new latestArrow.Struct([
                new latestArrow.Field(
                  "__proto__",
                  new latestArrow.Utf8(),
                  true,
                ),
                blobField("image"),
              ]),
              true,
            ),
          ),
          true,
        ),
      ]);
      await db.createTable(
        "large_list_proto_struct_blobs",
        [
          {
            id: 1n,
            items: [
              new Map<string, unknown>([
                ["__proto__", "from-map"],
                ["image", { data: alpha }],
              ]),
              ["from-array", new Blob([beta])],
            ],
          },
        ],
        { schema: protoSchema },
      );
      const reopenedProto = await db.openTable("large_list_proto_struct_blobs");
      const protoArrow = await reopenedProto.query().toArrow();
      const protoList = protoArrow.getChild("items")!.get(0)!;
      expect(protoList.getChildAt(0)!.toArray()).toEqual([
        "from-map",
        "from-array",
      ]);
      expect(descriptorSizes(Array.from(protoList.getChildAt(1)!))).toEqual([
        alpha.length,
        beta.length,
      ]);

      // Non-enumerable sibling fields on plain objects must survive when a
      // nested Map/array struct triggers copy-on-write normalization.
      const nestedListSchema = new latestArrow.Schema([
        new latestArrow.Field("id", new latestArrow.Int64(), true),
        new latestArrow.Field(
          "items",
          new latestArrow.List(
            new latestArrow.Field(
              "item",
              new latestArrow.Struct([
                new latestArrow.Field("name", new latestArrow.Utf8(), true),
                new latestArrow.Field(
                  "nested",
                  new latestArrow.Struct([blobField("image")]),
                  true,
                ),
              ]),
              true,
            ),
          ),
          true,
        ),
      ]);
      const nonEnumItemWithBytes: Record<string, unknown> = {
        nested: new Map<string, unknown>([["image", { data: alpha }]]),
      };
      Object.defineProperty(nonEnumItemWithBytes, "name", {
        value: "kept-bytes",
        enumerable: false,
      });
      const nonEnumItemWithNull: Record<string, unknown> = {
        nested: new Map<string, unknown>([["image", null]]),
      };
      Object.defineProperty(nonEnumItemWithNull, "name", {
        value: "kept-null",
        enumerable: false,
      });
      await db.createTable(
        "list_non_enumerable_nested_blob",
        [{ id: 1n, items: [nonEnumItemWithBytes, nonEnumItemWithNull] }],
        { schema: nestedListSchema },
      );
      const reopenedNonEnum = await db.openTable(
        "list_non_enumerable_nested_blob",
      );
      const nonEnumArrow = await reopenedNonEnum.query().toArrow();
      const nonEnumList = nonEnumArrow.getChild("items")!.get(0)!;
      expect(nonEnumList.getChildAt(0)!.toArray()).toEqual([
        "kept-bytes",
        "kept-null",
      ]);
      expect(
        descriptorSizes(Array.from(nonEnumList.getChildAt(1)!.getChildAt(0)!)),
      ).toEqual([alpha.length, null]);
    },
  );

  it("rejects blob fields inside a fixed-size list", async () => {
    const db = await connect(tmpDir.name);
    const schema = new Schema([
      new Field("id", new Int64(), true),
      new Field("frames", new FixedSizeList(2, blob("frame")), true),
    ]);
    await expect(
      db.createTable(
        "fsl_blobs",
        [{ id: 1n, frames: [Buffer.from("a"), Buffer.from("b")] }],
        { schema },
      ),
    ).rejects.toThrow(
      "Blob fields inside FixedSizeList are not supported. Use List instead.",
    );
  });

  it("rejects blob fields inside a nested fixed-size list", async () => {
    const db = await connect(tmpDir.name);
    const schema = new Schema([
      new Field("id", new Int64(), true),
      new Field(
        "clip",
        new Struct([
          new Field("frames", new FixedSizeList(2, blob("frame")), true),
        ]),
        true,
      ),
    ]);
    await expect(
      db.createTable(
        "nested_fsl_blobs",
        [
          {
            id: 1n,
            clip: { frames: [Buffer.from("a"), Buffer.from("b")] },
          },
        ],
        { schema },
      ),
    ).rejects.toThrow(
      "Blob fields inside FixedSizeList are not supported. Use List instead.",
    );
  });

  it("rejects an Arrow table with blob fields inside a fixed-size list", async () => {
    const db = await connect(tmpDir.name);
    const schema = new Schema([
      new Field("id", new Int64(), true),
      new Field("frames", new FixedSizeList(2, blob("frame")), true),
    ]);
    await expect(
      db.createTable("fsl_blobs_ipc", new ArrowTable(schema)),
    ).rejects.toThrow(
      "Blob fields inside FixedSizeList are not supported. Use List instead.",
    );
  });

  function descriptorSizes(values: unknown): (number | null)[] {
    return Array.from(
      values as Iterable<{ size?: bigint | number } | null>,
    ).map((value) => (value == null ? null : Number(value.size)));
  }

  async function openVersionedBlobTable(nested = false) {
    const db = await connect(tmpDir.name, {
      storageOptions: { newTableEnableStableRowIds: "true" },
    });
    const schema = new Schema([
      new Field("id", new Int64(), false),
      new Field("generation", new Int64(), true),
      nested
        ? new Field("info", new Struct([blob("image")]), true)
        : blob("image"),
    ]);
    const table = await db.createTable(
      "versions",
      [
        {
          id: 1n,
          generation: 1n,
          ...(nested
            ? { info: { image: Buffer.from("old") } }
            : { image: Buffer.from("old") }),
        },
      ],
      { schema },
    );
    const native = (table as unknown as { inner: NativeTable }).inner;
    const update = async (generation: bigint, image: string) => {
      await table
        .mergeInsert("id")
        .whenMatchedUpdateAll()
        .execute([
          {
            id: 1n,
            generation,
            ...(nested
              ? { info: { image: Buffer.from(image) } }
              : { image: Buffer.from(image) }),
          },
        ]);
    };
    return { table, native, update };
  }

  async function openBlobTable() {
    const db = await connect(tmpDir.name);
    const schema = new Schema([
      new Field("id", new Int64(), true),
      blob("image"),
    ]);
    const alpha = Buffer.from("alpha");
    const beta = Buffer.from("beta");
    const table = await db.createTable(
      "blobs",
      [
        { id: 1n, image: alpha },
        { id: 2n, image: beta },
        { id: 3n, image: null },
      ],
      { schema },
    );
    const rows = await table.query().withRowId().toArray();
    const rowIdById = new Map(
      rows.map((r) => [Number(r.id), r._rowid as bigint]),
    );
    const rowIds = [1, 2, 3].map((id) => rowIdById.get(id)!);
    return { table, rowIds, alpha, beta };
  }

  async function openNestedBlobTable() {
    const db = await connect(tmpDir.name);
    const schema = new Schema([
      new Field("id", new Int64(), true),
      new Field(
        "info",
        new Struct([blob("image"), new Field("caption", new Utf8(), true)]),
        true,
      ),
    ]);
    const alpha = Buffer.from("alpha");
    const empty = Buffer.alloc(0);
    const table = await db.createTable(
      "nested_blobs",
      [{ id: 1n, info: { image: alpha, caption: "one" } }],
      { schema },
    );
    await table.add([
      { id: 2n, info: { image: null, caption: "two" } },
      { id: 3n, info: null },
      { id: 4n, info: { image: empty, caption: "four" } },
    ]);
    return { table, alpha, empty };
  }

  async function openExternalBlobTable() {
    const db = await connect(path.join(tmpDir.name, "db"));
    const payload = Buffer.from("external-payload");
    const payloadPath = path.join(tmpDir.name, "payload.bin");
    fs.writeFileSync(payloadPath, payload);
    const uri = pathToFileURL(payloadPath).href;
    const schema = new Schema([
      new Field("id", new Int64(), true),
      blob("payload"),
    ]);
    const table = await db.createEmptyTable("external_blobs", schema);
    return { db, table, schema, uri, payload };
  }
});

describe("when dealing with tags", () => {
  let tmpDir: tmp.DirResult;
  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => {
    tmpDir.removeCallback();
  });

  it("can manage tags", async () => {
    const conn = await connect(tmpDir.name, {
      readConsistencyInterval: 0,
    });

    const table = await conn.createTable("my_table", [
      { id: 1n, vector: [0.1, 0.2] },
    ]);
    expect(await table.version()).toBe(1);

    await table.add([{ id: 2n, vector: [0.3, 0.4] }]);
    expect(await table.version()).toBe(2);

    const tagsManager = await table.tags();

    const initialTags = await tagsManager.list();
    expect(Object.keys(initialTags).length).toBe(0);

    const tag1 = "tag1";
    await tagsManager.create(tag1, 1);
    expect(await tagsManager.getVersion(tag1)).toBe(1);

    const tagsAfterFirst = await tagsManager.list();
    expect(Object.keys(tagsAfterFirst).length).toBe(1);
    expect(tagsAfterFirst).toHaveProperty(tag1);
    expect(tagsAfterFirst[tag1].version).toBe(1);

    await tagsManager.create("tag2", 2);
    expect(await tagsManager.getVersion("tag2")).toBe(2);

    const tagsAfterSecond = await tagsManager.list();
    expect(Object.keys(tagsAfterSecond).length).toBe(2);
    expect(tagsAfterSecond).toHaveProperty(tag1);
    expect(tagsAfterSecond[tag1].version).toBe(1);
    expect(tagsAfterSecond).toHaveProperty("tag2");
    expect(tagsAfterSecond["tag2"].version).toBe(2);

    await table.add([{ id: 3n, vector: [0.5, 0.6] }]);
    await tagsManager.update(tag1, 3);
    expect(await tagsManager.getVersion(tag1)).toBe(3);

    await tagsManager.delete("tag2");
    const tagsAfterDelete = await tagsManager.list();
    expect(Object.keys(tagsAfterDelete).length).toBe(1);
    expect(tagsAfterDelete).toHaveProperty(tag1);
    expect(tagsAfterDelete[tag1].version).toBe(3);

    await table.add([{ id: 4n, vector: [0.7, 0.8] }]);
    expect(await table.version()).toBe(4);

    await table.checkout(tag1);
    expect(await table.version()).toBe(3);

    await table.checkoutLatest();
    expect(await table.version()).toBe(4);
  });

  it("can checkout and restore tags", async () => {
    const conn = await connect(tmpDir.name, {
      readConsistencyInterval: 0,
    });

    const table = await conn.createTable("my_table", [
      { id: 1n, vector: [0.1, 0.2] },
    ]);
    expect(await table.version()).toBe(1);
    expect(await table.countRows()).toBe(1);
    const tagsManager = await table.tags();
    const tag1 = "tag1";
    await tagsManager.create(tag1, 1);
    await table.add([{ id: 2n, vector: [0.3, 0.4] }]);
    const tag2 = "tag2";
    await tagsManager.create(tag2, 2);
    expect(await table.version()).toBe(2);
    await table.checkout(tag1);
    expect(await table.version()).toBe(1);
    await table.restore();
    expect(await table.version()).toBe(3);
    expect(await table.countRows()).toBe(1);
    await table.add([{ id: 3n, vector: [0.5, 0.6] }]);
    expect(await table.countRows()).toBe(2);
  });

  it("defaults create version to the handle's visible version", async () => {
    const conn = await connect(tmpDir.name, {
      readConsistencyInterval: 0,
    });
    const table = await conn.createTable("my_table", [{ id: 1 }]);
    await table.add([{ id: 2 }]);
    const tags = await table.tags();

    await tags.create("live");
    expect(await tags.getVersion("live")).toBe(2);

    await table.checkout(1);
    await tags.create("pinned");
    expect(await tags.getVersion("pinned")).toBe(1);

    // An explicit version is independent of the version this handle shows.
    await tags.create("explicit", 2);
    expect(await tags.getVersion("explicit")).toBe(2);

    // A tag checkout is still a visible version, not "latest".
    await table.checkoutLatest();
    await table.add([{ id: 3 }]);
    expect(await table.version()).toBe(3);
    await table.checkout("live");
    await tags.create("tag-checkout");
    expect(await tags.getVersion("tag-checkout")).toBe(2);
  });

  it("returns serializable TagContents instances from list()", async () => {
    const conn = await connect(tmpDir.name, {
      readConsistencyInterval: 0,
    });
    const table = await conn.createTable("my_table", [
      { id: 1n, vector: [0.1, 0.2] },
    ]);
    const tagsManager = await table.tags();
    await tagsManager.create("tag1", 1);

    const list = await tagsManager.list();
    const tag1 = list["tag1"];

    // The runtime class export and instance identity are preserved.
    expect(tag1).toBeInstanceOf(TagContents);

    // version and manifestSize are own enumerable properties, so spread
    // and JSON serialization see them.
    expect(Object.keys(tag1)).toEqual(
      expect.arrayContaining(["version", "manifestSize"]),
    );
    expect({ ...tag1 }.version).toBe(1);

    const serialized = JSON.parse(JSON.stringify(list));
    expect(serialized["tag1"].version).toBe(1);
    expect(serialized["tag1"].manifestSize).toBeGreaterThan(0);
  });

  it("rejects non-integer tag versions", async () => {
    const conn = await connect(tmpDir.name, {
      readConsistencyInterval: 0,
    });
    const table = await conn.createTable("my_table", [
      { id: 1n, vector: [0.1, 0.2] },
    ]);
    const tagsManager = await table.tags();
    // Fractional versions would be silently truncated at the N-API boundary
    // and negative ones would wrap; they must be rejected instead.
    await expect(tagsManager.create("bad", 1.5)).rejects.toThrow(
      "version must be a non-negative integer",
    );
    await expect(tagsManager.create("bad", -1)).rejects.toThrow(
      "version must be a non-negative integer",
    );
    await expect(tagsManager.update("bad", 2.9)).rejects.toThrow(
      "version must be a non-negative integer",
    );
  });

  it("keeps create without a version tagging the visible version", async () => {
    const conn = await connect(tmpDir.name, {
      readConsistencyInterval: 0,
    });
    const table = await conn.createTable("my_table", [{ id: 1 }]);
    const tagsManager = await table.tags();

    await tagsManager.create("omitted");
    expect(await tagsManager.getVersion("omitted")).toBe(1);
    await tagsManager.create("nullable", null);
    expect(await tagsManager.getVersion("nullable")).toBe(1);
  });

  it("handles concurrent tag operations on distinct tags", async () => {
    const conn = await connect(tmpDir.name, {
      readConsistencyInterval: 0,
    });
    const table = await conn.createTable("my_table", [{ id: 1 }]);
    await table.add([{ id: 2 }]);
    await table.add([{ id: 3 }]);
    const tagsManager = await table.tags();
    await tagsManager.create("base", 1);

    // Run mutating calls (explicit and omitted version) concurrently with
    // readers on the same native Tags handle.
    const [, , duringCreate, baseVersion] = await Promise.all([
      tagsManager.create("v1", 2),
      tagsManager.create("current"),
      tagsManager.list(),
      tagsManager.getVersion("base"),
    ]);
    expect(baseVersion).toBe(1);
    expect(duringCreate["base"].version).toBe(1);
    if (duringCreate["v1"] !== undefined) {
      expect(duringCreate["v1"].version).toBe(2);
    }
    if (duringCreate["current"] !== undefined) {
      expect(duringCreate["current"].version).toBe(3);
    }

    const afterCreate = await tagsManager.list();
    expect(afterCreate["base"].version).toBe(1);
    expect(afterCreate["v1"].version).toBe(2);
    expect(afterCreate["current"].version).toBe(3);

    // Avoid racing list() against delete(), which can hit a separate
    // enumerate-then-read NotFound error in Lance.
    const [, , stillBase] = await Promise.all([
      tagsManager.update("v1", 3),
      tagsManager.delete("current"),
      tagsManager.getVersion("base"),
    ]);
    expect(stillBase).toBe(1);

    const afterMutate = await tagsManager.list();
    expect(Object.keys(afterMutate).sort()).toEqual(["base", "v1"]);
    expect(afterMutate["base"].version).toBe(1);
    expect(afterMutate["v1"].version).toBe(3);
  });
});

describe("query option validation", () => {
  let tmpDir: tmp.DirResult;
  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => {
    tmpDir.removeCallback();
  });

  it("rejects non-integer query options", async () => {
    const conn = await connect(tmpDir.name);
    const table = await conn.createTable("my_table", [
      { id: 1n, vector: [0.1, 0.2] },
    ]);
    // Integer-contract options would be silently truncated at the N-API
    // boundary; they must be rejected instead.
    expect(() => table.query().limit(2.5)).toThrow(
      "limit must be an integer between 0 and 4294967295",
    );
    expect(() => table.vectorSearch([0.1, 0.2]).nprobes(1.5)).toThrow(
      "nprobes must be an integer between 0 and 4294967295",
    );
    expect(() => table.vectorSearch([0.1, 0.2]).minimumNprobes(0.5)).toThrow(
      "minimumNprobes must be an integer between 0 and 4294967295",
    );
    expect(() => table.vectorSearch([0.1, 0.2]).maximumNprobes(2.5)).toThrow(
      "maximumNprobes must be an integer between 0 and 4294967295",
    );
    expect(() => table.vectorSearch([0.1, 0.2]).ef(3.5)).toThrow(
      "ef must be an integer between 0 and 4294967295",
    );
    expect(() => table.vectorSearch([0.1, 0.2]).refineFactor(1.5)).toThrow(
      "refineFactor must be an integer between 0 and 4294967295",
    );
    // searchEffort is legitimately fractional and must keep working.
    expect(() =>
      table.vectorSearch([0.1, 0.2]).searchEffort(0.75),
    ).not.toThrow();
  });

  it("checks vector query options against the native u32 range", async () => {
    const conn = await connect(tmpDir.name);
    const table = await conn.createTable("my_table", [
      { id: 1n, vector: [0.1, 0.2] },
    ]);
    const invalidU32 = [
      -1,
      1.5,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      4294967296,
      4294967297,
    ];
    for (const value of invalidU32) {
      expect(() => table.vectorSearch([0.1, 0.2]).nprobes(value)).toThrow(
        "nprobes must be an integer between 0 and 4294967295",
      );
      expect(() =>
        table.vectorSearch([0.1, 0.2]).minimumNprobes(value),
      ).toThrow("minimumNprobes must be an integer between 0 and 4294967295");
      expect(() =>
        table.vectorSearch([0.1, 0.2]).maximumNprobes(value),
      ).toThrow("maximumNprobes must be an integer between 0 and 4294967295");
      expect(() => table.vectorSearch([0.1, 0.2]).ef(value)).toThrow(
        "ef must be an integer between 0 and 4294967295",
      );
      expect(() => table.vectorSearch([0.1, 0.2]).refineFactor(value)).toThrow(
        "refineFactor must be an integer between 0 and 4294967295",
      );
    }
    // The upper u32 boundary is accepted, and 0 preserves existing Rust semantics.
    expect(() =>
      table.vectorSearch([0.1, 0.2]).nprobes(4294967295),
    ).not.toThrow();
    expect(() =>
      table.vectorSearch([0.1, 0.2]).minimumNprobes(4294967295),
    ).not.toThrow();
    expect(() =>
      table.vectorSearch([0.1, 0.2]).maximumNprobes(4294967295),
    ).not.toThrow();
    expect(() => table.vectorSearch([0.1, 0.2]).ef(4294967295)).not.toThrow();
    expect(() =>
      table.vectorSearch([0.1, 0.2]).refineFactor(4294967295),
    ).not.toThrow();
    expect(() => table.vectorSearch([0.1, 0.2]).nprobes(0)).toThrow(
      "Invalid input, nprobes must be greater than 0",
    );
    expect(() => table.vectorSearch([0.1, 0.2]).minimumNprobes(0)).toThrow(
      "Invalid input, minimum_nprobes must be greater than 0",
    );
    expect(() =>
      table.vectorSearch([0.1, 0.2]).maximumNprobes(0),
    ).not.toThrow();
    expect(() => table.vectorSearch([0.1, 0.2]).ef(0)).not.toThrow();
    expect(() => table.vectorSearch([0.1, 0.2]).refineFactor(0)).not.toThrow();
  });

  it("rejects unknown FTS document granularity instead of using row semantics", () => {
    // JavaScript callers are not constrained by the TypeScript union.
    const options = { documentGranularity: "passage" as never };
    for (const build of [
      () => Index.fts(options),
      () => new MatchQuery("alpha", "text", options),
      () => new PhraseQuery("alpha beta", "text", options),
    ]) {
      expect(build).toThrow(/unknown FTS document granularity/);
    }
  });

  it("checks FTS MatchQuery and PhraseQuery options against the native u32 range", () => {
    const invalidU32 = [
      -1,
      1.5,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      4294967296,
    ];
    for (const value of invalidU32) {
      expect(
        () => new MatchQuery("hello", "text", { fuzziness: value }),
      ).toThrow("fuzziness must be an integer between 0 and 4294967295");
      expect(
        () => new MatchQuery("hello", "text", { maxExpansions: value }),
      ).toThrow("maxExpansions must be an integer between 0 and 4294967295");
      expect(
        () => new MatchQuery("hello", "text", { prefixLength: value }),
      ).toThrow("prefixLength must be an integer between 0 and 4294967295");
      expect(
        () => new PhraseQuery("hello world", "text", { slop: value }),
      ).toThrow("slop must be an integer between 0 and 4294967295");
    }
    expect(
      () =>
        new MatchQuery("hello", "text", {
          fuzziness: 0,
          maxExpansions: 0,
          prefixLength: 0,
        }),
    ).not.toThrow();
    expect(
      () =>
        new MatchQuery("hello", "text", {
          fuzziness: 4294967295,
          maxExpansions: 4294967295,
          prefixLength: 4294967295,
        }),
    ).not.toThrow();
    // Explicit null still selects automatic fuzziness.
    expect(
      () =>
        new MatchQuery("hello", "text", {
          fuzziness: null as unknown as number,
        }),
    ).not.toThrow();
    expect(
      () => new PhraseQuery("hello world", "text", { slop: 0 }),
    ).not.toThrow();
    expect(
      () => new PhraseQuery("hello world", "text", { slop: 4294967295 }),
    ).not.toThrow();
  });

  it("checks execution maxBatchLength and timeoutMs against the native u32 range", async () => {
    const conn = await connect(tmpDir.name);
    const table = await conn.createTable("my_table", [
      { id: 1n, vector: [0.1, 0.2] },
    ]);
    const invalidU32 = [
      -1,
      1.5,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      4294967296,
    ];
    for (const value of invalidU32) {
      await expect(
        table.query().toArrow({ maxBatchLength: value }),
      ).rejects.toThrow(
        "maxBatchLength must be an integer between 0 and 4294967295",
      );
      await expect(table.query().toArray({ timeoutMs: value })).rejects.toThrow(
        "timeoutMs must be an integer between 0 and 4294967295",
      );
    }
    expect(await table.query().toArray({ maxBatchLength: 0 })).toHaveLength(1);
    expect(
      await table
        .query()
        .toArray({ maxBatchLength: 4294967295, timeoutMs: 4294967295 }),
    ).toHaveLength(1);
  });

  it("checks limit against the native u32 range and preserves limit(0)", async () => {
    const conn = await connect(tmpDir.name);
    const table = await conn.createTable("my_table", [
      { id: 1n, vector: [0.1, 0.2] },
      { id: 2n, vector: [0.3, 0.4] },
    ]);
    // The upper u32 boundary is accepted for plain and vector queries...
    expect(() => table.query().limit(4294967295)).not.toThrow();
    expect(() =>
      table.vectorSearch([0.1, 0.2]).limit(4294967295),
    ).not.toThrow();
    // ...and one past it is rejected before native conversion.
    expect(() => table.query().limit(4294967296)).toThrow(
      "limit must be an integer between 0 and 4294967295",
    );
    expect(() => table.vectorSearch([0.1, 0.2]).limit(4294967296)).toThrow(
      "limit must be an integer between 0 and 4294967295",
    );
    // limit(0) still returns no rows from a plain query.
    expect(await table.query().limit(0).toArray()).toHaveLength(0);
  });

  it("checks offset against the native u32 range", async () => {
    const conn = await connect(tmpDir.name);
    const table = await conn.createTable("my_table", [
      { id: 1n, vector: [0.1, 0.2] },
      { id: 2n, vector: [0.3, 0.4] },
    ]);
    const invalidOffsets = [2.5, -1, NaN, 4294967296];
    for (const offset of invalidOffsets) {
      expect(() => table.query().offset(offset)).toThrow(
        "offset must be an integer between 0 and 4294967295",
      );
      expect(() => table.vectorSearch([0.1, 0.2]).offset(offset)).toThrow(
        "offset must be an integer between 0 and 4294967295",
      );
    }
    expect(() => table.query().offset(4294967295)).not.toThrow();
    expect(() =>
      table.vectorSearch([0.1, 0.2]).offset(4294967295),
    ).not.toThrow();
    expect(() => table.query().offset(0)).not.toThrow();
    expect(() => table.vectorSearch([0.1, 0.2]).offset(0)).not.toThrow();
    expect(await table.query().offset(1).toArray()).toHaveLength(1);
  });
});

describe("when dealing with branches", () => {
  let tmpDir: tmp.DirResult;
  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => {
    tmpDir.removeCallback();
  });

  it("returns serializable BranchContents instances from list()", async () => {
    const conn = await connect(tmpDir.name);
    const table = await conn.createTable("my_table", [{ i: 0 }]);
    const branches = await table.branches();
    await branches.create("exp");

    // No SDK writes branch metadata yet, so give the stored ref file
    // non-empty metadata and a known creation time in Unix seconds.
    const refPath = path.join(
      tmpDir.name,
      "my_table.lance",
      "_refs",
      "branches",
      "exp.json",
    );
    const stored = JSON.parse(fs.readFileSync(refPath, "utf8"));
    stored.metadata = { owner: "test", ["__proto__"]: "kept" };
    stored.createAt = 1700000000;
    fs.writeFileSync(refPath, JSON.stringify(stored));

    const list = await branches.list();
    const exp = list["exp"];

    // The runtime class export and instance identity are preserved.
    expect(exp).toBeInstanceOf(BranchContents);

    // All fields are own enumerable properties, so spread and JSON
    // serialization see them.
    expect(Object.keys(exp)).toEqual(
      expect.arrayContaining([
        "parentBranch",
        "parentVersion",
        "createAt",
        "manifestSize",
        "metadata",
      ]),
    );
    expect({ ...exp }.createAt).toBe(1700000000);

    const serialized = JSON.parse(JSON.stringify(list));
    expect(serialized["exp"].createAt).toBe(1700000000);
    expect(serialized["exp"].metadata).toEqual({
      owner: "test",
      ["__proto__"]: "kept",
    });
    expect(serialized["exp"].manifestSize).toBeGreaterThan(0);
    expect(serialized["exp"].parentBranch).toBeNull();

    // `__proto__` survives the binding conversion as an own data property
    // instead of being swallowed by the prototype setter.
    const metadata = exp.metadata;
    // The key did not go through the prototype setter ...
    expect(Object.getPrototypeOf(metadata)).not.toBe("kept");
    // ... and exists as an own data property.
    expect(
      Object.getOwnPropertyDescriptor(metadata, "__proto__"),
    ).toMatchObject({ value: "kept", enumerable: true, writable: true });
    const roundTripped = JSON.parse(JSON.stringify(metadata));
    expect(
      Object.getOwnPropertyDescriptor(roundTripped, "__proto__")?.value,
    ).toBe("kept");
  });

  it("keeps the BranchContents type assignable from the released shape", async () => {
    // Compile-time contract: values typed against 0.41.0/0.42.0-beta.x, which
    // only exposed parentBranch/parentVersion/manifestSize, still satisfy the
    // exported type.
    const legacy: BranchContents = {
      parentVersion: 3,
      manifestSize: 128,
    };
    expect(legacy.parentVersion).toBe(3);
    expect(legacy.parentBranch).toBeUndefined();

    // Callers may carry extra fields of any type: the released shape has no
    // createAt/metadata, so nothing constrains them.
    const view = { parentVersion: 1, manifestSize: 512, createAt: new Date() };
    const branch: BranchContents = view;
    expect(branch.manifestSize).toBe(512);

    interface AnnotatedBranch extends BranchContents {
      metadata: { priority: number };
    }
    const annotated: AnnotatedBranch = {
      parentVersion: 2,
      manifestSize: 64,
      metadata: { priority: 1 },
    };
    expect(annotated.metadata.priority).toBe(1);

    // The exported constructor's prototype stays typed as BranchContents.
    const proto: BranchContents = BranchContents.prototype;
    expect(typeof proto).toBe("object");

    // branches.list() still guarantees both newer fields, in its return type
    // and at runtime.
    const conn = await connect(tmpDir.name);
    const table = await conn.createTable("my_table", [{ i: 0 }]);
    const branches = await table.branches();
    await branches.create("exp");
    const exp = (await branches.list())["exp"];
    const createAt: number = exp.createAt;
    const metadata: Record<string, string> = exp.metadata;
    expect(createAt).toBeGreaterThan(0);
    expect(metadata).toEqual({});
  });

  it("reads cross-branch tags without redirecting writes or restores", async () => {
    const conn = await connect(tmpDir.name, { readConsistencyInterval: 0 });
    const main = await conn.createTable("tag_branch", [{ i: 0 }]);
    const exp = await (await main.branches()).create("exp");
    await main.add([{ i: 100 }]);
    await exp.add([{ i: 10 }]);
    await (await main.tags()).create("main-v2", 2);
    await (await exp.tags()).create("exp-v2", 2);

    for (const [handle, tag, ownBranch, snapshotRow] of [
      [main, "exp-v2", null, 10],
      [exp, "main-v2", "exp", 100],
    ] as const) {
      await handle.checkout(tag);
      expect(await handle.version()).toBe(2);
      expect(await handle.countRows(`i = ${snapshotRow}`)).toBe(1);
      await expect(handle.restore()).rejects.toThrow("cannot restore");
      expect(await main.version()).toBe(2);
      expect(await exp.version()).toBe(2);
      await handle.checkoutLatest();
      expect(handle.currentBranch()).toBe(ownBranch);
    }
    await main.add([{ i: 101 }]);
    await exp.add([{ i: 11 }]);

    for (const [branch, expectedRow, unexpectedRow] of [
      ["main", 101, 11],
      ["exp", 11, 101],
    ] as const) {
      const fresh = await (await main.branches()).checkout(branch);
      expect(await fresh.version()).toBe(3);
      expect(await fresh.countRows()).toBe(3);
      expect(await fresh.countRows(`i = ${expectedRow}`)).toBe(1);
      expect(await fresh.countRows(`i = ${unexpectedRow}`)).toBe(0);
    }
  });

  it("forks from a tag on a branch with the same version as main", async () => {
    const conn = await connect(tmpDir.name, {
      readConsistencyInterval: 0,
    });
    const table = await conn.createTable("my_table", [{ i: 0 }]);
    const branches = await table.branches();

    const exp = await branches.create("exp");
    await exp.add([{ i: 10 }]);
    const expVersion = await exp.version();
    await (await exp.tags()).create("exp-v2", expVersion);

    // main reaches the same numeric version with different rows.
    await table.add([{ i: 100 }]);
    expect(await table.version()).toBe(expVersion);

    const fromTag = await branches.create("from-tag", {
      fromTag: "exp-v2",
    });
    expect(fromTag.currentBranch()).toBe("from-tag");
    expect(await fromTag.countRows("i = 10")).toBe(1);
    expect(await fromTag.countRows("i = 100")).toBe(0);

    // The existing positional branch/version path keeps its ordering.
    const positional = await branches.create("from-exp", "exp", expVersion);
    expect(positional.currentBranch()).toBe("from-exp");
    expect(await positional.countRows("i = 10")).toBe(1);
    expect(await positional.countRows("i = 100")).toBe(0);
  });

  it("rejects a fractional source version when creating a branch", async () => {
    const conn = await connect(tmpDir.name);
    const table = await conn.createTable("my_table", [{ i: 0 }]);
    await table.add([{ i: 1 }]);
    const branches = await table.branches();

    await expect(branches.create("invalid", undefined, 1.5)).rejects.toThrow(
      "fromVersion must be a non-negative integer",
    );
    expect(await branches.list()).not.toHaveProperty("invalid");
  });

  it("rejects a fractional branch version on checkout and open", async () => {
    const conn = await connect(tmpDir.name);
    const table = await conn.createTable("my_table", [{ i: 0 }]);
    const branches = await table.branches();
    const branch = await branches.create("exp");
    await branch.add([{ i: 1 }]);
    await branch.add([{ i: 2 }]);

    const results = await Promise.allSettled([
      branches.checkout("exp", 2.5),
      conn.openTable("my_table", undefined, { branch: "exp", version: 2.5 }),
    ]);
    expect(results).toEqual([
      {
        status: "rejected",
        reason: new Error("version must be a non-negative integer"),
      },
      {
        status: "rejected",
        reason: new Error("version must be a non-negative integer"),
      },
    ]);
  });

  it("rejects fromTag combined with another source before main normalization", async () => {
    const conn = await connect(tmpDir.name);
    const table = await conn.createTable("my_table", [{ i: 0 }]);
    await (await table.tags()).create("baseline");
    const branches = await table.branches();

    // fromRef="main" must not normalize the conflict away.
    const mixedSources = { fromTag: "baseline", fromRef: "main" };
    await expect(branches.create("conflict", mixedSources)).rejects.toThrow(
      "fromTag cannot be combined",
    );

    // JavaScript callers can still pass the legacy version position.
    const createWithLegacyVersion = branches.create.bind(branches) as (
      name: string,
      options: { fromTag: string },
      fromVersion: number,
    ) => Promise<Table>;
    await expect(
      createWithLegacyVersion("conflict", { fromTag: "baseline" }, 1),
    ).rejects.toThrow("fromTag cannot be combined");
    expect(await branches.list()).not.toHaveProperty("conflict");
  });

  it("hints at fromTag only for a missing Embedded branch", async () => {
    const conn = await connect(tmpDir.name);
    const table = await conn.createTable("my_table", [{ i: 0 }]);
    const branches = await table.branches();
    const base = await branches.create("base");
    await base.add([{ i: 1 }]);
    await (await table.tags()).create("baseline");

    // A tag passed through fromRef keeps the original failure and gains a
    // static hint without probing the ref again.
    await expect(branches.create("missing", "baseline")).rejects.toThrow(
      'branches.create("missing", { fromTag: "baseline" })',
    );

    // A missing version is not an unresolved branch, so it gets no hint.
    const missingVersion = await branches
      .create("missing-version", "base", 9999)
      .then(
        () => undefined,
        (error: Error) => error,
      );
    expect(missingVersion?.message).toContain("9999");
    expect(missingVersion?.message).not.toContain("fromTag");
  });
});

describe("when reading the transaction behind a version", () => {
  let tmpDir: tmp.DirResult;

  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => {
    tmpDir.removeCallback();
  });

  it("reads version 1 and later versions without moving the checkout", async () => {
    const conn = await connect(tmpDir.name);
    const table = await conn.createTable("version_transaction", [{ id: 1 }]);
    await table.add([{ id: 2 }]);

    // Version 1 has no earlier version, so delta() cannot describe it.
    const first = await table.versionTransaction(1);
    expect(first.version).toBe(1);
    expect(first.timestamp).toEqual((await table.listVersions())[0].timestamp);
    expect(first.transaction?.operation).toBe("Overwrite");
    expect(await table.version()).toBe(2);

    await table.checkout(1);
    const append = await table.versionTransaction(2n);
    expect(append.transaction?.operation).toBe("Append");
    expect(append.transaction?.readVersion).toBe(1n);
    expect(await table.version()).toBe(1);

    await table.checkoutLatest();
    expect(await table.version()).toBe(2);
    const delta = await table.delta(1);
    expect(append.transaction).toEqual((await delta.listTransactions())[0]);
  });

  it("survives cleanup of earlier versions and rejects missing ones", async () => {
    const conn = await connect(tmpDir.name);
    const table = await conn.createTable("version_cleanup", [{ id: 1 }]);
    await table.add([{ id: 2 }]);
    await table.optimize();
    const latest = await table.version();
    // Compaction can commit more than one version, so look for the Rewrite
    // instead of assuming its version number.
    const operations: (string | undefined)[] = [];
    for (let version = 3; version <= latest; version++) {
      const record = await table.versionTransaction(version);
      operations.push(record.transaction?.operation);
    }
    expect(operations).toContain("Rewrite");
    const beforeCleanup = await table.versionTransaction(latest);

    await table.optimize({
      cleanupOlderThan: new Date(Date.now() + 1000),
      deleteUnverified: true,
    });
    expect((await table.listVersions()).map((v) => v.version)).toEqual([
      latest,
    ]);
    await expect(table.delta(latest - 1)).rejects.toThrow(/does not exist/);
    expect(await table.versionTransaction(latest)).toEqual(beforeCleanup);

    for (const missing of [0, 1, latest - 1, latest + 10]) {
      const read = table.versionTransaction(missing);
      await expect(read).rejects.toThrow(InvalidInputError);
      await expect(read).rejects.toThrow(new RegExp(`version ${missing}\\b`));
    }
    await expect(table.versionTransaction(-1)).rejects.toThrow(/u64/);
    await expect(table.versionTransaction(1n << 64n)).rejects.toThrow(/u64/);
    await expect(table.versionTransaction(1.5)).rejects.toThrow(/safe integer/);
  });

  it("leaves transaction undefined when a version recorded none", async () => {
    // The Rust tests cover a version with no transaction. This covers how the
    // SDK maps the native reply.
    for (const transaction of [undefined, null]) {
      const versionTransaction = jest.fn().mockResolvedValue({
        version: 1,
        timestamp: 1_700_000_000_123_456,
        transaction,
      });
      const table = new LocalTable({ versionTransaction } as never);

      const record = await table.versionTransaction(1);

      expect(record.transaction).toBeUndefined();
      expect(record.timestamp).toBeInstanceOf(Date);
      expect(record.timestamp.getTime()).toBe(1_700_000_000_123);
    }
  });
});

describe("when dealing with table delta", () => {
  let tmpDir: tmp.DirResult;
  // biome-ignore lint/style/useNamingConvention: storage option wire format
  const stableRowIds = { new_table_enable_stable_row_ids: "true" };

  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => {
    tmpDir.removeCallback();
  });

  async function readDelta(
    reader: TableDeltaReader,
  ): Promise<arrow.RecordBatch[]> {
    const batches: arrow.RecordBatch[] = [];
    for await (const batch of reader) {
      batches.push(batch);
    }
    return batches;
  }

  function deltaColumn(batches: arrow.RecordBatch[], name: string): unknown[] {
    return batches.flatMap((batch) => batch.getChild(name)?.toJSON() ?? []);
  }

  it("streams rows, transactions, and empty schemas", async () => {
    const conn = await connect(tmpDir.name);
    const table = await conn.createTable(
      "delta_rows",
      [
        { id: 1, value: 0 },
        { id: 2, value: 0 },
      ],
      { mode: "overwrite", storageOptions: stableRowIds },
    );
    const tags = await table.tags();
    await tags.create("baseline", await table.version());
    await table.add([{ id: 3, value: 0 }]);
    await table.update({ where: "id = 1", values: { value: 10 } });
    await table.delete("id = 2");

    const delta = await table.delta("baseline", 4n);
    expect(delta.beginVersion).toBe(1n);
    expect(delta.endVersion).toBe(4n);

    const insertedReader = delta.insertedRows();
    expect(
      (await insertedReader.schema()).fields.map((field) => field.name),
    ).toEqual([
      "id",
      "value",
      "_rowid",
      "_row_created_at_version",
      "_row_last_updated_at_version",
    ]);
    const inserted = await readDelta(insertedReader);
    expect(deltaColumn(inserted, "id")).toEqual([3]);

    const updated = await readDelta(delta.updatedRows());
    expect(deltaColumn(updated, "id")).toEqual([1]);
    const upserted = await readDelta(delta.upsertedRows());
    expect((deltaColumn(upserted, "id") as number[]).sort()).toEqual([1, 3]);

    const deleted = await readDelta(delta.deletedRowIds());
    expect(deleted).toHaveLength(1);
    expect(deleted[0].schema.fields.map((field) => field.name)).toEqual([
      "_rowid",
    ]);
    const deletedIds = deltaColumn(deleted, "_rowid");
    expect(deletedIds).toHaveLength(1);
    expect(typeof deletedIds[0]).toBe("bigint");

    const transactions = await delta.listTransactions();
    expect(transactions.map((tx) => tx.operation)).toEqual([
      "Append",
      "Update",
      "Delete",
    ]);
    expect(transactions.map((tx) => tx.readVersion)).toEqual([1n, 2n, 3n]);
    expect(transactions.every((tx) => typeof tx.readVersion === "bigint")).toBe(
      true,
    );

    // Early drop after the first batch must not throw or force the rest of the
    // stream to materialize.
    let batchesSeen = 0;
    for await (const _batch of delta.upsertedRows()) {
      batchesSeen += 1;
      break;
    }
    expect(batchesSeen).toBe(1);

    const equal = await table.delta(2, 2);
    const equalReader = equal.insertedRows();
    expect(
      (await equalReader.schema()).fields.map((field) => field.name),
    ).toEqual([
      "id",
      "value",
      "_rowid",
      "_row_created_at_version",
      "_row_last_updated_at_version",
    ]);
    expect(await readDelta(equalReader)).toEqual([]);
    expect(
      (await equal.deletedRowIds().schema()).fields.map((field) => field.name),
    ).toEqual(["_rowid"]);
    expect(await equal.listTransactions()).toEqual([]);
  });

  it("reads projected deleted rows from the checkpoint", async () => {
    const conn = await connect(tmpDir.name);
    const table = await conn.createTable(
      "delta_deleted",
      [
        { id: 1, externalKey: "A", payload: "first" },
        { id: 2, externalKey: "keep", payload: "second" },
      ],
      { storageOptions: stableRowIds },
    );
    await table.update({ where: "id = 1", values: { externalKey: "B" } });
    await table.add([{ id: 3, externalKey: "new", payload: "third" }]);
    await table.delete("id = 1 OR id = 3");
    await table.dropColumns(["payload"]);
    const delta = await table.delta(1n);
    await table.delete("id = 2");

    const projected = delta.deletedRows({
      columns: ["payload", "externalKey"],
    });
    expect(
      (await projected.schema()).fields.map((field) => field.name),
    ).toEqual(["payload", "externalKey", "_rowid"]);
    const rows = await readDelta(projected);
    expect(deltaColumn(rows, "payload")).toEqual(["first"]);
    expect(deltaColumn(rows, "externalKey")).toEqual(["A"]);
    expect(deltaColumn(await readDelta(delta.deletedRows()), "id")).toEqual([
      1,
    ]);
    const idsOnly = delta.deletedRows({ columns: [] });
    expect((await idsOnly.schema()).fields.map((field) => field.name)).toEqual([
      "_rowid",
    ]);
    expect(deltaColumn(await readDelta(idsOnly), "_rowid")).toEqual(
      deltaColumn(await readDelta(delta.deletedRowIds()), "_rowid"),
    );
    await expect(
      delta.deletedRows({ columns: ["missing"] }).schema(),
    ).rejects.toThrow("not found in dataset version 1");
  });

  it("pins the visible target without moving checkout state", async () => {
    const conn = await connect(tmpDir.name);
    const table = await conn.createTable("delta_pinned", [{ id: 1 }], {
      storageOptions: stableRowIds,
    });
    await table.add([{ id: 2 }]);
    await table.update({ where: "id = 1", values: { id: 10 } });

    await table.checkout(2);
    const pinned = await table.delta(1n);
    expect(pinned.beginVersion).toBe(1n);
    expect(pinned.endVersion).toBe(2n);
    expect(deltaColumn(await readDelta(pinned.insertedRows()), "id")).toEqual([
      2,
    ]);
    expect(await table.version()).toBe(2);

    const explicit = await table.delta(1n, 3n);
    expect(deltaColumn(await readDelta(explicit.updatedRows()), "id")).toEqual([
      10,
    ]);
    expect(await table.version()).toBe(2);
    await table.checkoutLatest();
  });

  it("does not start a rejected reader until it is used", async () => {
    const conn = await connect(tmpDir.name);
    const table = await conn.createTable("delta_lazy", [{ id: 1 }]);
    await table.add([{ id: 2 }]);

    const delta = await table.delta(1);
    const reader = delta.insertedRows();
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => unhandled.push(reason);
    process.on("unhandledRejection", onUnhandled);
    try {
      await new Promise((resolve) => setTimeout(resolve, 25));
      expect(unhandled).toEqual([]);
      await expect(reader.schema()).rejects.toThrow(/stable row ids/);
      await expect(reader.next()).rejects.toThrow(/stable row ids/);
    } finally {
      process.off("unhandledRejection", onUnhandled);
    }
  });

  it("routes schema and Arrow decode failures through terminal cleanup", async () => {
    let schemaOpens = 0;
    const schemaFailure = new TableDelta({
      insertedRows: async () => {
        schemaOpens += 1;
        return {
          schema: async () => {
            throw new Error("schema export failed");
          },
          next: async () => {
            throw new Error("reader must not poll after schema failure");
          },
        };
      },
    } as never);

    const schemaReader = schemaFailure.insertedRows();
    await expect(schemaReader.schema()).rejects.toThrow("schema export failed");
    await expect(schemaReader.next()).rejects.toThrow("schema export failed");
    expect(schemaOpens).toBe(1);

    const nextReader = schemaFailure.insertedRows();
    await expect(nextReader.next()).rejects.toThrow("schema export failed");
    expect(schemaOpens).toBe(2);

    let decodeOpens = 0;
    const decodeFailure = new TableDelta({
      insertedRows: async () => {
        decodeOpens += 1;
        return {
          schema: async () => Buffer.from("not an Arrow IPC schema"),
          next: async () => {
            throw new Error("reader must not poll after decode failure");
          },
        };
      },
    } as never);

    const decodeReader = decodeFailure.insertedRows();
    await expect(decodeReader.schema()).rejects.toThrow();
    await expect(decodeReader.next()).rejects.toThrow();
    expect(decodeOpens).toBe(1);
  });

  it("uses one reader cursor and releases it on early drop", async () => {
    const conn = await connect(tmpDir.name);
    const table = await conn.createTable("delta_reader", [{ id: 1 }], {
      storageOptions: stableRowIds,
    });
    await table.add([{ id: 2 }]);
    const delta = await table.delta(1);

    const reader = delta.insertedRows();
    expect(reader[Symbol.asyncIterator]()).toBe(reader);
    const first = await reader.next();
    expect(first.done).toBe(false);
    const [second, third] = await Promise.all([reader.next(), reader.next()]);
    expect(second.done).toBe(true);
    expect(third.done).toBe(true);
    expect((await reader.schema()).fields.map((field) => field.name)).toEqual([
      "id",
      "_rowid",
      "_row_created_at_version",
      "_row_last_updated_at_version",
    ]);

    const dropped = delta.insertedRows();
    for await (const _batch of dropped) {
      break;
    }
    expect(await dropped.next()).toEqual({ done: true, value: undefined });
    expect((await dropped.schema()).fields.map((field) => field.name)).toEqual([
      "id",
      "_rowid",
      "_row_created_at_version",
      "_row_last_updated_at_version",
    ]);
  });

  it("rejects invalid endpoints and cross-branch tags", async () => {
    const conn = await connect(tmpDir.name, { readConsistencyInterval: 0 });
    const table = await conn.createTable("delta_errors", [{ id: 0 }], {
      storageOptions: stableRowIds,
    });
    await table.add([{ id: 1 }]);
    const forkVersion = await table.version();

    await expect(table.delta(0)).rejects.toThrow(/positive/);
    await expect(table.delta(0n)).rejects.toThrow(/positive u64/);
    await expect(table.delta(1n << 64n)).rejects.toThrow(/u64 bigint/);
    await expect(table.delta(-1)).rejects.toThrow(/positive/);
    await expect(table.delta("")).rejects.toThrow(/non-empty/);
    await expect(table.delta(1.5)).rejects.toThrow(/safe integer/);
    await expect(table.delta(Number.MAX_SAFE_INTEGER + 1)).rejects.toThrow(
      /safe integer/,
    );
    await expect(table.delta(2, 1)).rejects.toThrow(/newer than/);
    await expect(table.delta(999)).rejects.toThrow(/does not exist/);
    await expect(table.delta("missing-tag")).rejects.toThrow(/does not exist/);

    const branch = await (await table.branches()).create("exp");
    await branch.add([{ id: 2 }]);
    await table.add([{ id: 100 }]);
    expect(await branch.version()).toBe(await table.version());
    await (await table.tags()).create("main-tag", await table.version());
    await (await branch.tags()).create("exp-tag", await branch.version());

    const sameBranch = await branch.delta(BigInt(forkVersion), "exp-tag");
    expect(sameBranch.endVersion).toBe(3n);
    expect(
      deltaColumn(await readDelta(sameBranch.insertedRows()), "id"),
    ).toEqual([2]);
    await expect(branch.delta("main-tag")).rejects.toThrow(/branch/i);
    await expect(table.delta("exp-tag")).rejects.toThrow(/branch/i);
  });
});

/** Returns a Date strictly later than every instant observed before the call. */
async function nextMillisecond(): Promise<Date> {
  const start = Date.now();
  while (Date.now() <= start) {
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
  return new Date();
}

describe("when optimizing a dataset", () => {
  let tmpDir: tmp.DirResult;
  let table: Table;
  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const con = await connect(tmpDir.name);
    table = await con.createTable("vectors", [{ id: 1 }]);
    await table.add([{ id: 2 }]);
  });
  afterEach(() => {
    tmpDir.removeCallback();
  });

  it("compacts files", async () => {
    const stats = await table.optimize();
    expect(stats.compaction.filesAdded).toBe(1);
    expect(stats.compaction.filesRemoved).toBe(2);
    expect(stats.compaction.fragmentsAdded).toBe(1);
    expect(stats.compaction.fragmentsRemoved).toBe(2);
  });

  it("cleanups old versions", async () => {
    // Lance stores version timestamps with nanosecond precision while a JS
    // Date only has millisecond precision. A cutoff captured in the same
    // millisecond as the last commit would truncate to *before* that commit
    // and leave it in place, so wait for the clock to tick over first.
    const cutoff = await nextMillisecond();
    const stats = await table.optimize({ cleanupOlderThan: cutoff });
    expect(stats.prune.bytesRemoved).toBeGreaterThan(0);
    expect(stats.prune.oldVersionsRemoved).toBe(2);
  });

  it("retains tagged versions older than the cleanup cutoff", async () => {
    await (await table.tags()).create("keep", 1);
    await table.add([{ id: 3 }]);

    const cutoff = await nextMillisecond();
    const stats = await table.optimize({ cleanupOlderThan: cutoff });
    // Versions 2 and 3 are pruned, tagged version 1 is retained
    expect(stats.prune.oldVersionsRemoved).toBe(2);

    await table.checkout("keep");
    expect(await table.countRows()).toBe(1);
    await table.checkoutLatest();
    expect(await table.countRows()).toBe(3);
  });

  it("delete unverified", async () => {
    const version = await table.version();
    const versionFile = `${tmpDir.name}/${table.name}.lance/_versions/${String(
      18446744073709551615n - (BigInt(version) - 1n),
    ).padStart(20, "0")}.manifest`;
    fs.rmSync(versionFile);

    let stats = await table.optimize({ deleteUnverified: false });
    expect(stats.prune.oldVersionsRemoved).toBe(0);

    stats = await table.optimize({
      cleanupOlderThan: new Date(),
      deleteUnverified: true,
    });
    expect(stats.prune.oldVersionsRemoved).toBeGreaterThan(1);
  });
});

it("passes cleanupOlderThan to the native binding as an absolute timestamp", async () => {
  const optimize = jest.fn().mockResolvedValue({
    compaction: {
      filesAdded: 0,
      filesRemoved: 0,
      fragmentsAdded: 0,
      fragmentsRemoved: 0,
    },
    prune: { bytesRemoved: 0, oldVersionsRemoved: 0 },
  });
  const table = new LocalTable({ optimize } as never);
  const cutoff = new Date("2020-01-02T03:04:05.678Z");

  await table.optimize({ cleanupOlderThan: cutoff, deleteUnverified: true });

  expect(optimize).toHaveBeenCalledWith(
    cutoff.getTime(),
    true,
    undefined,
    undefined,
  );
});

it("rejects an invalid Date for cleanupOlderThan before calling native optimize", async () => {
  const optimize = jest.fn();
  const table = new LocalTable({ optimize } as never);

  await expect(
    table.optimize({ cleanupOlderThan: new Date("invalid") }),
  ).rejects.toThrow("cleanupOlderThan is an invalid Date");
  expect(optimize).not.toHaveBeenCalled();
});

it("forwards per-job compaction options to the native binding", async () => {
  const optimize = jest.fn().mockResolvedValue({});
  const table = new LocalTable({ optimize } as never);
  const compactionOptions = {
    targetRowsPerFragment: 20,
    maxSourceRows: 25,
    ioBufferSize: 0,
    batchSize: 8,
  };
  await table.optimize({ compactionOptions });
  expect(optimize).toHaveBeenCalledWith(
    undefined,
    undefined,
    compactionOptions,
    undefined,
  );
});

it("rejects unsupported JavaScript compaction options before native submission", async () => {
  const optimize = jest.fn();
  const table = new LocalTable({ optimize } as never);
  await expect(
    table.optimize({
      compactionOptions: {
        maxSourceBytes: 1024,
      } as unknown as CompactionOptions,
    }),
  ).rejects.toThrow("Unsupported compaction option: maxSourceBytes");
  expect(optimize).not.toHaveBeenCalled();
});

describe("per-job compaction options", () => {
  let tmpDir: tmp.DirResult;
  let table: Table;
  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(tmpDir.name);
    table = await db.createTable(
      "bounded",
      Array.from({ length: 10 }, (_, id) => ({ id })),
    );
    for (let f = 1; f < 8; f++) {
      await table.add(
        Array.from({ length: 10 }, (_, id) => ({ id: f * 10 + id })),
      );
    }
  });
  afterEach(() => {
    tmpDir.removeCallback();
  });
  it("bounds source work and preserves zero I/O buffering", async () => {
    const stats = await table.optimize({
      compactionOptions: {
        targetRowsPerFragment: 20,
        maxSourceRows: 25,
        ioBufferSize: 0,
        batchSize: 8,
      },
    });
    expect(stats.compaction.fragmentsRemoved).toBe(2);
    expect(stats.compaction.fragmentsAdded).toBe(1);
    expect(await table.countRows()).toBe(80);
    const defaults = await table.optimize();
    expect(defaults.compaction.fragmentsRemoved).toBe(7);
    expect(defaults.compaction.fragmentsAdded).toBe(1);
    expect(await table.countRows()).toBe(80);
  });
  const invalid: CompactionOptions[] = [
    { targetRowsPerFragment: 0 },
    { maxSourceRows: 0 },
    { batchSize: 0 },
    { ioBufferSize: -1 },
    { batchSize: 1.5 },
    { maxSourceRows: Number.NaN },
    { ioBufferSize: Number.POSITIVE_INFINITY },
    { maxSourceRows: Number.MAX_SAFE_INTEGER + 1 },
    { targetRowsPerFragment: 2 ** 32 },
    { batchSize: 2 ** 32 },
  ];
  it.each(invalid)("rejects invalid settings %p", async (compactionOptions) => {
    await expect(table.optimize({ compactionOptions })).rejects.toThrow(
      /safe integer/,
    );
    expect(await table.countRows()).toBe(80);
  });
});

describe.each(arrowVersions)(
  "when optimizing a dataset",
  // biome-ignore lint/suspicious/noExplicitAny: <explanation>
  (arrow: any) => {
    let tmpDir: tmp.DirResult;
    beforeEach(() => {
      getRegistry().reset();
      tmpDir = tmp.dirSync({ unsafeCleanup: true });
    });
    afterEach(() => {
      tmpDir.removeCallback();
    });

    test("can search using a string", async () => {
      @register()
      class MockEmbeddingFunction extends EmbeddingFunction<string> {
        ndims() {
          return 1;
        }
        embeddingDataType() {
          return new Float32();
        }

        // Hardcoded embeddings for the sake of testing
        async computeQueryEmbeddings(_data: string) {
          switch (_data) {
            case "greetings":
              return [0.1];
            case "farewell":
              return [0.2];
            default:
              return null as never;
          }
        }

        // Hardcoded embeddings for the sake of testing
        async computeSourceEmbeddings(data: string[]) {
          return data.map((s) => {
            switch (s) {
              case "hello world":
                return [0.1];
              case "goodbye world":
                return [0.2];
              default:
                return null as never;
            }
          });
        }
      }

      const func = new MockEmbeddingFunction();
      const schema = LanceSchema({
        text: func.sourceField(new arrow.Utf8()),
        vector: func.vectorField(),
      });
      const db = await connect(tmpDir.name);
      const data = [{ text: "hello world" }, { text: "goodbye world" }];
      const table = await db.createTable("test", data, { schema });

      const results = await table.search("greetings").toArray();
      expect(results[0].text).toBe(data[0].text);

      const results2 = await table.search("farewell").toArray();
      expect(results2[0].text).toBe(data[1].text);
    });

    test("rejects if no embedding function provided", async () => {
      const db = await connect(tmpDir.name);
      const data = [
        { text: "hello world", vector: [0.1, 0.2, 0.3] },
        { text: "goodbye world", vector: [0.4, 0.5, 0.6] },
      ];
      const table = await db.createTable("test", data);

      expect(table.search("hello", "vector").toArray()).rejects.toThrow(
        "No embedding functions are defined in the table",
      );
    });

    test("full text search with a LanceSchema without embedding functions", async () => {
      const db = await connect(tmpDir.name);
      const table = await db.createTable(
        "test",
        [
          { id: 1, text: "hello world" },
          { id: 2, text: "goodbye world" },
        ],
        { schema: LanceSchema({ id: new Int32(), text: new Utf8() }) },
      );
      await table.createIndex("text", { config: Index.fts() });

      const rows = await table.search("hello").toArray();
      expect(rows.map((row) => row.text)).toEqual(["hello world"]);
      const result = await table
        .search("hello")
        .toResult({ trackTotalHits: true });
      expect((await result.finish()).totalHits?.value).toBe(1n);

      for (const queryType of ["vector", "hybrid"]) {
        await expect(
          table.search("hello", queryType).toArray(),
        ).rejects.toThrow("No embedding functions are defined in the table");
      }
    });

    test("full text search if only an unrelated embedding function is registered", async () => {
      register("unused")(
        class extends EmbeddingFunction<string> {
          ndims() {
            return 3;
          }
          embeddingDataType() {
            return new Float32();
          }
          async computeQueryEmbeddings(_data: string) {
            return [1, 2, 3];
          }
          async computeSourceEmbeddings(data: string[]) {
            return data.map(() => [1, 2, 3]);
          }
        },
      );

      const db = await connect(tmpDir.name);
      const data = [
        { text: "hello world", vector: [0.1, 0.2, 0.3] },
        { text: "goodbye world", vector: [0.4, 0.5, 0.6] },
      ];
      const table = await db.createTable("test", data);
      await table.createIndex("text", {
        config: Index.fts(),
      });

      const results = await table.search("hello").toArray();
      expect(results[0].text).toBe(data[0].text);

      const query = new MatchQuery("goodbye", "text");
      expect(instanceOfFullTextQuery(query)).toBe(true);
      const results2 = await table
        .search(new MatchQuery("goodbye", "text"))
        .toArray();
      expect(results2[0].text).toBe(data[1].text);
    });

    test("auto search stays consistent with the active revision", async () => {
      let initCalls = 0;
      let queryCalls = 0;
      let markStarted!: () => void;
      const started = new Promise<void>((resolve) => {
        markStarted = resolve;
      });
      let releaseEmbedding!: () => void;
      const embeddingReleased = new Promise<void>((resolve) => {
        releaseEmbedding = resolve;
      });

      @register("refresh-test")
      class TestEmbedding extends EmbeddingFunction<string> {
        async init() {
          initCalls += 1;
        }
        ndims() {
          return 1;
        }
        embeddingDataType() {
          return new arrow.Float32();
        }
        async computeQueryEmbeddings(value: string) {
          queryCalls += 1;
          if (value === "blocked") {
            markStarted();
            await embeddingReleased;
          }
          return value === "greetings" ? [0.1] : [0.2];
        }
        async computeSourceEmbeddings(values: string[]) {
          return values.map((value) =>
            value === "hello world" ? [0.1] : [0.2],
          );
        }
      }

      const writer = await connect(tmpDir.name);
      await writer.createTable("test", [{ text: "plain", vector: [0.0] }]);
      const reader = await connect(tmpDir.name, {
        readConsistencyInterval: 0,
      });
      const tracked = await reader.openTable("test");
      type SnapshotCountingNative = {
        querySnapshot: () => Promise<unknown>;
      };
      const native = (tracked as unknown as { inner: SnapshotCountingNative })
        .inner;
      const querySnapshot = native.querySnapshot.bind(native);
      let snapshotCalls = 0;
      native.querySnapshot = async () => {
        snapshotCalls += 1;
        return await querySnapshot();
      };
      const autoQuery = tracked.search("greetings").select(["text"]).limit(1);

      const func = new TestEmbedding();
      const schema = LanceSchema({
        text: func.sourceField(new arrow.Utf8()),
        vector: func.vectorField(),
      });
      const data = [{ text: "hello world" }, { text: "goodbye world" }];
      await writer.createTable("test", data, { mode: "overwrite", schema });
      const baselineInitCalls = initCalls;

      expect(
        (await tracked.schema()).metadata.get("embedding_functions"),
      ).toBeDefined();
      const results = await autoQuery.toArray();
      expect(results[0].text).toBe(data[0].text);
      expect(initCalls).toBe(baselineInitCalls + 1);
      expect(queryCalls).toBe(1);
      expect(snapshotCalls).toBe(1);

      const repeatedResults = await autoQuery.toArray();
      expect(repeatedResults[0].text).toBe(data[0].text);
      expect(initCalls).toBe(baselineInitCalls + 1);
      expect(queryCalls).toBe(1);
      expect(snapshotCalls).toBe(2);

      const pending = tracked
        .search("blocked")
        .select(["text"])
        .limit(1)
        .toArray();
      await started;

      const ftsData = [
        { text: "greetings from full text", vector: [0.0] },
        { text: "blocked from full text", vector: [0.0] },
      ];
      const ftsTable = await writer.createTable("test", ftsData, {
        mode: "overwrite",
      });
      await ftsTable.createIndex("text", { config: Index.fts() });
      releaseEmbedding();

      const pendingResults = await pending;
      expect(pendingResults[0].text).toBe(data[1].text);

      expect(
        (await tracked.schema()).metadata.get("embedding_functions"),
      ).toBeUndefined();
      const ftsResults = await autoQuery.toArray();
      expect(ftsResults[0].text).toBe(ftsData[0].text);
    });

    test("auto search keeps newer preparation during a revision race", async () => {
      let aCalls = 0;
      let bCalls = 0;
      let markAStarted!: () => void;
      const aStarted = new Promise<void>((resolve) => {
        markAStarted = resolve;
      });
      let releaseA!: () => void;
      const aReleased = new Promise<void>((resolve) => {
        releaseA = resolve;
      });
      let markBStarted!: () => void;
      const bStarted = new Promise<void>((resolve) => {
        markBStarted = resolve;
      });
      let releaseB!: () => void;
      const bReleased = new Promise<void>((resolve) => {
        releaseB = resolve;
      });

      @register("race-a")
      class EmbeddingA extends EmbeddingFunction<string> {
        ndims() {
          return 1;
        }
        embeddingDataType() {
          return new arrow.Float32();
        }
        async computeQueryEmbeddings() {
          aCalls += 1;
          markAStarted();
          await aReleased;
          return [0.1];
        }
        async computeSourceEmbeddings(values: string[]) {
          return values.map(() => [0.1]);
        }
      }

      @register("race-b")
      class EmbeddingB extends EmbeddingFunction<string> {
        ndims() {
          return 1;
        }
        embeddingDataType() {
          return new arrow.Float32();
        }
        async computeQueryEmbeddings() {
          bCalls += 1;
          markBStarted();
          await bReleased;
          return [0.2];
        }
        async computeSourceEmbeddings(values: string[]) {
          return values.map(() => [0.2]);
        }
      }

      const writer = await connect(tmpDir.name);
      const embeddingA = new EmbeddingA();
      const schemaA = LanceSchema({
        text: embeddingA.sourceField(new arrow.Utf8()),
        vector: embeddingA.vectorField(),
      });
      await writer.createTable("race", [{ text: "revision a" }], {
        schema: schemaA,
      });
      const reader = await connect(tmpDir.name, {
        readConsistencyInterval: 0,
      });
      const tracked = await reader.openTable("race");
      const query = tracked.search("query");

      const first = query.toArray();
      await aStarted;

      const embeddingB = new EmbeddingB();
      const schemaB = LanceSchema({
        text: embeddingB.sourceField(new arrow.Utf8()),
        vector: embeddingB.vectorField(),
      });
      await writer.createTable("race", [{ text: "revision b" }], {
        mode: "overwrite",
        schema: schemaB,
      });
      const second = query.toArray();
      await bStarted;

      releaseA();
      releaseB();
      await Promise.all([first, second]);
      expect(aCalls).toBe(1);
      expect(bCalls).toBe(1);
    });

    test("stale FTS routing keeps newer vector preparation", async () => {
      let vectorCalls = 0;
      let markVectorStarted!: () => void;
      const vectorStarted = new Promise<void>((resolve) => {
        markVectorStarted = resolve;
      });
      let releaseVector!: () => void;
      const vectorReleased = new Promise<void>((resolve) => {
        releaseVector = resolve;
      });

      @register("stale-fts-race")
      class RaceEmbedding extends EmbeddingFunction<string> {
        ndims() {
          return 1;
        }
        embeddingDataType() {
          return new arrow.Float32();
        }
        async computeQueryEmbeddings() {
          vectorCalls += 1;
          markVectorStarted();
          await vectorReleased;
          return [0.1];
        }
        async computeSourceEmbeddings(values: string[]) {
          return values.map(() => [0.1]);
        }
      }

      const writer = await connect(tmpDir.name);
      const ftsTable = await writer.createTable("stale_fts", [
        { text: "hello", vector: [0.0] },
      ]);
      await ftsTable.createIndex("text", { config: Index.fts() });

      const reader = await connect(tmpDir.name, {
        readConsistencyInterval: 0,
      });
      const tracked = await reader.openTable("stale_fts");
      type Snapshot = {
        schema: () => Promise<Buffer>;
      };
      type NativeWithSnapshot = {
        querySnapshot: () => Promise<Snapshot>;
      };
      const native = (tracked as unknown as { inner: NativeWithSnapshot })
        .inner;
      const querySnapshot = native.querySnapshot.bind(native);
      let snapshotCalls = 0;
      let markStaleSchemaStarted!: () => void;
      const staleSchemaStarted = new Promise<void>((resolve) => {
        markStaleSchemaStarted = resolve;
      });
      let releaseStaleSchema!: () => void;
      const staleSchemaReleased = new Promise<void>((resolve) => {
        releaseStaleSchema = resolve;
      });
      native.querySnapshot = async () => {
        const snapshot = await querySnapshot();
        snapshotCalls += 1;
        if (snapshotCalls === 1) {
          const schema = snapshot.schema.bind(snapshot);
          snapshot.schema = async () => {
            markStaleSchemaStarted();
            await staleSchemaReleased;
            return await schema();
          };
        }
        return snapshot;
      };

      const query = tracked.search("hello");
      const staleFtsExecution = query.toArray();
      await staleSchemaStarted;

      const embedding = new RaceEmbedding();
      const vectorSchema = LanceSchema({
        text: embedding.sourceField(new arrow.Utf8()),
        vector: embedding.vectorField(),
      });
      await writer.createTable("stale_fts", [{ text: "hello" }], {
        mode: "overwrite",
        schema: vectorSchema,
      });

      const vectorExecution = query.toArray();
      await vectorStarted;
      releaseStaleSchema();
      await staleFtsExecution;
      releaseVector();
      await vectorExecution;

      await query.toArray();
      expect(vectorCalls).toBe(1);
    });

    test("tokenizes FTS queries by column or index name", async () => {
      const db = await connect(tmpDir.name);
      const data = [
        {
          text: "Running in cafés",
          japanese: "Hello, こんにちは世界!",
          vector: [0.1, 0.2, 0.3],
        },
      ];
      const table = await db.createTable("test", data);
      await table.createIndex("text", {
        config: Index.fts({ baseTokenizer: "simple" }),
      });
      await table.createIndex("japanese", {
        config: Index.fts({
          baseTokenizer: "icu",
          stem: false,
          removeStopWords: false,
        }),
        name: "japanese_icu_idx",
      });

      await expect(table.tokenize("hello", {} as never)).rejects.toThrow(
        "Specify exactly one",
      );
      await expect(
        table.tokenize("hello", {
          column: "text",
          indexName: "text_idx",
        } as never),
      ).rejects.toThrow("Specify exactly one");

      const simpleTokens = await table.tokenize("Running in cafés", {
        column: "text",
      });
      expect(simpleTokens).toEqual([
        { text: "run", position: 0 },
        { text: "cafe", position: 2 },
      ]);

      const icuTokens = await table.tokenize("Hello, こんにちは世界!", {
        indexName: "japanese_icu_idx",
      });
      expect(icuTokens).toEqual([
        { text: "hello", position: 0 },
        { text: "こんにちは", position: 1 },
        { text: "世界", position: 2 },
      ]);

      const directSimpleTokens = await tokenize("Running in cafés", {
        baseTokenizer: "simple",
      });
      expect(directSimpleTokens).toEqual([
        { text: "run", position: 0 },
        { text: "cafe", position: 2 },
      ]);

      const directIcuTokens = await tokenize("Hello, こんにちは世界!", {
        baseTokenizer: "icu",
        stem: false,
        removeStopWords: false,
      });
      expect(directIcuTokens).toEqual([
        { text: "hello", position: 0 },
        { text: "こんにちは", position: 1 },
        { text: "世界", position: 2 },
      ]);
    });

    test("full text search fast search", async () => {
      const db = await connect(tmpDir.name);
      const data = [{ text: "hello world", vector: [0.1, 0.2, 0.3], id: 1 }];
      const table = await db.createTable("test", data);
      await table.createIndex("text", {
        config: Index.fts(),
      });

      // Insert unindexed data after creating the index.
      await table.add([{ text: "xyz", vector: [0.4, 0.5, 0.6], id: 2 }]);

      const withFlatSearch = await table
        .search("xyz", "fts")
        .limit(10)
        .toArray();
      expect(withFlatSearch.length).toBeGreaterThan(0);

      const fastSearchResults = await table
        .search("xyz", "fts")
        .fastSearch()
        .limit(10)
        .toArray();
      expect(fastSearchResults.length).toBe(0);

      const nearestToTextFastSearch = await table
        .query()
        .nearestToText("xyz")
        .fastSearch()
        .limit(10)
        .toArray();
      expect(nearestToTextFastSearch.length).toBe(0);

      // fastSearch should be chainable with other methods.
      const chainedFastSearch = await table
        .search("xyz", "fts")
        .fastSearch()
        .select(["text"])
        .limit(5)
        .toArray();
      expect(chainedFastSearch.length).toBe(0);

      await table.optimize();

      const indexedFastSearch = await table
        .search("xyz", "fts")
        .fastSearch()
        .limit(10)
        .toArray();
      expect(indexedFastSearch.length).toBeGreaterThan(0);

      const indexedNearestToTextFastSearch = await table
        .query()
        .nearestToText("xyz")
        .fastSearch()
        .limit(10)
        .toArray();
      expect(indexedNearestToTextFastSearch.length).toBeGreaterThan(0);
    });

    test("prewarm full text search index", async () => {
      const db = await connect(tmpDir.name);
      const data = [
        { text: ["lance database", "the", "search"], vector: [0.1, 0.2, 0.3] },
        { text: ["lance database"], vector: [0.4, 0.5, 0.6] },
        { text: ["lance", "search"], vector: [0.7, 0.8, 0.9] },
        { text: ["database", "search"], vector: [1.0, 1.1, 1.2] },
        { text: ["unrelated", "doc"], vector: [1.3, 1.4, 1.5] },
      ];
      const table = await db.createTable("test", data);
      await table.createIndex("text", {
        config: Index.fts(),
      });

      // For the moment, we just confirm we can call prewarmIndex without error
      // and still search it afterwards
      await table.prewarmIndex("text_idx");

      const results = await table.search("lance").toArray();
      expect(results.length).toBe(3);
    });

    test("prewarmData errors on local tables", async () => {
      const db = await connect(tmpDir.name);
      const data = [
        { text: "alpha", vector: [0.1, 0.2, 0.3] },
        { text: "beta", vector: [0.4, 0.5, 0.6] },
      ];
      const table = await db.createTable("prewarm_data_test", data);

      await expect(table.prewarmData()).rejects.toThrow(
        "only supported on remote tables",
      );
      await expect(table.prewarmData(["text"])).rejects.toThrow(
        "only supported on remote tables",
      );
      await expect(
        table.prewarmData({
          columns: ["text"],
          filter: "text = 'alpha'",
          concurrency: 2,
        }),
      ).rejects.toThrow("only supported on remote tables");
    });

    test("prewarmData preserves argument forms and returns after submission", async () => {
      const db = await connect(tmpDir.name);
      const table = await db.createTable("prewarm_submission", [{ id: 1 }]);
      const wait = jest.fn();
      const submit = jest
        .spyOn(table, "prewarmDataAsync")
        .mockResolvedValue({ wait } as unknown as Awaited<
          ReturnType<Table["prewarmDataAsync"]>
        >);
      const options = { columns: ["id"], filter: "id > 0", concurrency: 2 };
      try {
        await expect(table.prewarmData(options)).resolves.toBeUndefined();
        expect(submit).toHaveBeenLastCalledWith(options);
        await expect(table.prewarmData(["id"])).resolves.toBeUndefined();
        expect(submit).toHaveBeenLastCalledWith({ columns: ["id"] });
        await expect(table.prewarmData([])).resolves.toBeUndefined();
        expect(submit).toHaveBeenLastCalledWith({ columns: [] });
        await expect(table.prewarmData()).resolves.toBeUndefined();
        expect(submit).toHaveBeenLastCalledWith(undefined);
        expect(wait).not.toHaveBeenCalled();
      } finally {
        submit.mockRestore();
      }
    });

    test("prewarmData validates options before submission", async () => {
      const db = await connect(tmpDir.name);
      const table = await db.createTable("prewarm_options", [{ id: 1 }]);
      await expect(
        table.prewarmData({ unsupported: 1 } as never),
      ).rejects.toThrow("Unsupported data prewarm option: unsupported");
      for (const concurrency of [
        0,
        -1,
        1.5,
        Number.NaN,
        Number.POSITIVE_INFINITY,
        4294967296,
      ]) {
        await expect(table.prewarmData({ concurrency })).rejects.toThrow(
          "concurrency must be an integer",
        );
      }
    });

    test("explainPrewarmData validates options and rejects Embedded tables", async () => {
      const db = await connect(tmp.dirSync().name);
      const table = await db.createTable("preview", [{ id: 1 }]);
      await expect(table.explainPrewarmData()).rejects.toThrow(
        "only supported on remote tables",
      );
      await expect(
        table.explainPrewarmData({ filter: "id > $1", parameters: [1] }),
      ).rejects.toThrow("only supported on remote tables");
      await expect(
        table.explainPrewarmData({ unsupported: true } as never),
      ).rejects.toThrow("Unsupported data prewarm option");
      for (const concurrency of [
        0,
        -1,
        1.5,
        Number.NaN,
        Number.POSITIVE_INFINITY,
        2 ** 32,
      ]) {
        await expect(table.explainPrewarmData({ concurrency })).rejects.toThrow(
          "concurrency",
        );
      }
    });

    test("prewarmDataAsync validates options and rejects local tables", async () => {
      const db = await connect(tmpDir.name);
      const table = await db.createTable("prewarm_job", [{ id: 1 }]);
      await expect(table.prewarmDataAsync()).rejects.toThrow(
        "only supported on remote tables",
      );
      await expect(
        table.prewarmDataAsync({
          columns: ["id"],
          filter: "id > $1",
          concurrency: 2,
          parameters: [1],
        }),
      ).rejects.toThrow("only supported on remote tables");
      await expect(
        table.prewarmDataAsync({ unsupported: 1 } as never),
      ).rejects.toThrow("Unsupported data prewarm option: unsupported");
      for (const concurrency of [
        0,
        -1,
        1.5,
        Number.NaN,
        Number.POSITIVE_INFINITY,
        4294967296,
      ]) {
        await expect(table.prewarmDataAsync({ concurrency })).rejects.toThrow(
          "concurrency must be an integer",
        );
      }
    });

    test("full text index on list", async () => {
      const db = await connect(tmpDir.name);
      const data = [
        { text: ["lance database", "the", "search"], vector: [0.1, 0.2, 0.3] },
        { text: ["lance database"], vector: [0.4, 0.5, 0.6] },
        { text: ["lance", "search"], vector: [0.7, 0.8, 0.9] },
        { text: ["database", "search"], vector: [1.0, 1.1, 1.2] },
        { text: ["unrelated", "doc"], vector: [1.3, 1.4, 1.5] },
      ];
      const table = await db.createTable("test", data);
      await table.createIndex("text", {
        config: Index.fts({
          withPosition: true,
        }),
      });

      const results = await table.search("lance").toArray();
      expect(results.length).toBe(3);

      const results2 = await table.search('"lance database"').toArray();
      expect(results2.length).toBe(2);
    });

    test("selects row or passage hits on the same FTS column", async () => {
      const db = await connect(tmpDir.name);
      const table = await db.createTable("passages", [
        { text: ["alpha beta", "other", "alpha beta"] },
      ]);
      await table.createIndex("text", {
        config: Index.fts({ withPosition: true }),
      });
      await table.createIndex("text", {
        config: Index.fts({
          withPosition: true,
          documentGranularity: "list_element",
        }),
      });

      for (const QueryType of [MatchQuery, PhraseQuery]) {
        const rows = await table
          .search(
            new QueryType("alpha beta", "text", { documentGranularity: "row" }),
          )
          .toArrow();
        expect(rows.numRows).toBe(1);
        expect(rows.getChild("_doc_index")).toBeNull();

        const passages = await table
          .search(
            new QueryType("alpha beta", "text", {
              documentGranularity: "list_element",
            }),
          )
          .toArrow();
        const coordinates = passages.getChild("_doc_index");
        expect(coordinates).not.toBeNull();
        expect(passages.numRows).toBe(2);
        expect(
          Array.from(coordinates!, (coord) => Array.from(coord)).sort(),
        ).toEqual([[0], [2]]);
      }
    });

    test("full text search without positions", async () => {
      const db = await connect(tmpDir.name);
      const data = [
        { text: "hello world", vector: [0.1, 0.2, 0.3] },
        { text: "goodbye world", vector: [0.4, 0.5, 0.6] },
      ];
      const table = await db.createTable("test", data);
      await table.createIndex("text", {
        config: Index.fts({ withPosition: false }),
      });

      const results = await table.search("hello").toArray();
      expect(results[0].text).toBe(data[0].text);

      const results2 = await table
        .search(new MatchQuery("hello world", "text"))
        .toArray();
      expect(results2.length).toBe(2);

      const results3 = await table
        .search(
          new MatchQuery("hello world", "text", { operator: Operator.And }),
        )
        .toArray();
      expect(results3.length).toBe(1);
    });

    test("full text search with custom posting block size", async () => {
      const db = await connect(tmpDir.name);
      const data = [
        { text: "hello world", vector: [0.1, 0.2, 0.3] },
        { text: "goodbye world", vector: [0.4, 0.5, 0.6] },
      ];
      const table = await db.createTable("test", data);
      await table.createIndex("text", {
        config: Index.fts({ blockSize: 256 }),
      });

      const index = (await table.listIndices()).find(
        (index) => index.indexType === "FTS",
      );
      expect(index?.indexVersion).toBe(3);
      expect(
        (index?.indexDetails as Record<string, unknown>)["block_size"],
      ).toBe(256);

      const results = await table.search("hello").toArray();
      expect(results[0].text).toBe(data[0].text);
    });

    test("rejects invalid full text posting block size", () => {
      expect(() => Index.fts({ blockSize: 129 as 128 | 256 })).toThrow(
        "128 or 256",
      );
    });

    test.each(["Klingon", "english"])(
      "rejects unsupported full text language %s with a catchable error",
      (language) => {
        expect(() => Index.fts({ language })).toThrow(
          new Error(
            `LanceDB does not support the requested language: '${language}'`,
          ),
        );
      },
    );

    test("full text search with a supported language", async () => {
      const db = await connect(tmpDir.name);
      const table = await db.createTable("test", [{ text: "running" }]);
      await table.createIndex("text", {
        config: Index.fts({ language: "English", stem: true }),
      });

      const results = await table.search("run").toArray();
      expect(results.map((row) => row.text)).toEqual(["running"]);
    });

    test("full text search without lowercase", async () => {
      const db = await connect(tmpDir.name);
      const data = [
        { text: "hello world", vector: [0.1, 0.2, 0.3] },
        { text: "Hello World", vector: [0.4, 0.5, 0.6] },
      ];
      const table = await db.createTable("test", data);
      await table.createIndex("text", {
        config: Index.fts({ withPosition: false }),
      });
      const results = await table.search("hello").toArray();
      expect(results.length).toBe(2);

      await table.createIndex("text", {
        config: Index.fts({ withPosition: false, lowercase: false }),
      });
      const results2 = await table.search("hello").toArray();
      expect(results2.length).toBe(1);
    });

    test("full text search phrase query", async () => {
      const db = await connect(tmpDir.name);
      const data = [
        { text: "hello world", vector: [0.1, 0.2, 0.3] },
        { text: "goodbye world", vector: [0.4, 0.5, 0.6] },
      ];
      const table = await db.createTable("test", data);
      await table.createIndex("text", {
        config: Index.fts({
          withPosition: true,
        }),
      });

      const results = await table.search("world").toArray();
      expect(results.length).toBe(2);
      const phraseResults = await table.search('"hello world"').toArray();
      expect(phraseResults.length).toBe(1);
      const phraseResults2 = await table
        .search(new PhraseQuery("hello world", "text"))
        .toArray();
      expect(phraseResults2.length).toBe(1);
    });

    test("full text search checks columns against a structured query", async () => {
      const db = await connect(tmpDir.name);
      const data = [
        { title: "apple", body: "banana", vector: [0.1, 0.2, 0.3] },
        { title: "banana", body: "apple", vector: [0.4, 0.5, 0.6] },
      ];
      const table = await db.createTable("test", data);
      await table.createIndex("title", { config: Index.fts() });
      await table.createIndex("body", { config: Index.fts() });
      const query = new MatchQuery("apple", "title");

      const matching = await table.search(query, "fts", "title").toArray();
      expect(matching.map((row) => row.title)).toEqual(["apple"]);

      expect(() => table.search(query, "fts", "body")).toThrow(
        /Conflicting columns/,
      );
      expect(() => table.search(query, "auto", ["body"])).toThrow(
        /Conflicting columns/,
      );
      expect(() => table.query().nearestToText(query, ["body"])).toThrow(
        /Conflicting columns/,
      );
      expect(() =>
        table.search(new PhraseQuery("apple", "title"), "fts", [
          "title",
          "body",
        ]),
      ).toThrow(/Conflicting columns/);
    });

    test("full text search fuzzy query", async () => {
      const db = await connect(tmpDir.name);
      const data = [
        { text: "fa", vector: [0.1, 0.2, 0.3] },
        { text: "fo", vector: [0.4, 0.5, 0.6] }, // spellchecker:disable-line
        { text: "fob", vector: [0.4, 0.5, 0.6] },
        { text: "focus", vector: [0.4, 0.5, 0.6] },
        { text: "foo", vector: [0.4, 0.5, 0.6] },
        { text: "food", vector: [0.4, 0.5, 0.6] },
        { text: "foul", vector: [0.4, 0.5, 0.6] },
      ];
      const table = await db.createTable("test", data);
      await table.createIndex("text", {
        config: Index.fts(),
      });

      const results = await table
        .search(new MatchQuery("foo", "text"))
        .toArray();
      expect(results.length).toBe(1);
      expect(results[0].text).toBe("foo");

      const fuzzyResults = await table
        .search(new MatchQuery("foo", "text", { fuzziness: 1 }))
        .toArray();
      expect(fuzzyResults.length).toBe(4);
      const resultSet = new Set(fuzzyResults.map((r) => r.text));
      expect(resultSet.has("foo")).toBe(true);
      expect(resultSet.has("fob")).toBe(true);
      expect(resultSet.has("fo")).toBe(true); // spellchecker:disable-line
      expect(resultSet.has("food")).toBe(true);

      const prefixResults = await table
        .search(
          new MatchQuery("foo", "text", { fuzziness: 3, prefixLength: 3 }),
        )
        .toArray();
      expect(prefixResults.length).toBe(2);
      const resultSet2 = new Set(prefixResults.map((r) => r.text));
      expect(resultSet2.has("foo")).toBe(true);
      expect(resultSet2.has("food")).toBe(true);
    });

    test("full text search boolean query", async () => {
      const db = await connect(tmpDir.name);
      const data = [
        { text: "The cat and dog are playing" },
        { text: "The cat is sleeping" },
        { text: "The dog is barking" },
        { text: "The dog chases the cat" },
      ];
      const table = await db.createTable("test", data);
      await table.createIndex("text", {
        config: Index.fts({ withPosition: false }),
      });

      const shouldResults = await table
        .search(
          new BooleanQuery([
            [Occur.Should, new MatchQuery("cat", "text")],
            [Occur.Should, new MatchQuery("dog", "text")],
          ]),
        )
        .toArray();
      expect(shouldResults.length).toBe(4);

      const mustResults = await table
        .search(
          new BooleanQuery([
            [Occur.Must, new MatchQuery("cat", "text")],
            [Occur.Must, new MatchQuery("dog", "text")],
          ]),
        )
        .toArray();
      expect(mustResults.length).toBe(2);

      const mustNotResults = await table
        .search(
          new BooleanQuery([
            [Occur.Must, new MatchQuery("cat", "text")],
            [Occur.MustNot, new MatchQuery("dog", "text")],
          ]),
        )
        .toArray();
      expect(mustNotResults.length).toBe(1);
    });

    test("full text search code tokenizer", async () => {
      const db = await connect(tmpDir.name);
      const table = await db.createTable("test", [
        { id: 1, text: "def getUserName(user_id): return user_id" },
        { id: 2, text: "def parseFile(file_path): return file_path" },
      ]);
      await table.createIndex("text", {
        config: Index.fts({ baseTokenizer: "code" }),
      });

      const results = await table.search("getUserName", "fts").toArray();
      expect(results.map((row) => row.id)).toEqual([1]);
    });

    test("full text search ngram", async () => {
      const db = await connect(tmpDir.name);
      const data = [
        { text: "hello world", vector: [0.1, 0.2, 0.3] },
        { text: "lance database", vector: [0.4, 0.5, 0.6] },
        { text: "lance is cool", vector: [0.7, 0.8, 0.9] },
      ];
      const table = await db.createTable("test", data);
      await table.createIndex("text", {
        config: Index.fts({ baseTokenizer: "ngram" }),
      });

      const results = await table.search("lan").toArray();
      expect(results.length).toBe(2);
      const resultSet = new Set(results.map((r) => r.text));
      expect(resultSet.has("lance database")).toBe(true);
      expect(resultSet.has("lance is cool")).toBe(true);

      const results2 = await table.search("nce").toArray(); // spellchecker:disable-line
      expect(results2.length).toBe(2);
      const resultSet2 = new Set(results2.map((r) => r.text));
      expect(resultSet2.has("lance database")).toBe(true);
      expect(resultSet2.has("lance is cool")).toBe(true);

      // the default min_ngram_length is 3, so "la" should not match
      const results3 = await table.search("la").toArray();
      expect(results3.length).toBe(0);

      // test setting min_ngram_length and prefix_only
      await table.createIndex("text", {
        config: Index.fts({
          baseTokenizer: "ngram",
          ngramMinLength: 2,
          prefixOnly: true,
        }),
        replace: true,
      });

      const results4 = await table.search("lan").toArray();
      expect(results4.length).toBe(2);
      const resultSet4 = new Set(results4.map((r) => r.text));
      expect(resultSet4.has("lance database")).toBe(true);
      expect(resultSet4.has("lance is cool")).toBe(true);

      const results5 = await table.search("nce").toArray(); // spellchecker:disable-line
      expect(results5.length).toBe(0);

      const results6 = await table.search("la").toArray();
      expect(results6.length).toBe(2);
      const resultSet6 = new Set(results6.map((r) => r.text));
      expect(resultSet6.has("lance database")).toBe(true);
      expect(resultSet6.has("lance is cool")).toBe(true);
    });

    test.each([
      [0.4, 0.5, 0.599], // number[]
      Float32Array.of(0.4, 0.5, 0.599), // Float32Array
      Float64Array.of(0.4, 0.5, 0.599), // Float64Array
    ])("can search using vectorlike datatypes", async (vectorlike) => {
      const db = await connect(tmpDir.name);
      const data = [
        { text: "hello world", vector: [0.1, 0.2, 0.3] },
        { text: "goodbye world", vector: [0.4, 0.5, 0.6] },
      ];
      const table = await db.createTable("test", data);

      // biome-ignore lint/suspicious/noExplicitAny: test
      const results: any[] = await table.search(vectorlike).toArray();

      expect(results.length).toBe(2);
      expect(results[0].text).toBe(data[1].text);
    });
  },
);

test("tokenize supports custom stop words", async () => {
  const tokens = await tokenize("the lance data", {
    stem: false,
    removeStopWords: true,
    customStopWords: ["lance"],
  });
  expect(tokens.map((token) => token.text)).toEqual(["the", "data"]);
});

test("the native tokenizer returns its result asynchronously", async () => {
  await expect(nativeTokenize("Hello")).resolves.toEqual([
    { text: "hello", position: 0 },
  ]);
});

describe("when calling explainPlan", () => {
  let tmpDir: tmp.DirResult;
  let table: Table;
  let queryVec: number[];
  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const con = await connect(tmpDir.name);
    table = await con.createTable("vectors", [{ id: 1, vector: [0.1, 0.2] }]);
  });

  afterEach(() => {
    tmpDir.removeCallback();
  });

  it("retrieves query plan", async () => {
    queryVec = Array(2)
      .fill(1)
      .map(() => Math.random());
    const plan = await table.query().nearestTo(queryVec).explainPlan(true);

    expect(plan).toMatch("KNN");
  });
});

describe("when calling analyzePlan", () => {
  let tmpDir: tmp.DirResult;
  let table: Table;
  let queryVec: number[];
  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const con = await connect(tmpDir.name);
    table = await con.createTable("vectors", [{ id: 1, vector: [1.1, 0.9] }]);
  });

  afterEach(() => {
    tmpDir.removeCallback();
  });

  it("retrieves runtime metrics", async () => {
    queryVec = Array(2)
      .fill(1)
      .map(() => Math.random());
    const plan = await table.query().nearestTo(queryVec).analyzePlan();
    expect(plan).toMatch("AnalyzeExec");

    const fullPlan = await table
      .query()
      .nearestTo(queryVec)
      .analyzePlan("full");
    expect(fullPlan).toMatch("AnalyzeExec");
  });
});

describe("column name options", () => {
  let tmpDir: tmp.DirResult;
  let table: Table;
  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const con = await connect(tmpDir.name);
    table = await con.createTable("vectors", [
      { camelCase: 1, vector: [0.1, 0.2] },
    ]);
  });

  test("can select columns with different names", async () => {
    const results = await table.query().select(["camelCase"]).toArray();
    expect(results[0].camelCase).toBe(1);
  });

  test("can filter on columns with different names", async () => {
    const results = await table.query().where("`camelCase` = 1").toArray();
    expect(results[0].camelCase).toBe(1);
  });

  test("can filter on an unquoted camelCase column", async () => {
    const results = await table.query().where("camelCase = 1").toArray();
    expect(results[0].camelCase).toBe(1);
  });

  test("can update and delete by camelCase column", async () => {
    await table.update({ where: "camelCase = 1", values: { camelCase: 2 } });
    expect(await table.query().where("camelCase = 2").toArray()).toHaveLength(
      1,
    );
    await table.delete("camelCase = 2");
    expect(await table.countRows()).toBe(0);
  });

  test("can mergeInsert on a camelCase join key", async () => {
    await table
      .mergeInsert("camelCase")
      .whenMatchedUpdateAll()
      .whenNotMatchedInsertAll()
      .execute([
        { camelCase: 1, vector: [0.3, 0.4] },
        { camelCase: 5, vector: [0.5, 0.6] },
      ]);
    expect(await table.countRows()).toBe(2);
    const inserted = await table.query().where("camelCase = 5").toArray();
    expect(inserted).toHaveLength(1);
  });

  test("can reference a camelCase column in addColumns sql", async () => {
    await table.addColumns([{ name: "doubled", valueSql: "camelCase * 2" }]);
    const results = await table.query().select(["doubled"]).toArray();
    expect(results[0].doubled).toBe(2);
  });

  test("can createIndex on a camelCase column", async () => {
    await table.createIndex("camelCase");
  });

  test("can make multiple vector queries in one go", async () => {
    const results = await table
      .query()
      .nearestTo([0.1, 0.2])
      .addQueryVector([0.1, 0.2])
      .limit(1)
      .toArray();
    console.log(results);
    expect(results.length).toBe(2);
    results.sort((a, b) => a.query_index - b.query_index);
    expect(results[0].query_index).toBe(0);
    expect(results[1].query_index).toBe(1);
  });

  test("observes promised additional vectors while the query is pending", async () => {
    const initialVector = new Promise<number[]>(() => undefined);
    const query = table.query().nearestTo(initialVector);
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => unhandled.push(reason);
    process.on("unhandledRejection", onUnhandled);

    try {
      query.addQueryVector(Promise.reject(new Error("extra vector failed")));
      await new Promise<void>((resolve) => setImmediate(resolve));
      expect(unhandled).toEqual([]);

      const rejectedQuery = table
        .query()
        .nearestTo([0.1, 0.2])
        .addQueryVector(Promise.reject(new Error("consumed vector failed")));
      await expect(rejectedQuery.toArray()).rejects.toThrow(
        "consumed vector failed",
      );
    } finally {
      process.off("unhandledRejection", onUnhandled);
    }
  });

  test("index and search multivectors", async () => {
    const db = await connect(tmpDir.name);
    const data = [];
    // generate 512 random multivectors
    for (let i = 0; i < 256; i++) {
      data.push({
        multivector: Array.from({ length: 10 }, () =>
          Array(2).fill(Math.random()),
        ),
      });
    }
    const table = await db.createTable("multivectors", data, {
      schema: new Schema([
        new Field(
          "multivector",
          new List(
            new Field(
              "item",
              new FixedSizeList(2, new Field("item", new Float32())),
            ),
          ),
        ),
      ]),
    });

    const results = await table.search(data[0].multivector).limit(10).toArray();
    expect(results.length).toBe(10);

    await table.createIndex("multivector", {
      config: Index.ivfPq({ numPartitions: 2, distanceType: "cosine" }),
    });

    const results2 = await table
      .search(data[0].multivector)
      .limit(10)
      .toArray();
    expect(results2.length).toBe(10);
  }, 30_000);
});

describe("when creating an empty table", () => {
  let con: Connection;
  beforeEach(async () => {
    const tmpDir = tmp.dirSync({ unsafeCleanup: true });
    con = await connect(tmpDir.name);
  });
  afterEach(() => {
    con.close();
  });

  it("can create an empty table from an arrow Schema", async () => {
    const schema = new Schema([
      new Field("id", new Int64()),
      new Field("vector", new Float64()),
    ]);
    const table = await con.createEmptyTable("test", schema);
    const actualSchema = await table.schema();
    expect(actualSchema.fields[0].type.typeId).toBe(Type.Int);
    expect((actualSchema.fields[0].type as Int64).bitWidth).toBe(64);
    expect(actualSchema.fields[1].type.typeId).toBe(Type.Float);
    expect((actualSchema.fields[1].type as Float64).precision).toBe(2);
  });

  it("can add and query JSON data", async () => {
    const schema = new Schema([
      new Field("id", new Int32(), true),
      makeJsonField("meta"),
    ]);
    const table = await con.createEmptyTable("json", schema);
    const meta = JSON.stringify({ nested: { value: 1 } });

    await table.add([{ id: 1, meta }]);

    const rows = await table.query().toArray();
    expect(rows).toHaveLength(1);
    expect(rows[0].id).toBe(1);
    expect(rows[0].meta).toBe(meta);

    const parsedRows = await table.query().toArray({ parseJson: true });
    expect(parsedRows).toEqual([{ id: 1, meta: { nested: { value: 1 } } }]);
  });

  it("parses JSON fields inside structs on the host Arrow version", async () => {
    const schema = new Schema([
      new Field(
        "nested",
        new Struct([makeJsonField("payload"), new Field("label", new Utf8())]),
      ),
    ]);
    const table = await con.createEmptyTable("json_struct", schema);
    const json = '{"value":1}';
    await table.add([{ nested: { payload: json, label: json } }]);

    const [raw] = await table.query().toArray({ parseJson: false });
    expect(raw.nested.payload).toBe(json);
    const [parsed] = await table.query().toArray({ parseJson: true });
    expect(parsed.nested).toEqual({ payload: { value: 1 }, label: json });
  });

  it("parses JSON columns whose names match prototype properties", async () => {
    const details = new Struct([
      makeJsonField("meta"),
      new Field("toString", new Utf8(), true),
    ]);
    const schema = new Schema([
      makeJsonField("toJSON"),
      makeJsonField("constructor"),
      makeJsonField("__proto__"),
      new Field("details", details, true),
    ]);
    const row: Record<string, unknown> = {
      toJSON: '{"a":1}',
      constructor: '{"b":2}',
      ["__proto__"]: '{"c":3}',
      details: { meta: '{"ok":true}', toString: "inner" },
    };
    const table = await con.createTable("json_proto", [row], { schema });
    const [parsed] = await table.query().toArray({ parseJson: true });
    expect(parsed.toJSON).toEqual({ a: 1 });
    expect(parsed.constructor).toEqual({ b: 2 });
    expect(Object.hasOwn(parsed, "__proto__")).toBe(true);
    expect(parsed.__proto__).toEqual({ c: 3 });
    expect(Object.getPrototypeOf(parsed)).toBe(Object.prototype);
    expect(parsed.details).toEqual({ meta: { ok: true }, toString: "inner" });
    expect(() => JSON.stringify(parsed)).not.toThrow();
  });

  it("preserves non-JSON maps when parsing JSON columns", async () => {
    const schema = new Schema([
      new Field(
        "attributes",
        new Map_<Utf8, Utf8>(
          new Field(
            "entries",
            new Struct<{ key: Utf8; value: Utf8 }>([
              new Field("key", new Utf8(), false),
              new Field("value", new Utf8(), true),
            ]),
            false,
          ),
        ),
      ),
    ]);
    const table = await con.createEmptyTable("map", schema);
    await table.add([{ attributes: new Map([["key", "value"]]) }]);

    const defaultRows = await table.query().toArray();
    const rows = await table.query().toArray({ parseJson: true });
    expect(rows[0].attributes.toArray()).toEqual(
      defaultRows[0].attributes.toArray(),
    );
  });

  it("parses JSON values inside map columns", async () => {
    const schema = new Schema([
      new Field(
        "attributes",
        new Map_<Utf8, Utf8>(
          new Field(
            "entries",
            new Struct<{ key: Utf8; value: Utf8 }>([
              new Field("key", new Utf8(), false),
              makeJsonField("value"),
            ]),
            false,
          ),
        ),
      ),
    ]);
    const table = await con.createEmptyTable("json_map", schema);
    await table.add([{ attributes: new Map([["key", '{"nested":true}']]) }]);

    const [defaultRow] = await table.query().toArray();
    expect(defaultRow.attributes.toArray()).toEqual(['{"nested":true}']);

    const [parsedRow] = await table.query().toArray({ parseJson: true });
    expect(parsedRow.attributes).toBeInstanceOf(Map);
    expect(parsedRow.attributes.get("key")).toEqual({ nested: true });
  });

  it("preserves vectors and parses JSON values nested in lists", async () => {
    const schema = new Schema([
      new Field(
        "vector",
        new FixedSizeList(2, new Field("item", new Float32())),
      ),
      new Field("items", new List(makeJsonField("item"))),
      makeJsonField("metadata"),
    ]);
    const table = await con.createEmptyTable("json_with_vector", schema);
    await table.add([
      {
        vector: [1, 2],
        items: ['{"nested":true}'],
        metadata: '{"value":1}',
      },
    ]);

    const [row] = await table.query().toArray({ parseJson: true });
    expect(row.metadata).toEqual({ value: 1 });
    expect(row.vector.toArray()).toEqual(new Float32Array([1, 2]));
    expect(row.items).toEqual([{ nested: true }]);
  });

  it("can create an empty table from schema that specifies field types by name", async () => {
    const schemaLike = {
      fields: [
        {
          name: "id",
          type: "int64",
          nullable: true,
        },
        {
          name: "vector",
          type: "float64",
          nullable: true,
        },
      ],
      metadata: new Map(),
      names: ["id", "vector"],
    } satisfies SchemaLike;
    const table = await con.createEmptyTable("test", schemaLike);
    const actualSchema = await table.schema();
    expect(actualSchema.fields[0].type.typeId).toBe(Type.Int);
    expect((actualSchema.fields[0].type as Int64).bitWidth).toBe(64);
    expect(actualSchema.fields[1].type.typeId).toBe(Type.Float);
    expect((actualSchema.fields[1].type as Float64).precision).toBe(2);
  });
});

// Ensure we can create float32 arrays without using Arrow
// by utilizing native JS TypedArray support
//
// https://github.com/lancedb/lancedb/issues/3115
describe("when creating a table with Float32Array vectors", () => {
  let tmpDir: tmp.DirResult;
  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => {
    tmpDir.removeCallback();
  });

  it("should persist Float32Array as FixedSizeList<Float32> in the LanceDB schema", async () => {
    const db = await connect(tmpDir.name);
    const table = await db.createTable("test", [
      { id: "a", vector: new Float32Array([0.1, 0.2, 0.3]) },
      { id: "b", vector: new Float32Array([0.4, 0.5, 0.6]) },
    ]);

    const schema = await table.schema();
    const vectorField = schema.fields.find((f) => f.name === "vector");
    expect(vectorField).toBeDefined();
    expect(vectorField!.type).toBeInstanceOf(FixedSizeList);

    const fsl = vectorField!.type as FixedSizeList;
    expect(fsl.listSize).toBe(3);
    expect(fsl.children[0].type.typeId).toBe(Type.Float);
    // precision: HALF=0, SINGLE=1, DOUBLE=2
    expect((fsl.children[0].type as Float32).precision).toBe(1);
  });

  type Float16View = ArrayBufferView &
    ArrayLike<number> & {
      readonly [Symbol.toStringTag]: "Float16Array";
      subarray(begin?: number, end?: number): Float16View;
    };
  type Float16Ctor = new (values: number | ArrayLike<number>) => Float16View;
  const globalFloat16 = (globalThis as Record<string, unknown>).Float16Array;
  const float16ArrayCtor = globalFloat16 as Float16Ctor | undefined;
  const f16it = typeof float16ArrayCtor === "function" ? it : it.skip;

  f16it(
    "should infer and round-trip Float16Array vectors, subarrays, nulls, lists, and structs",
    async () => {
      const ctor = float16ArrayCtor!;
      const backing = new ctor([99, 1.5, -2.5, 0.25, 2 ** -14, -99]);
      const sub1 = backing.subarray(1, 3);
      const sub2 = backing.subarray(3, 5);

      const db = await connect(tmpDir.name);
      const table = await db.createTable("test_f16", [
        { id: 1, vector: null, mv: null, meta: null },
        { id: 2, vector: sub1, mv: [sub1, sub2], meta: { vec: sub1 } },
        {
          id: 3,
          vector: new ctor([65504, 2 ** -24]),
          mv: [sub2, null],
          meta: { vec: null },
        },
      ]);
      await table.add([
        { id: 4, vector: new ctor([-0, 0]), mv: [], meta: { vec: sub2 } },
      ]);

      const reopened = await db.openTable("test_f16");
      const schema = await reopened.schema();
      const isHalfFloat = (t: arrow.DataType | undefined) =>
        arrow.DataType.isFloat(t) && t.precision === arrow.Precision.HALF;

      const vecField = schema.fields.find((f) => f.name === "vector");
      expect(vecField?.type).toBeInstanceOf(FixedSizeList);
      const vecType = vecField!.type as FixedSizeList;
      expect(vecType.listSize).toBe(2);
      expect(isHalfFloat(vecType.children[0].type)).toBe(true);

      const mvField = schema.fields.find((f) => f.name === "mv");
      expect(arrow.DataType.isList(mvField?.type)).toBe(true);
      const mvInner = (mvField!.type as List).children[0].type;
      expect(mvInner).toBeInstanceOf(FixedSizeList);
      expect(isHalfFloat((mvInner as FixedSizeList).children[0].type)).toBe(
        true,
      );

      const metaField = schema.fields.find((f) => f.name === "meta");
      expect(arrow.DataType.isStruct(metaField?.type)).toBe(true);
      const metaVec = (metaField!.type as Struct).children[0].type;
      expect(metaVec).toBeInstanceOf(FixedSizeList);
      expect(isHalfFloat((metaVec as FixedSizeList).children[0].type)).toBe(
        true,
      );

      const rows = (await reopened.query().toArray()).sort(
        (a, b) => a.id - b.id,
      );
      expect(rows.length).toBe(4);
      expect(rows[0].vector).toBeNull();
      expect(rows[0].mv).toBeNull();
      expect(rows[0].meta).toBeNull();

      expect(Array.from(rows[1].vector)).toEqual([1.5, -2.5]);
      expect(
        [...rows[1].mv].map((v: Iterable<number>) => Array.from(v)),
      ).toEqual([
        [1.5, -2.5],
        [0.25, 2 ** -14],
      ]);
      expect(Array.from(rows[1].meta.vec)).toEqual([1.5, -2.5]);

      expect(Array.from(rows[2].vector)).toEqual([65504, 2 ** -24]);
      expect(
        [...rows[2].mv].map((v: Iterable<number> | null) =>
          v === null ? null : Array.from(v),
        ),
      ).toEqual([[0.25, 2 ** -14], null]);
      expect(rows[2].meta.vec).toBeNull();

      const row4Vec = Array.from(rows[3].vector) as number[];
      expect(Object.is(row4Vec[0], -0)).toBe(true);
      expect(Object.is(row4Vec[1], 0)).toBe(true);
      expect([...rows[3].mv]).toEqual([]);
      expect(Array.from(rows[3].meta.vec)).toEqual([0.25, 2 ** -14]);

      const hits = await reopened
        .vectorSearch(sub1)
        .column("vector")
        .limit(1)
        .toArray();
      expect(hits.length).toBe(1);
      expect(hits[0].id).toBe(2);
      expect(hits[0]._distance).toBe(0);
    },
  );
});

describe("setUnenforcedPrimaryKey", () => {
  let tmpDir: tmp.DirResult;

  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => tmpDir.removeCallback());

  it("sets a single-column primary key (string or one-element array)", async () => {
    const conn = await connect(tmpDir.name);
    const schema = new arrow.Schema([
      new arrow.Field("id", new arrow.Int64(), false),
    ]);
    const t1 = await conn.createEmptyTable("t1", schema);
    await t1.setUnenforcedPrimaryKey("id");

    const t2 = await conn.createEmptyTable("t2", schema);
    await t2.setUnenforcedPrimaryKey(["id"]);
  });

  it("rejects a compound primary key", async () => {
    const conn = await connect(tmpDir.name);
    const table = await conn.createEmptyTable(
      "t",
      new arrow.Schema([
        new arrow.Field("id", new arrow.Int64(), false),
        new arrow.Field("name", new arrow.Utf8(), false),
      ]),
    );
    await expect(
      table.setUnenforcedPrimaryKey(["id", "name"]),
    ).rejects.toThrow();
  });

  it("rejects changing the primary key once set", async () => {
    const conn = await connect(tmpDir.name);
    const table = await conn.createEmptyTable(
      "t",
      new arrow.Schema([
        new arrow.Field("id", new arrow.Int64(), false),
        new arrow.Field("name", new arrow.Utf8(), false),
      ]),
    );
    await table.setUnenforcedPrimaryKey("id");
    await expect(table.setUnenforcedPrimaryKey("name")).rejects.toThrow();
    await expect(table.setUnenforcedPrimaryKey("id")).rejects.toThrow();
  });
});

describe("enableRTE / disableRTE", () => {
  let tmpDir: tmp.DirResult;

  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => tmpDir.removeCallback());

  async function makeTable(conn: Connection): Promise<Table> {
    return await conn.createEmptyTable(
      "t",
      new arrow.Schema([new arrow.Field("id", new arrow.Int64(), false)]),
    );
  }

  it("installs and removes a bucket spec", async () => {
    const conn = await connect(tmpDir.name);
    const table = await makeTable(conn);

    await table.setUnenforcedPrimaryKey("id");
    await table.enableRTE({
      specType: "bucket",
      column: "id",
      numBuckets: 4,
    });
    await table.disableRTE();
    // A second unset errors — there is no spec left to remove.
    await expect(table.disableRTE()).rejects.toThrow();
    // A fresh spec can be installed after unset.
    await table.enableRTE({
      specType: "bucket",
      column: "id",
      numBuckets: 8,
    });
  });

  it("installs an unsharded spec", async () => {
    const conn = await connect(tmpDir.name);
    const table = await makeTable(conn);

    await table.setUnenforcedPrimaryKey("id");
    await table.enableRTE({ specType: "unsharded" });
    await table.disableRTE();
  });

  it("installs an identity spec", async () => {
    const conn = await connect(tmpDir.name);
    const table = await makeTable(conn);

    await table.setUnenforcedPrimaryKey("id");
    await table.enableRTE({ specType: "identity", column: "id" });
    await table.disableRTE();
  });

  it("rejects an invalid spec", async () => {
    const conn = await connect(tmpDir.name);
    const table = await makeTable(conn);

    await table.setUnenforcedPrimaryKey("id");
    // num_buckets out of range.
    await expect(
      table.enableRTE({
        specType: "bucket",
        column: "id",
        numBuckets: 0,
      }),
    ).rejects.toThrow();
    // Column mismatch.
    await expect(
      table.enableRTE({
        specType: "bucket",
        column: "missing",
        numBuckets: 4,
      }),
    ).rejects.toThrow();
  });

  it("validates numBuckets only for the bucket write spec", async () => {
    const conn = await connect(tmpDir.name);
    const table = await makeTable(conn);
    await table.setUnenforcedPrimaryKey("id");

    // A fractional count would be silently truncated at the N-API boundary;
    // the native range is 1-1024.
    await expect(
      table.enableRTE({ specType: "bucket", column: "id", numBuckets: 2.5 }),
    ).rejects.toThrow("numBuckets must be an integer between 1 and 1024");
    await expect(
      table.enableRTE({ specType: "bucket", column: "id", numBuckets: 1025 }),
    ).rejects.toThrow("numBuckets must be an integer between 1 and 1024");
    await expect(
      table.enableRTE({ specType: "bucket", column: "id", numBuckets: 0 }),
    ).rejects.toThrow("numBuckets must be an integer between 1 and 1024");

    // Identity and unsharded specs ignore numBuckets entirely.
    await table.enableRTE({
      specType: "identity",
      column: "id",
      numBuckets: 2.5,
    });
    await table.disableRTE();
    await table.enableRTE({ specType: "unsharded", numBuckets: 2.5 });
  });

  it("reads back the installed spec via getRTESpec", async () => {
    const conn = await connect(tmpDir.name);
    const table = await makeTable(conn);
    await table.setUnenforcedPrimaryKey("id");

    // Nothing installed yet.
    expect(await table.getRTESpec()).toBeUndefined();

    // A real scalar index is needed to name it as a maintained index.
    await table.add([{ id: 1 }, { id: 2 }, { id: 3 }]);
    await table.createIndex("id");
    const indexName = (await table.listIndices())[0].name;

    // Bucket spec round-trips, including maintained indexes and writer config
    // defaults. Lance writer-config keys are canonically snake_case.
    // biome-ignore lint/style/useNamingConvention: Lance writer-config keys are snake_case
    const writerConfigDefaults = { durable_write: "false" };
    await table.enableRTE({
      specType: "bucket",
      column: "id",
      numBuckets: 4,
      maintainedIndexes: [indexName],
      writerConfigDefaults,
    });
    const spec = await table.getRTESpec();
    expect(spec).toBeDefined();
    expect(spec?.specType).toBe("bucket");
    expect(spec?.column).toBe("id");
    expect(spec?.numBuckets).toBe(4);
    expect(spec?.maintainedIndexes).toEqual([indexName]);
    expect(spec?.writerConfigDefaults).toEqual(writerConfigDefaults);

    // After unset, undefined again.
    await table.disableRTE();
    expect(await table.getRTESpec()).toBeUndefined();

    // Identity round-trips (column recovered from the schema).
    await table.enableRTE({ specType: "identity", column: "id" });
    const identity = await table.getRTESpec();
    expect(identity?.specType).toBe("identity");
    expect(identity?.column).toBe("id");
    await table.disableRTE();

    // Unsharded round-trips (no routing column).
    await table.enableRTE({ specType: "unsharded" });
    const unsharded = await table.getRTESpec();
    expect(unsharded?.specType).toBe("unsharded");
    expect(unsharded?.column).toBeFalsy();
  });
});

describe("LSM merge insert", () => {
  let tmpDir: tmp.DirResult;

  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => tmpDir.removeCallback());

  async function bucketTable(conn: Connection): Promise<Table> {
    // The primary key column must be non-nullable.
    const table = await conn.createEmptyTable(
      "t",
      new arrow.Schema([
        new arrow.Field("id", new arrow.Utf8(), false),
        new arrow.Field("value", new arrow.Float64(), true),
      ]),
    );
    await table.add([
      { id: "a", value: 1 },
      { id: "b", value: 2 },
    ]);
    await table.setUnenforcedPrimaryKey("id");
    // numBuckets = 1: every row routes to the single bucket.
    await table.enableRTE({
      specType: "bucket",
      column: "id",
      numBuckets: 1,
    });
    return table;
  }

  it("routes merge_insert through the shard writer", async () => {
    const conn = await connect(tmpDir.name);
    const table = await bucketTable(conn);

    const res = await table
      .mergeInsert("id")
      .whenMatchedUpdateAll()
      .whenNotMatchedInsertAll()
      .execute([
        { id: "c", value: 3 },
        { id: "d", value: 4 },
      ]);
    // LSM path: rows go to the RTE, so only numRows is populated.
    expect(res.numRows).toBe(2);
    expect(res.version).toBe(0);
    expect(res.numInsertedRows).toBe(0);

    await table.closeRTEWriters();
  });

  it("falls back to the standard path with useRTE(false)", async () => {
    const conn = await connect(tmpDir.name);
    const table = await bucketTable(conn);

    const res = await table
      .mergeInsert("id")
      .whenNotMatchedInsertAll()
      .useRTE(false)
      .execute([
        { id: "b", value: 9 },
        { id: "e", value: 5 },
      ]);
    // Standard path commits: id="e" inserted ("b" already exists).
    expect(res.numInsertedRows).toBe(1);
    expect(await table.countRows()).toBe(3);
  });

  it("supports validateSingleShard(false)", async () => {
    const conn = await connect(tmpDir.name);
    const table = await bucketTable(conn);

    const res = await table
      .mergeInsert("id")
      .whenMatchedUpdateAll()
      .whenNotMatchedInsertAll()
      .validateSingleShard(false)
      .execute([{ id: "f", value: 6 }]);
    expect(res.numRows).toBe(1);
  });

  it("rejects a non-upsert merge under an RTE spec", async () => {
    const conn = await connect(tmpDir.name);
    const table = await bucketTable(conn);

    await expect(
      table
        .mergeInsert("id")
        .whenNotMatchedInsertAll()
        .execute([{ id: "g", value: 7 }]),
    ).rejects.toThrow();
  });

  it("auto-routes reads through the RTE scanner", async () => {
    const conn = await connect(tmpDir.name);
    const table = await bucketTable(conn); // base ids "a", "b"

    await table
      .mergeInsert("id")
      .whenMatchedUpdateAll()
      .whenNotMatchedInsertAll()
      .execute([{ id: "c", value: 3 }]);

    // Default read auto-routes and includes the active memtable row.
    const lsm = await table.query().toArray();
    expect(lsm.map((r) => r.id).sort()).toEqual(["a", "b", "c"]);

    // useRTE(false) bypasses the RTE and reads the base table only.
    const baseOnly = await table.query().useRTE(false).toArray();
    expect(baseOnly.map((r) => r.id).sort()).toEqual(["a", "b"]);
  });

  it("deletes base and active memtable rows through the RTE writer", async () => {
    const conn = await connect(tmpDir.name);
    const table = await bucketTable(conn); // base ids "a", "b"

    await table
      .mergeInsert("id")
      .whenMatchedUpdateAll()
      .whenNotMatchedInsertAll()
      .execute([
        { id: "b", value: 20 },
        { id: "c", value: 3 },
        { id: "d", value: 4 },
      ]);

    const res = await table.delete("id IN ('a', 'b', 'c', 'missing')");
    expect(res.numDeletedRows).toBe(3);
    expect(res.version).toBe(0);

    const remaining = await table.query().toArray();
    expect(remaining.map((r) => r.id)).toEqual(["d"]);

    await expect(table.delete("value > 0")).rejects.toThrow(/primary[- ]key/i);

    await table.closeRTEWriters();
    const reopened = await conn.openTable("t");
    const afterReopen = await reopened.query().toArray();
    expect(afterReopen.map((r) => r.id)).toEqual(["d"]);
  });

  it("reads the base table when no RTE spec is installed", async () => {
    const conn = await connect(tmpDir.name);
    const table = await conn.createEmptyTable(
      "plain",
      new arrow.Schema([new arrow.Field("id", new arrow.Utf8(), false)]),
    );
    // No spec: default read and useRTE(false) both succeed against the base table.
    await expect(table.query().toArray()).resolves.toBeDefined();
    await expect(table.query().useRTE(false).toArray()).resolves.toBeDefined();
    // useRTE(true) demands RTE routing; without a spec it errors.
    await expect(table.query().useRTE(true).toArray()).rejects.toThrow();
  });
});

describe("LSM convergence and stats", () => {
  let tmpDir: tmp.DirResult;

  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => tmpDir.removeCallback());

  async function lsmTable(conn: Connection): Promise<Table> {
    const table = await conn.createEmptyTable(
      "t",
      new arrow.Schema([new arrow.Field("id", new arrow.Utf8(), false)]),
    );
    await table.setUnenforcedPrimaryKey("id");
    await table.enableRTE({ specType: "unsharded" });
    return table;
  }

  // These four route through the server that owns the RTE, so a local table
  // rejects them rather than answering. What is asserted here is that the
  // bindings reach the core at all; the behavior against a real endpoint is
  // covered by the mocked endpoint tests in rust/lancedb/src/remote/table.rs.
  it("rejects flushRTE on a local table", async () => {
    const conn = await connect(tmpDir.name);
    const table = await lsmTable(conn);

    await expect(table.flushRTE()).rejects.toThrow(/not supported/i);
  });

  it("rejects compactRTE on a local table", async () => {
    const conn = await connect(tmpDir.name);
    const table = await lsmTable(conn);

    await expect(table.compactRTE()).rejects.toThrow(/not supported/i);
  });

  it("rejects getRTEStats on a local table", async () => {
    const conn = await connect(tmpDir.name);
    const table = await lsmTable(conn);

    await expect(table.getRTEStats()).rejects.toThrow(/not supported/i);
    await expect(table.getRTEStats(true)).rejects.toThrow(/not supported/i);
  });

  it("rejects checkpointRTE on a local table", async () => {
    const conn = await connect(tmpDir.name);
    const table = await lsmTable(conn);

    // checkpointRTE freezes first, so it surfaces flushRTE's rejection.
    await expect(table.checkpointRTE()).rejects.toThrow(/not supported/i);
  });
});

describe("computed columns", () => {
  const experimentalTest = experimentalFunctionsEnabled() ? it : it.skip;
  let tmpDir: tmp.DirResult;
  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => tmpDir.removeCallback());

  experimentalTest("declares a column and fills it on refresh", async () => {
    const db = await connect(tmpDir.name);
    const table = await db.createTable("computed", [{ x: 1 }, { x: 2 }]);

    await table.addColumns({
      computed: [{ name: "doubled", valueSql: "x * 2" }],
    });
    let rows = await table.query().toArray();
    expect(rows.map((r) => r.doubled)).toEqual([null, null]);

    const result = await table.refreshColumn("doubled");
    expect(result.rowsFilled).toBe(2);

    rows = await table.query().toArray();
    expect(rows.map((r) => r.doubled).sort()).toEqual([2, 4]);
  });

  it("rejects Enterprise refresh options on local tables", async () => {
    const db = await connect(tmpDir.name);
    const table = await db.createTable("refresh_options_local", [{ x: 1 }]);
    await expect(table.refreshColumn("x", { where: "x > 0" })).rejects.toThrow(
      "where requires a LanceDB Enterprise refresh",
    );
    await expect(
      table.refreshColumnAsync("x", { errorPolicy: "skip" }),
    ).rejects.toThrow("error_policy requires a LanceDB Enterprise refresh");
    for (const refresh of [
      () => table.refreshColumn("x", { publicationIntervalRows: 60 }),
      () => table.refreshColumnAsync("x", { publicationIntervalRows: 60 }),
    ]) {
      await expect(refresh()).rejects.toThrow(
        "publication_interval_rows requires a LanceDB Enterprise refresh",
      );
    }
    await expect(
      table.refreshColumnAsync("x", { maxConcurrency: 4 }),
    ).rejects.toThrow("max_concurrency requires a LanceDB Enterprise refresh");
    await expect(
      table.refreshColumnAsync("x", {
        totalCpuMillis: 1_000,
        totalMemoryBytes: 1_024,
      }),
    ).rejects.toThrow("total_cpu_millis requires a LanceDB Enterprise refresh");
    await expect(
      table.refreshColumn("x", {
        supervisorResources: {
          cpuMillis: 1_000,
          memoryBytes: 1_024,
          ephemeralStorageBytes: 2_048,
        },
      }),
    ).rejects.toThrow(
      "supervisor_resources requires a LanceDB Enterprise refresh",
    );
    await expect(
      table.refreshColumnAsync("x", {
        planningWorkers: {
          resources: {
            cpuMillis: 1_000,
            memoryBytes: 1_024,
            ephemeralStorageBytes: 2_048,
          },
          maxWorkers: 2,
          rowsPerWorker: 100,
          fragmentsPerWorker: 1,
        },
      }),
    ).rejects.toThrow("planning_workers requires a LanceDB Enterprise refresh");
  });

  it("records Function errors only on remote tables", async () => {
    const db = await connect(tmpDir.name);
    const table = await db.createTable("errors_local", [{ x: 1 }]);
    await expect(table.functionErrors()).rejects.toThrow(
      "recorded only in LanceDB Enterprise",
    );
  });

  experimentalTest("returns a job handle from refreshColumnAsync", async () => {
    const db = await connect(tmpDir.name);
    const table = await db.createTable("computed_job", [{ x: 1 }, { x: 2 }]);

    await table.addColumns({
      computed: [{ name: "doubled", valueSql: "x * 2" }],
    });

    const job = await table.refreshColumnAsync("doubled");
    expect(job.id).toBeNull();
    await job.wait();
    expect(await job.status()).toBe("finished");

    const rows = await table.query().toArray();
    expect(rows.map((r) => r.doubled).sort()).toEqual([2, 4]);

    // Bad input rejects at the call, not through the job.
    await expect(table.refreshColumnAsync("x")).rejects.toThrow(
      "not a computed column",
    );
  });

  experimentalTest("fills rows added since the last refresh", async () => {
    const db = await connect(tmpDir.name);
    const table = await db.createTable("computed_append", [{ x: 1 }]);

    await table.addColumns({
      computed: [{ name: "doubled", valueSql: "x * 2" }],
    });
    await table.refreshColumn("doubled");
    await table.add([{ x: 5 }]);

    const result = await table.refreshColumn("doubled");
    expect(result.rowsFilled).toBe(1);

    const rows = await table.query().toArray();
    expect(rows.map((r) => r.doubled).sort()).toEqual([10, 2]);
  });
});

describe("optimize with indexOptions", () => {
  it("keeps a small IVF partition when appending a delta", async () => {
    const db = await connect("memory://");
    // The smaller cluster is below 25% of the target partition size (50).
    const rows = Array.from({ length: 100 }, (_, id) => ({
      vector: id < 90 ? [0, 1] : [1, 0],
    }));
    const table = await db.createTable("vectors", rows);
    await table.createIndex("vector", {
      config: Index.ivfFlat({ numPartitions: 2 }),
    });
    await table.add([{ vector: [0, 1] }]);
    await table.optimize({
      indexOptions: { numIndicesToMerge: 0, numThreads: 1 },
    });
    expect(await table.indexStats("vector_idx")).toMatchObject({
      numIndices: 2,
      numIndexedRows: 101,
      numUnindexedRows: 0,
    });
  });

  it("rejects unknown index options before calling native optimize", async () => {
    const optimize = jest.fn();
    const table = new LocalTable({ optimize } as never);
    const indexOptions = { numIndicesToMerge: 0, indexName: "vector_idx" };
    await expect(table.optimize({ indexOptions })).rejects.toThrow(
      "Unsupported index option: indexName",
    );
    expect(optimize).not.toHaveBeenCalled();
  });

  it("appends to the selected index and preserves default maintenance", async () => {
    const db = await connect("memory://");
    const table = await db.createTable("documents", [{ id: 1, text: "one" }]);
    await table.createIndex("text", { config: Index.fts() });
    await table.createIndex("id", { config: Index.btree() });
    await table.add([{ id: 2, text: "two" }]);

    await table.optimize({
      indexOptions: { indexNames: ["text_idx"], numIndicesToMerge: 0 },
    });
    expect(await table.indexStats("text_idx")).toMatchObject({
      numIndices: 2,
      numUnindexedRows: 0,
    });
    expect((await table.indexStats("id_idx"))?.numUnindexedRows).toBe(1);

    await table.optimize();
    expect((await table.indexStats("id_idx"))?.numUnindexedRows).toBe(0);
  });

  it.each([
    { numIndicesToMerge: -1 },
    { numThreads: 0 },
    { maxRowsToConsolidate: 10, numIndicesToMerge: 0 },
    { enablePartitionRebalancing: true, maxRowsPerTask: 10 },
  ])("rejects %p before compaction or cleanup", async (indexOptions) => {
    const db = await connect("memory://");
    const table = await db.createTable("invalid", [{ id: 1 }]);
    await table.add([{ id: 2 }]);
    const versions = await table.listVersions();
    await expect(
      table.optimize({ indexOptions, cleanupOlderThan: new Date() }),
    ).rejects.toThrow(/must be|cannot be combined/);
    expect(await table.listVersions()).toEqual(versions);
  });
});

describe("optimizeIndices", () => {
  it("updates the selected index and keeps historical versions readable", async () => {
    const db = await connect("memory://");
    const table = await db.createTable("indexed", [{ id: 1, category: 10 }]);
    await table.createIndex("id", { config: Index.btree() });
    await table.createIndex("category", { config: Index.btree() });
    const priorVersion = await table.version();
    await table.add([{ id: 2, category: 20 }]);
    expect((await table.indexStats("id_idx"))?.numUnindexedRows).toBe(1);
    const untouchedStats = await table.indexStats("category_idx");
    expect(untouchedStats?.numUnindexedRows).toBe(1);

    await table.optimizeIndices({
      indexNames: ["id_idx"],
      numIndicesToMerge: 0,
      maxRowsPerTask: 5,
    });

    expect(await table.indexStats("id_idx")).toMatchObject({
      numIndexedRows: 2,
      numUnindexedRows: 0,
    });
    expect(await table.indexStats("category_idx")).toEqual(untouchedStats);
    expect((await table.stats()).fragmentStats.numFragments).toBe(2);
    await table.checkout(priorVersion);
    expect(await table.query().toArray()).toMatchObject([
      { id: 1, category: 10 },
    ]);
  });

  it.each([
    ["numIndicesToMerge", -1],
    ["numIndicesToMerge", 1.5],
    ["numIndicesToMerge", 2 ** 32],
    ["numThreads", 0],
    ["numThreads", 1.5],
    ["maxRowsPerTask", 0],
    ["maxRowsPerTask", 1.5],
    ["maxRowsPerTask", Number.NaN],
    ["maxRowsPerSegment", Number.POSITIVE_INFINITY],
    ["maxRowsPerSegment", Number.MAX_SAFE_INTEGER + 1],
    ["maxRowsToConsolidate", -1],
  ])("rejects %s = %s before converting the limit", async (option, value) => {
    const db = await connect("memory://");
    const table = await db.createTable("invalid_options", [{ id: 1 }]);
    await expect(table.optimizeIndices({ [option]: value })).rejects.toThrow(
      new RegExp(`${option} must be a (positive )?safe integer`),
    );
  });
});

describe("durable compaction validation", () => {
  test("rejects local tables and unknown options", async () => {
    const db = await connect(`memory://compaction-job-${Date.now()}`);
    const table = await db.createTable("test", [{ id: 1 }]);
    await expect(table.compactAsync()).rejects.toThrow(
      "only supported on remote tables",
    );
    await expect(
      table.compactAsync({ unrecognizedLimit: 1 } as never),
    ).rejects.toThrow("Unsupported compaction option");
    await expect(
      table.compactAsync({ targetRowsPerFragment: 0 }),
    ).rejects.toThrow("safe integer");
  });
});

describe("Enterprise table overrides", () => {
  it("keeps added operations optional for existing custom Table subclasses", async () => {
    // Declare the old Table surface; the new methods must be inherited.
    // biome-ignore lint/correctness/noUnusedVariables: declaration merging supplies the legacy members
    interface LegacyTable
      extends Omit<
        Table,
        | "getTableOverrides"
        | "updateTableOverrides"
        | "resetTableOverrides"
        | "functionErrors"
        | "functionErrorRows"
        | "retryFailed"
        | "upgradeColumn"
        | "quarantineFailed"
        | "functionProvenance"
        | "optimizeIndices"
        | "versionTransaction"
      > {}
    class LegacyTable extends Table {
      async functionErrors() {
        return { records: [], fragments: [], truncated: false };
      }
    }

    const table = new LegacyTable();
    await expect(table.optimizeIndices()).rejects.toThrow(
      "optimizeIndices is not supported on this table type",
    );
    await expect(table.functionErrorRows()).rejects.toThrow(
      "Function row-failure workflow",
    );
    await expect(table.retryFailed("embedding")).rejects.toThrow(
      "retryFailed is not supported on this table type",
    );
    await expect(table.delta(1)).rejects.toThrow(
      "table.delta is only supported on LanceDB Embedded tables",
    );
    await expect(table.versionTransaction(1)).rejects.toThrow(
      "versionTransaction is not supported on this table type",
    );
    await expect(table.getTableOverrides()).rejects.toThrow(
      "getTableOverrides is not supported on this table type",
    );
    await expect(table.updateTableOverrides({ custom: true })).rejects.toThrow(
      "updateTableOverrides is not supported on this table type",
    );
    await expect(table.resetTableOverrides()).rejects.toThrow(
      "resetTableOverrides is not supported on this table type",
    );
  });

  it("rejects get, update, and reset on local tables", async () => {
    const tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(tmpDir.name);
    const table = await db.createTable("items", [{ id: 1 }]);
    try {
      await expect(table.getTableOverrides()).rejects.toThrow(
        /only on remote Enterprise tables/,
      );
      await expect(
        table.updateTableOverrides({ custom: true }),
      ).rejects.toThrow(/only on remote Enterprise tables/);
      await expect(table.resetTableOverrides()).rejects.toThrow(
        /only on remote Enterprise tables/,
      );
    } finally {
      table.close();
      db.close();
      tmpDir.removeCallback();
    }
  });
});

describe("vector write-path checks", () => {
  let tmpDir: tmp.DirResult;
  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });
  afterEach(() => {
    tmpDir.removeCallback();
  });

  const expectFloat32BitsEqual = (
    actual: ArrayLike<number>,
    expected: number[],
  ) => {
    const a = Float32Array.from(actual);
    const e = Float32Array.from(expected);
    expect(a.length).toBe(e.length);
    expect(new Uint32Array(a.buffer)).toEqual(new Uint32Array(e.buffer));
  };

  it("adds rows with a null vector on a nullable vector field and reads valid rows bit-identical", async () => {
    const db = await connect(tmpDir.name);
    const schema = new Schema([
      new Field("id", new Int32(), false),
      new Field(
        "vector",
        new FixedSizeList(4, new Field("item", new Float32(), true)),
        true,
      ),
    ]);
    const table = await db.createEmptyTable("nullable_vectors", schema);
    const v1 = [1.5, -0, 1e-45, 3.4e38];
    const v3 = [-2.25, 0.125, 42.5, 0];
    await table.add([
      { id: 1, vector: v1 },
      { id: 2, vector: null },
      { id: 3, vector: v3 },
    ]);

    expect(await table.countRows("vector IS NULL")).toBe(1);
    const rows = (await table.query().toArray()).sort((a, b) => a.id - b.id);
    expect(rows).toHaveLength(3);
    expectFloat32BitsEqual(rows[0].vector, v1);
    expect(rows[1].vector).toBeNull();
    expectFloat32BitsEqual(rows[2].vector, v3);

    table.close();
    db.close();
  });

  it("adds a null-free 1536-d batch and reads rows back bit-identical", async () => {
    const db = await connect(tmpDir.name);
    const dim = 1536;
    const schema = new Schema([
      new Field("id", new Int32(), false),
      new Field(
        "vector",
        new FixedSizeList(dim, new Field("item", new Float32(), true)),
        true,
      ),
    ]);
    const table = await db.createEmptyTable("wide_vectors", schema);
    const batch = Array.from({ length: 16 }, (_, r) => ({
      id: r,
      vector: Array.from(
        { length: dim },
        (_, j) => Math.sin(r * 17 + j * 0.1) * 10,
      ),
    }));
    await table.add(batch);

    const rows = (await table.query().toArray()).sort((a, b) => a.id - b.id);
    expect(rows).toHaveLength(batch.length);
    for (let i = 0; i < batch.length; i++) {
      expectFloat32BitsEqual(rows[i].vector, batch[i].vector);
    }

    table.close();
    db.close();
  });

  it("rejects a Float32Array with intrinsic length 1 and own length 2", async () => {
    const db = await connect(tmpDir.name);
    const schema = new Schema([
      new Field("id", new Int32(), false),
      new Field(
        "vector",
        new FixedSizeList(2, new Field("item", new Float32(), true)),
        true,
      ),
    ]);
    const table = await db.createEmptyTable("short_typed", schema);
    const shortRow = new Float32Array([1.5]);
    Object.defineProperty(shortRow, "length", { value: 2 });

    await expect(table.add([{ id: 1, vector: shortRow }])).rejects.toThrow(
      "Expected a vector of length 2 for column 'vector' but found length 1 at row 0",
    );

    table.close();
    db.close();
  });

  it("stores dense null elements through createTable and mergeInsert", async () => {
    const db = await connect(tmpDir.name);
    const dim = 8;
    const denseVec = [0.125, -0.5, 1.25, -2.5, -0, 3.75, -0.0625, 42.5];
    const makeRows = (idOffset: number) => [
      ...Array.from({ length: 64 }, (_, i) => ({
        id: idOffset + i,
        vector: new Array(dim).fill(null) as (number | null)[],
      })),
      { id: idOffset + 64, vector: denseVec },
    ];

    const verifyStored = async (table: Table, idOffset: number) => {
      const arrowTbl = await table.query().toArrow();
      const idCol = arrowTbl.getChild("id")!;
      const vecCol = arrowTbl.getChild("vector")!;
      const byId = new Map<number, number>();
      for (let i = 0; i < arrowTbl.numRows; i++) {
        byId.set(Number(idCol.get(i)), i);
      }
      for (let i = 0; i < 64; i++) {
        const rowIdx = byId.get(idOffset + i)!;
        const vec = vecCol.get(rowIdx)!;
        expect(vec.length).toBe(dim);
        for (let j = 0; j < dim; j++) {
          expect(vec.get(j)).toBeNull();
        }
      }
      const denseIdx = byId.get(idOffset + 64)!;
      expectFloat32BitsEqual(vecCol.get(denseIdx)!, denseVec);
    };

    // 1. Embedded createTable (inferred vector column)
    const created = await db.createTable("dense_null_create", makeRows(0));
    expect(await created.countRows()).toBe(65);
    await verifyStored(created, 0);

    // 2. Embedded mergeInsert into an existing table
    const merged = await db.createTable("dense_null_merge", [
      { id: 0, vector: denseVec },
    ]);
    await merged
      .mergeInsert("id")
      .whenNotMatchedInsertAll()
      .execute(makeRows(100));
    expect(await merged.countRows()).toBe(66);
    await verifyStored(merged, 100);

    created.close();
    merged.close();
    db.close();
  });
});

it("addBases registers a storage prefix supplied as a URI", async () => {
  const directory = tmp.dirSync({ unsafeCleanup: true });
  try {
    const db = await connect(directory.name);
    const table = await db.createTable("photos", [{ id: 1 }]);
    const media = path.join(directory.name, "media");
    fs.mkdirSync(media);
    const uri = pathToFileURL(media).href;
    await table.addBases(uri);
    await expect(table.addBases({ path: uri, name: "media" })).rejects.toThrow(
      /already exists/,
    );
    const bases = await table.listBases();
    expect(bases).toHaveLength(1);
    expect(bases[0]).toMatchObject({
      path: uri,
      id: expect.any(Number),
      isDatasetRoot: false,
    });
    expect(bases[0].id).toBeGreaterThan(0);
    expect(bases[0].name).toBeUndefined();
    for (const badId of [
      -1,
      1.5,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      2 ** 32,
    ]) {
      await expect(
        table.addBases({ path: uri, name: "bad", id: badId }),
      ).rejects.toThrow(/Base ID/);
    }
    await expect(
      table.addBases({ path: uri, name: "zero", id: 0 }),
    ).rejects.toThrow(/Base ID zero is reserved/);
    table.close();
    db.close();
  } finally {
    directory.removeCallback();
  }
});
