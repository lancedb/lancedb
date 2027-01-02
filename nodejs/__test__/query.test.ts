// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as vm from "node:vm";
import * as tmp from "tmp";

import {
  LanceError,
  MetadataCancelledError,
  MetadataPendingError,
  RecordBatchIterator,
  type Table,
  UnsupportedMetadataError,
  connect,
  makeJsonField,
} from "../lancedb";
import {
  Field,
  FixedSizeList,
  Float32,
  Int32,
  Int64,
  type IntoVector,
  List,
  Schema,
  Struct,
  Utf8,
  makeArrowTable,
  tableToIPC,
  vectorFromArray,
} from "../lancedb/arrow";
import { EmbeddingFunction, getRegistry } from "../lancedb/embedding";
import { Index } from "../lancedb/indices";
import { RecordBatchIterator as NativeBatchIterator } from "../lancedb/native";
import type { VectorQuery } from "../lancedb/query";
import { arrowVersions } from "./arrow_versions";

describe("Query column array snapshots", () => {
  let table: Table;

  beforeAll(async () => {
    const db = await connect("memory://");
    table = await db.createTable("documents", [
      { id: 1, title: "match", body: "other", vector: [1, 0] },
      { id: 2, title: "other", body: "match", vector: [0, 1] },
    ]);
    for (const column of ["title", "body"]) {
      await table.createIndex(column, { config: Index.fts() });
    }
  });

  it.each(["auto", "fts"])(
    "%s search uses its original full-text columns",
    async (queryType) => {
      const columns = ["title"];
      const search = () =>
        table.search("match", queryType, columns).select(["id", "_score"]);
      const title = search().toArray();
      columns[0] = "body";
      const body = search().toArray();

      const [titleRows, bodyRows] = await Promise.all([title, body]);
      expect(titleRows.map((row) => row.id)).toEqual([1]);
      expect(bodyRows.map((row) => row.id)).toEqual([2]);
    },
  );

  it.each(["auto", "fts"])(
    "%s search keeps the selected schema even when no rows match",
    async (queryType) => {
      const projection = ["id", "_score"];
      const results = table
        .search("nohits", queryType, "title")
        .select(projection)
        .toArrow();
      projection[0] = "body";

      const result = await results;
      expect(result.numRows).toBe(0);
      expect(result.schema.fields.map((field) => field.name)).toEqual([
        "id",
        "_score",
      ]);
    },
  );

  it("keeps the projection when a promised vector delays preparation", async () => {
    const projection = ["id", "_distance"];
    const result = table
      .vectorSearch(Promise.resolve([1, 0]))
      .limit(1)
      .select(projection)
      .toArray();
    projection[0] = "body";

    const [row] = await result;
    expect(Object.keys(row)).toEqual(["id", "_distance"]);
    expect(row.id).toBe(1);
  });

  it("keeps full-text columns passed to a deferred search builder", async () => {
    const columns = ["title"];
    const result = table
      .search("match", "auto", "title")
      .fullTextSearch("match", { columns })
      .select(["id", "_score"])
      .toArray();
    columns[0] = "body";

    expect((await result).map((row) => row.id)).toEqual([1]);
  });
});

describe("Search subquery filters", () => {
  const documentIdColumn = "document_id";
  const teamIdColumn = "team_id";
  let tmpDir: tmp.DirResult;
  let chunks: Table;
  let teamDocuments: Table;

  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(tmpDir.name);
    chunks = await db.createTable("chunks", [
      { [documentIdColumn]: "AAA", text: "cat cat cat cat", vector: [0, 0] },
      { [documentIdColumn]: "BBB", text: "cat dog dog dog", vector: [1, 1] },
    ]);
    await chunks.createIndex("text", { config: Index.fts() });
    teamDocuments = await db.createTable("team_documents", [
      { [teamIdColumn]: "Team 1", [documentIdColumn]: "BBB" },
      { [teamIdColumn]: "Team 1", [documentIdColumn]: "BBB" },
      { [teamIdColumn]: "Team 2", [documentIdColumn]: "AAA" },
    ]);
  });

  afterEach(() => {
    tmpDir.removeCallback();
  });

  it.each(["vector", "fts"])(
    "%s search preserves the selected rows when delivery order is relaxed",
    async (kind) => {
      const search = () =>
        (kind === "vector"
          ? chunks.vectorSearch([0, 0])
          : chunks.search("cat", "fts")
        ).limit(1);
      const ranked = await search().toArray();
      expect(ranked.map((row) => row[documentIdColumn])).toEqual(["AAA"]);
      const scoreColumn = kind === "vector" ? "_distance" : "_score";
      const hits = (rows: typeof ranked) =>
        rows.map((row) => [row[documentIdColumn], row[scoreColumn]]);
      expect(typeof ranked[0][scoreColumn]).toBe("number");
      expect(hits(await search().orderedResults(false).toArray())).toEqual(
        hits(ranked),
      );
    },
  );

  it.each(["vector", "fts"])(
    "%s search prefilters by keys from another table",
    async (kind) => {
      const search = () =>
        (kind === "vector"
          ? chunks.vectorSearch([0, 0])
          : chunks.search("cat", "fts")
        ).limit(1);
      const ids = async (query: ReturnType<typeof search>) =>
        (await query.toArray()).map((row) => row[documentIdColumn]);

      expect(await ids(search())).toEqual(["AAA"]);
      expect(await ids(search().where("document_id IN ('BBB')"))).toEqual([
        "BBB",
      ]);

      const predicate = (team: string) =>
        `document_id IN (SELECT "document_id" FROM team_documents WHERE team_id = '${team}')`;
      expect(
        await ids(
          search().where("document_id IS NOT NULL").where(predicate("Team 1")),
        ),
      ).toEqual(["BBB"]);
      expect(
        await ids(
          search().where("document_id = 'AAA'").where(predicate("Team 1")),
        ),
      ).toEqual([]);
      expect(await ids(search().where(predicate("Missing team")))).toEqual([]);
    },
  );

  it.each(["flat", "indexed"])(
    "%s vector search reads current keys on repeated execution",
    async (kind) => {
      if (kind === "indexed") {
        await chunks.createIndex("vector", {
          config: Index.ivfFlat({ numPartitions: 1 }),
        });
      }
      const query = chunks
        .vectorSearch([0, 0])
        .where(
          "document_id IN (SELECT document_id FROM team_documents WHERE team_id = 'Team 1')",
        )
        .limit(1);
      expect(
        (await query.toArray()).map((row) => row[documentIdColumn]),
      ).toEqual(["BBB"]);
      await teamDocuments.add([
        { [teamIdColumn]: "Team 1", [documentIdColumn]: "AAA" },
      ]);
      expect(
        (await query.toArray()).map((row) => row[documentIdColumn]),
      ).toEqual(["AAA"]);
    },
  );

  it("rejects a missing lookup table and explicit postfiltering", async () => {
    const filter = "document_id IN (SELECT document_id FROM missing_table)";
    await expect(
      chunks.vectorSearch([0, 0]).where(filter).toArray(),
    ).rejects.toThrow(/missing_table/);
    await expect(
      chunks.vectorSearch([0, 0]).postfilter().where(filter).toArray(),
    ).rejects.toThrow("SQL subquery filters require prefiltering");
  });
});

describe("Query outputSchema", () => {
  let tmpDir: tmp.DirResult;
  let table: Table;

  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(tmpDir.name);

    // Create table with explicit schema to ensure proper types
    const schema = new Schema([
      new Field("a", new Int64(), true),
      new Field("text", new Utf8(), true),
      new Field(
        "vec",
        new FixedSizeList(2, new Field("item", new Float32())),
        true,
      ),
    ]);

    const data = makeArrowTable(
      [
        { a: 1n, text: "foo", vec: [1, 2] },
        { a: 2n, text: "bar", vec: [3, 4] },
        { a: 3n, text: "baz", vec: [5, 6] },
      ],
      { schema },
    );
    table = await db.createTable("test", data);
  });

  afterEach(() => {
    tmpDir.removeCallback();
  });

  it("should return schema for plain query", async () => {
    const schema = await table.query().outputSchema();

    expect(schema.fields.length).toBe(3);
    expect(schema.fields.map((f) => f.name)).toEqual(["a", "text", "vec"]);
    expect(schema.fields[0].type.toString()).toBe("Int64");
    expect(schema.fields[1].type.toString()).toBe("Utf8");
  });

  it("should return schema with dynamic projection", async () => {
    const schema = await table.query().select({ bl: "a * 2" }).outputSchema();

    expect(schema.fields.length).toBe(1);
    expect(schema.fields[0].name).toBe("bl");
    expect(schema.fields[0].type.toString()).toBe("Int64");
  });

  it("should return schema for vector search with _distance column", async () => {
    const schema = await table
      .vectorSearch([1, 2])
      .select(["a"])
      .outputSchema();

    expect(schema.fields.length).toBe(2);
    expect(schema.fields.map((f) => f.name)).toEqual(["a", "_distance"]);
    expect(schema.fields[0].type.toString()).toBe("Int64");
    expect(schema.fields[1].type.toString()).toBe("Float32");
  });

  it.each([false, true])(
    "reports a rejected vector when outputSchema is called later (with filters: %s)",
    async (withFilters) => {
      const failure = new Error("vector preparation failed");
      const query = table.query().nearestTo(Promise.reject(failure));
      if (withFilters) {
        query.where("a > 1").limit(1);
      }

      await new Promise<void>((resolve) => setImmediate(resolve));
      await expect(query.outputSchema()).rejects.toBe(failure);
    },
  );

  it("should return schema for FTS search", async () => {
    await table.createIndex("text", { config: Index.fts() });

    const schema = await table
      .search("foo", "fts")
      .select(["a"])
      .outputSchema();

    // FTS search includes _score column in addition to selected columns
    expect(schema.fields.length).toBe(2);
    expect(schema.fields.map((f) => f.name)).toContain("a");
    expect(schema.fields.map((f) => f.name)).toContain("_score");
    const aField = schema.fields.find((f) => f.name === "a");
    expect(aField?.type.toString()).toBe("Int64");
  });

  it("should return schema for take query", async () => {
    const schema = await table.takeOffsets([0]).select(["text"]).outputSchema();

    expect(schema.fields.length).toBe(1);
    expect(schema.fields[0].name).toBe("text");
    expect(schema.fields[0].type.toString()).toBe("Utf8");
  });

  it("should return full schema when no select is specified", async () => {
    const schema = await table.query().outputSchema();

    // Should return all columns
    expect(schema.fields.length).toBe(3);
  });
});

describe("nearestTo with a promised vector", () => {
  let tmpDir: tmp.DirResult;
  let table: Table;

  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(tmpDir.name);
    table = await db.createTable(
      "vectors",
      ["a", "b", "c", "d", "e"].map((label, id) => ({
        id,
        label,
        vector: [id + 1, 0],
      })),
    );
  });

  afterEach(() => {
    tmpDir.removeCallback();
  });

  it("takes the parent configuration before an already-resolved vector is unwrapped", async () => {
    const parent = table.query().where("id < 4").select(["label"]).limit(2);
    const immediate = parent.nearestTo([1, 0]);
    const promised = parent.nearestTo(Promise.resolve([1, 0]));

    parent.where("id >= 2").select(["id"]).limit(1);
    const later = parent.nearestTo(Promise.resolve(new Float32Array([1, 0])));

    expect((await immediate.toArray()).map((row) => row.label)).toEqual([
      "a",
      "b",
    ]);
    expect(
      (await later.outputSchema()).fields.map((field) => field.name),
    ).toEqual(["id", "_distance"]);
    expect((await later.toArray()).map((row) => Number(row.id))).toEqual([2]);

    expect(
      (await promised.outputSchema()).fields.map((field) => field.name),
    ).toEqual(["label", "_distance"]);
    expect((await promised.toArray()).map((row) => row.label)).toEqual([
      "a",
      "b",
    ]);
  });

  it("keeps a pending vector branch and its sibling independent of parent changes", async () => {
    let resolveVector!: (vector: Float32Array) => void;
    const vector = new Promise<Float32Array>((resolve) => {
      resolveVector = resolve;
    });
    const parent = table.query().where("id < 5").select(["label"]).limit(4);
    const branch = parent
      .nearestTo(vector)
      .where("id >= 1")
      .select(["id", "label"])
      .limit(2)
      .offset(1);
    const sibling = parent.nearestTo(vector).limit(1);

    const rows = branch.toArray();
    parent.where("id = 3").select(["id"]).limit(1).offset(1);
    resolveVector(new Float32Array([1, 0]));

    expect((await rows).map((row) => [Number(row.id), row.label])).toEqual([
      [2, "c"],
      [3, "d"],
    ]);
    expect((await sibling.toArray()).map((row) => row.label)).toEqual(["a"]);
    expect(await parent.toArray()).toEqual([]);
  });

  it("retains the inherited cursor page size at the time of branching", async () => {
    const parent = table.query().select(["label"]).paginate(2);
    const immediate = parent.nearestTo([1, 0]);
    const promised = parent.nearestTo(Promise.resolve([1, 0]));
    parent.paginate(1);

    expect(
      (await immediate.toPage()).toArray().map((row) => row.label),
    ).toEqual(["a", "b"]);
    expect((await parent.toPage()).toArray()).toHaveLength(1);
    expect((await promised.toPage()).toArray().map((row) => row.label)).toEqual(
      ["a", "b"],
    );
  });
});

describe("vectorSearch with promised additional vectors", () => {
  let tmpDir: tmp.DirResult;
  let table: Table;

  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(tmpDir.name);
    table = await db.createTable("vectors", [
      { label: "first", vector: [1, 2] },
      { label: "second", vector: [3, 4] },
    ]);
  });

  afterEach(() => {
    tmpDir.removeCallback();
  });

  it.each([null, "2", false])(
    "rejects non-numeric query vector components (%p)",
    async (component) => {
      const invalidVector = [1, component] as unknown as number[];
      const error = /Query vector component at index 1 must be a number/;
      const search = async () => table.vectorSearch(invalidVector).toArray();
      const addVector = async () =>
        table.query().nearestTo([1, 2]).addQueryVector(invalidVector).toArray();
      const addPromisedVector = async () =>
        table.vectorSearch([[1, 2], Promise.resolve(invalidVector)]).toArray();

      await expect(search()).rejects.toThrow(error);
      await expect(addVector()).rejects.toThrow(error);
      await expect(addPromisedVector()).rejects.toThrow(error);
      const [hit] = await table.vectorSearch([1, 2]).limit(1).toArray();
      expect(hit.label).toBe("first");
    },
  );

  it("rejects with the original error when the promised vector fails", async () => {
    const failure = new Error("additional vector rejected");
    const query = table.vectorSearch([[1, 2], Promise.reject(failure)]);

    await new Promise<void>((resolve) => setImmediate(resolve));
    await expect(query.toArray()).rejects.toBe(failure);
  });

  it("returns results for both vectors when the promised vector resolves", async () => {
    const results = await table
      .vectorSearch([[1, 2], Promise.resolve([3, 4])])
      .limit(1)
      .toArray();

    expect(results).toHaveLength(2);
    expect(
      results.map(({ query_index, label }) => [query_index, label]),
    ).toEqual(
      expect.arrayContaining([
        [0, "first"],
        [1, "second"],
      ]),
    );
  });

  it("handles a MultiVector starting with a promised vector", async () => {
    const bothPromised = await table
      .vectorSearch([Promise.resolve([1, 2]), Promise.resolve([3, 4])])
      .limit(1)
      .toArray();
    expect(bothPromised).toHaveLength(2);
    expect(
      bothPromised.map(({ query_index, label }) => [query_index, label]),
    ).toEqual(
      expect.arrayContaining([
        [0, "first"],
        [1, "second"],
      ]),
    );

    const firstPromised = await table
      .vectorSearch([Promise.resolve(new Float32Array([1, 2])), [3, 4]])
      .limit(1)
      .toArray();
    expect(firstPromised).toHaveLength(2);
    expect(
      firstPromised.map(({ query_index, label }) => [query_index, label]),
    ).toEqual(
      expect.arrayContaining([
        [0, "first"],
        [1, "second"],
      ]),
    );

    const foreignPromise = vm.runInNewContext("Promise.resolve([1, 2])");
    const foreignResults = await table
      .vectorSearch([foreignPromise, [3, 4]])
      .limit(1)
      .toArray();
    expect(foreignResults).toHaveLength(2);
    expect(
      foreignResults.map(({ query_index, label }) => [query_index, label]),
    ).toEqual(
      expect.arrayContaining([
        [0, "first"],
        [1, "second"],
      ]),
    );
  });

  it("rejects with the original error when the first promised vector fails", async () => {
    const failure = new Error("first vector rejected");
    const query = table.vectorSearch([Promise.reject(failure), [3, 4]]);

    await new Promise<void>((resolve) => setImmediate(resolve));
    await expect(query.toArray()).rejects.toBe(failure);
  });

  it.each([
    ["number[]", [3, 4]],
    ["Float32Array", new Float32Array([3, 4])],
    ["Float64Array", new Float64Array([3, 4])],
  ])(
    "ignores edits to a promised %s after it resolves",
    async (_type, vector) => {
      const promise = Promise.resolve(vector);
      const single = table.vectorSearch(promise).limit(1);
      const batch = table.vectorSearch([[1, 2], promise]).limit(1);
      await promise;
      vector[0] = 1;
      vector[1] = 2;

      const [hit] = await single.toArray();
      expect(hit.label).toBe("second");
      const hits = await batch.toArray();
      expect(hits.find((r) => r.query_index === 1).label).toBe("second");
    },
  );

  it("captures typed and Arrow vectors added to a deferred text search", async () => {
    class FirstRowEmbedding extends EmbeddingFunction<string> {
      ndims = () => 2;
      embeddingDataType = () => new Float32();
      computeSourceEmbeddings = async (data: string[]) =>
        data.map(() => [1, 2]);
    }
    getRegistry().register("first-row", { safeToRestore: true })(
      FirstRowEmbedding,
    );
    try {
      const db = await connect("memory://");
      const embedded = await db.createTable(
        "embedded",
        [
          { id: 1, text: "a", vector: [1, 2] },
          { id: 2, text: "b", vector: [3, 4] },
        ],
        {
          embeddingFunction: {
            sourceColumn: "text",
            function: new FirstRowEmbedding(),
          },
        },
      );
      const search = (vector: IntoVector) =>
        (embedded.search("a", "vector") as VectorQuery)
          .addQueryVector(vector)
          .limit(1);
      const vector = new Float32Array([3, 4]);
      const arrow = vectorFromArray([3, 4], new Float32());
      const query = search(vector);
      const arrowQuery = search(arrow as unknown as IntoVector);
      vector.set([1, 2]);
      arrow.set(0, 1);
      arrow.set(1, 2);

      for (const captured of [query, arrowQuery]) {
        const hits = await captured.toArray();
        expect(hits.find((r) => r.query_index === 1).id).toBe(2);
      }

      const nullable = vectorFromArray([3, null], new Float32());
      const invalid = search(nullable as unknown as IntoVector);
      nullable.set(1, 4);
      expect(nullable.get(1)).toBe(4);
      await expect(invalid.toArray()).rejects.toThrow(
        new TypeError("Query vector component at index 1 must be a number"),
      );
    } finally {
      getRegistry().reset();
    }
  });
});

describe("vectorSearch with vectors read back from a query", () => {
  const vectorType = new FixedSizeList(
    2,
    new Field("item", new Float32(), true),
  );
  let single: Table;
  let multi: Table;

  beforeAll(async () => {
    const db = await connect("memory://");
    single = await db.createTable("single", [
      { id: 1, vector: [1, 0] },
      { id: 2, vector: [0, 1] },
    ]);
    const rows = [
      {
        id: 1,
        vector: [
          [1, 0],
          [0, 1],
        ],
      },
      {
        id: 2,
        vector: [
          [0, 1],
          [1, 1],
        ],
      },
    ];
    multi = await db.createTable("multi", rows, {
      schema: new Schema([
        new Field("id", new Int32()),
        new Field("vector", new List(new Field("item", vectorType, true))),
      ]),
    });
  });

  it.each([
    ["vectorSearch", (vector: IntoVector) => single.vectorSearch(vector)],
    ["search", (vector: IntoVector) => single.search(vector)],
    ["nearestTo", (vector: IntoVector) => single.query().nearestTo(vector)],
    [
      "nearestTo with a promised vector",
      (vector: IntoVector) => single.query().nearestTo(Promise.resolve(vector)),
    ],
  ])("%s rejects null components in flat Arrow vectors", async (_, query) => {
    const search = async (component: number | null) => {
      const vector = vectorFromArray([1, component], new Float32());
      return query(vector as unknown as IntoVector)
        .limit(1)
        .toArray();
    };

    await expect(search(0)).resolves.toMatchObject([{ id: 1, _distance: 0 }]);
    await expect(search(null)).rejects.toThrow(
      new TypeError("Query vector component at index 1 must be a number"),
    );
  });

  it.each([false, true])(
    "rejects null components in an additional flat Arrow vector (promised: %s)",
    async (promised) => {
      const search = async (component: number | null) => {
        const vector = vectorFromArray([1, component], new Float32());
        const additional = vector as unknown as IntoVector;
        const rows = await single
          .vectorSearch([
            [0, 1],
            promised ? Promise.resolve(additional) : additional,
          ])
          .limit(1)
          .toArray();
        return rows.filter((row) => row.query_index === 1);
      };

      await expect(search(0)).resolves.toMatchObject([{ id: 1, _distance: 0 }]);
      await expect(search(null)).rejects.toThrow(
        new TypeError("Query vector component at index 1 must be a number"),
      );
    },
  );

  // biome-ignore lint/suspicious/noExplicitAny: rows of `toArray` are untyped
  const readVectors = async (table: Table): Promise<any[]> => {
    const rows = await table.query().toArray();
    return rows.sort((a, b) => a.id - b.id).map((row) => row.vector);
  };

  // biome-ignore lint/suspicious/noExplicitAny: rows of `toArray` are untyped
  const hits = async (table: Table, vector: any, method = "vectorSearch") => {
    const query =
      method === "search"
        ? (table.search(vector) as VectorQuery)
        : table.vectorSearch(vector);
    const rows = await query.distanceType("cosine").toArray();
    return rows.map((row) => [row.query_index, row.id, row._distance]);
  };

  it.each(["vectorSearch", "search"])(
    "%s accepts a multivector row",
    async (method) => {
      const [, vector] = await readVectors(multi);
      const expected = await hits(multi, [
        [0, 1],
        [1, 1],
      ]);
      expect(expected.map(([, id]) => id)).toEqual([2, 1]);

      expect(await hits(multi, vector, method)).toEqual(expected);
      expect(await hits(multi, [...vector], method)).toEqual(expected);
    },
  );

  it.each(["vectorSearch", "search"])(
    "%s accepts a batch of row vectors",
    async (method) => {
      const [first, second] = await readVectors(single);
      const expected = await hits(single, [
        [1, 0],
        [0, 1],
      ]);
      expect(expected).toHaveLength(4);

      for (const batch of [
        [first, second],
        [first, [0, 1]],
        [[1, 0], second],
        [first, new Float32Array([0, 1])],
        [first, Promise.resolve([0, 1])],
      ]) {
        expect(await hits(single, batch, method)).toEqual(expected);
      }
      expect(await hits(single, second, method)).toEqual(
        await hits(single, [0, 1]),
      );
    },
  );

  it.each(arrowVersions.map((arrow, i) => ({ major: 15 + i, arrow })))(
    "accepts vectors built with Arrow $major",
    // biome-ignore lint/suspicious/noExplicitAny: each Arrow version has its own types
    async ({ arrow }: { arrow: any }) => {
      const float = new arrow.Field("item", new arrow.Float32(), true);
      const vectors = [
        [0, 1],
        [1, 1],
      ];
      const multivector = arrow.vectorFromArray(
        vectors,
        new arrow.FixedSizeList(2, float),
      );
      const batch = vectors.map((vector) =>
        arrow.vectorFromArray(vector, new arrow.Float32()),
      );

      expect(await hits(multi, multivector)).toEqual(
        await hits(multi, vectors),
      );
      expect(await hits(single, batch)).toEqual(await hits(single, vectors));
    },
  );

  const readNullRows = async () => {
    const db = await connect("memory://");
    const rows = [
      { id: 1, vector: [[1, null]] },
      { id: 2, vector: [null, [0, 1]] },
      { id: 3, vector: [null, null] },
    ];
    const table = await db.createTable("nulls", rows, {
      schema: await multi.schema(),
    });
    return readVectors(table);
  };

  it("rejects nulls in a multivector row or a batch", async () => {
    const [nullComponent, nullVector] = await readNullRows();
    const [first] = await readVectors(single);

    await expect(hits(multi, nullComponent)).rejects.toThrow(
      "Query vector component at index 1 must be a number",
    );
    await expect(hits(multi, nullVector)).rejects.toThrow(
      "Query vector component at index 0 must be a number",
    );
    await expect(hits(single, [first, nullComponent.get(0)])).rejects.toThrow(
      "Query vector component at index 1 must be a number",
    );
  });

  it("still reads a multivector row with only nulls as zeros", async () => {
    const [, , onlyNulls] = await readNullRows();
    const search = async (vector: number[]) =>
      (await multi.vectorSearch(vector).distanceType("l2").toArray()).map(
        (row) => [row.id, row._distance],
      );

    const rows = await search(onlyNulls);
    expect(rows).toHaveLength(2);
    expect(rows).toEqual(await search([0, 0]));
  });
});

describe("Query empty results", () => {
  let tmpDir: tmp.DirResult;
  let table: Table;

  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(tmpDir.name);
    const schema = new Schema(
      [
        new Field("id", new Int64(), false),
        new Field(
          "text",
          new Utf8(),
          true,
          new Map([["description", "searchable text"]]),
        ),
        new Field(
          "vector",
          new FixedSizeList(2, new Field("item", new Float32())),
          true,
        ),
      ],
      new Map([["source", "empty-query-regression"]]),
    );
    table = await db.createTable(
      "test",
      makeArrowTable([{ id: 1n, text: "hello", vector: [1, 2] }], { schema }),
    );
  });

  afterEach(() => {
    tmpDir.removeCallback();
  });

  it.each([
    {
      name: "filtered scan",
      query: (table: Table) => table.query().where("id < 0"),
      fields: ["id", "text", "vector"],
    },
    {
      name: "zero limit",
      query: (table: Table) => table.query().limit(0),
      fields: ["id", "text", "vector"],
    },
    {
      name: "column projection",
      query: (table: Table) =>
        table.query().where("id < 0").select(["text", "id"]),
      fields: ["text", "id"],
    },
    {
      name: "dynamic projection",
      query: (table: Table) =>
        table.query().where("id < 0").select({ doubled: "id * 2" }),
      fields: ["doubled"],
    },
    {
      name: "filtered vector search",
      query: (table: Table) =>
        table.search([0.5, 0.5]).where("id < 0").limit(3),
      fields: ["id", "text", "vector", "_distance"],
    },
    {
      name: "vector projection with row id",
      query: (table: Table) =>
        table
          .vectorSearch([0.5, 0.5])
          .where("id < 0")
          .select(["id"])
          .withRowId(),
      fields: ["id", "_distance", "_rowid"],
    },
    {
      name: "fast search without an index",
      query: (table: Table) => table.search([0.5, 0.5]).fastSearch(),
      fields: ["id", "text", "vector", "_distance"],
    },
    {
      name: "take with no offsets",
      query: (table: Table) => table.takeOffsets([]).select(["text"]),
      fields: ["text"],
    },
  ])("preserves the output schema for $name", async ({ query, fields }) => {
    const result = await query(table).toArrow({ maxBatchLength: 1 });

    expect(result.numRows).toBe(0);
    expect(result.schema.fields.map((field) => field.name)).toEqual(fields);
    for (const name of fields) {
      expect(result.getChild(name)).not.toBeNull();
      expect(result.getChild(name)?.length).toBe(0);
    }
  });

  it("preserves types, nullability, and metadata", async () => {
    const result = await table.query().where("id < 0").toArrow();
    const schema = await table.schema();

    expect(result.schema).toEqual(schema);
    expect(result.getChild("id")?.type.toString()).toBe("Int64");
    expect(result.schema.fields[0].nullable).toBe(false);
    expect(result.schema.fields[1].metadata.get("description")).toBe(
      "searchable text",
    );
    expect(result.schema.metadata.get("source")).toBe("empty-query-regression");
  });

  it("restores the Embedded flat vector scan when fast search is disabled", async () => {
    const query = table.vectorSearch([1, 2]).bypassVectorIndex().fastSearch();
    expect(await query.toArray()).toEqual([]);
    const rows = await query.fastSearch(false).toArray();
    expect(rows.map((row) => row.id)).toEqual([1n]);
  });

  it("preserves the score column for full-text search with no matches", async () => {
    await table.createIndex("text", { config: Index.fts() });
    const result = await table
      .search("missing", "fts")
      .select(["id"])
      .toArrow();

    expect(result.numRows).toBe(0);
    expect(result.schema.fields.map((field) => field.name)).toEqual([
      "id",
      "_score",
    ]);
    expect(result.getChild("_score")?.type.toString()).toBe("Float32");
  });
});

describe("Search pagination", () => {
  let tmpDir: tmp.DirResult;
  let table: Table;

  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(tmpDir.name);
    const schema = new Schema([
      new Field("id", new Int64(), false),
      new Field("text", new Utf8(), false),
      new Field(
        "vector",
        new FixedSizeList(2, new Field("item", new Float32())),
        false,
      ),
    ]);
    const data = makeArrowTable(
      [
        { id: 1n, text: "common", vector: [0, 0] },
        { id: 2n, text: "common common", vector: [1, 1] },
        { id: 3n, text: "common common common", vector: [2, 2] },
        { id: 4n, text: "common common common common", vector: [3, 3] },
      ],
      { schema },
    );
    table = await db.createTable("test", data);
  });

  afterEach(() => {
    tmpDir.removeCallback();
  });

  it("applies offset after the vector search limit", async () => {
    const allResults = await table
      .vectorSearch([0, 0])
      .select(["id"])
      .limit(4)
      .toArray();
    const secondPage = await table
      .vectorSearch([0, 0])
      .select(["id"])
      .limit(2)
      .offset(2)
      .toArray();

    expect(allResults).toHaveLength(4);
    expect(secondPage).toHaveLength(2);
    expect(secondPage.map((row) => row.id)).toEqual(
      allResults.slice(2, 4).map((row) => row.id),
    );
  });

  it("applies offset after the full-text search limit", async () => {
    await table.createIndex("text", { config: Index.fts() });

    const allResults = await table
      .search("common", "fts")
      .select(["id"])
      .limit(4)
      .toArray();
    const secondPage = await table
      .search("common", "fts")
      .select(["id"])
      .limit(2)
      .offset(2)
      .toArray();

    expect(allResults).toHaveLength(4);
    expect(secondPage).toHaveLength(2);
    expect(secondPage.map((row) => row.id)).toEqual(
      allResults.slice(2, 4).map((row) => row.id),
    );
  });
});

describe("Query orderBy", () => {
  let tmpDir: tmp.DirResult;
  let table: Table;

  beforeEach(async () => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(tmpDir.name);

    // Create table with numeric data for sorting
    const schema = new Schema([
      new Field("id", new Int64(), true),
      new Field("score", new Float32(), true),
      new Field("name", new Utf8(), true),
    ]);

    const data = makeArrowTable(
      [
        { id: 1n, score: 3.5, name: "charlie" },
        { id: 2n, score: 1.2, name: "alice" },
        { id: 3n, score: 2.8, name: "bob" },
        { id: 4n, score: 0.5, name: "david" },
        { id: 5n, score: 4.1, name: "eve" },
      ],
      { schema },
    );
    table = await db.createTable("test", data);
  });

  afterEach(() => {
    tmpDir.removeCallback();
  });

  it("should sort by single column ascending", async () => {
    const results = await table
      .query()
      .orderBy({ columnName: "score", ascending: true, nullsFirst: false })
      .toArray();

    expect(results.length).toBe(5);
    // Verify ascending order
    expect(results[0].score).toBeCloseTo(0.5, 0.001);
    expect(results[1].score).toBeCloseTo(1.2, 0.001);
    expect(results[2].score).toBeCloseTo(2.8, 0.001);
    expect(results[3].score).toBeCloseTo(3.5, 0.001);
    expect(results[4].score).toBeCloseTo(4.1, 0.001);
  });

  it("should sort by single column descending", async () => {
    const results = await table
      .query()
      .orderBy({ columnName: "score", ascending: false, nullsFirst: false })
      .toArray();

    expect(results.length).toBe(5);
    // Verify descending order
    expect(results[0].score).toBeCloseTo(4.1, 0.001);
    expect(results[1].score).toBeCloseTo(3.5, 0.001);
    expect(results[2].score).toBeCloseTo(2.8, 0.001);
    expect(results[3].score).toBeCloseTo(1.2, 0.001);
    expect(results[4].score).toBeCloseTo(0.5, 0.001);
  });

  it("should use ascending as default direction", async () => {
    const results = await table
      .query()
      .orderBy({ columnName: "score" })
      .toArray();

    expect(results.length).toBe(5);
    // Verify ascending order (default)
    expect(results[0].score).toBeCloseTo(0.5, 0.001);
    expect(results[1].score).toBeCloseTo(1.2, 0.001);
    expect(results[2].score).toBeCloseTo(2.8, 0.001);
    expect(results[3].score).toBeCloseTo(3.5, 0.001);
    expect(results[4].score).toBeCloseTo(4.1, 0.001);
  });

  it("should sort by string column", async () => {
    const results = await table
      .query()
      .orderBy({ columnName: "name" })
      .toArray();

    expect(results.length).toBe(5);
    // Verify alphabetical order
    expect(results[0].name).toBe("alice");
    expect(results[1].name).toBe("bob");
    expect(results[2].name).toBe("charlie");
    expect(results[3].name).toBe("david");
    expect(results[4].name).toBe("eve");
  });

  it("should support method chaining with where", async () => {
    const results = await table
      .query()
      .where("score > 2.0")
      .orderBy({ columnName: "score" })
      .toArray();
    expect(results.length).toBe(3);
    // Verify filtered and sorted
    expect(results[0].score).toBeCloseTo(2.8, 0.001);
    expect(results[1].score).toBeCloseTo(3.5, 0.001);
    expect(results[2].score).toBeCloseTo(4.1, 0.001);
  });

  it("should combine repeated where clauses with AND", async () => {
    const results = await table
      .query()
      .where("score > 1.0")
      .where("score < 3.0")
      .orderBy({ columnName: "score" })
      .toArray();
    // Only rows matching both predicates should be returned, rather than the
    // second where() silently replacing the first.
    expect(results.length).toBe(2);
    expect(results[0].score).toBeCloseTo(1.2, 0.001);
    expect(results[1].score).toBeCloseTo(2.8, 0.001);
  });

  it("should support method chaining with limit", async () => {
    const results = await table
      .query()
      .orderBy({ columnName: "score", ascending: false })
      .limit(3)
      .toArray();

    expect(results.length).toBe(3);
    // Verify top 3 in descending order
    expect(results[0].score).toBeCloseTo(4.1, 0.001);
    expect(results[1].score).toBeCloseTo(3.5, 0.001);
    expect(results[2].score).toBeCloseTo(2.8, 0.001);
  });

  it("should support method chaining with offset", async () => {
    const results = await table
      .query()
      .orderBy({ columnName: "score" })
      .offset(2)
      .limit(2)
      .toArray();

    expect(results.length).toBe(2);
    // Verify results skip first 2 and take next 2
    expect(results[0].score).toBeCloseTo(2.8, 0.001);
    expect(results[1].score).toBeCloseTo(3.5, 0.001);
  });

  it("should support method chaining with select", async () => {
    const results = await table
      .query()
      .orderBy({ columnName: "name" })
      .select(["name", "score"])
      .toArray();

    expect(results.length).toBe(5);
    // Verify only selected columns are present
    expect(Object.keys(results[0])).toEqual(["name", "score"]);
    expect(Object.keys(results[4])).toEqual(["name", "score"]);
    // Verify sorted by name
    expect(results[0].name).toBe("alice");
    expect(results[4].name).toBe("eve");
  });

  it("should support complex method chaining", async () => {
    const results = await table
      .query()
      .where("score > 1.0")
      .orderBy({ columnName: "score", ascending: false })
      .limit(3)
      .select(["id", "score", "name"])
      .toArray();

    expect(results.length).toBe(3);
    // Verify filtered, sorted, limited, and projected
    expect(results[0].score).toBeCloseTo(4.1, 0.001);
    expect(results[1].score).toBeCloseTo(3.5, 0.001);
    expect(results[2].score).toBeCloseTo(2.8, 0.001);
    expect(Object.keys(results[0])).toEqual(["id", "score", "name"]);
  });

  it("should support multi-column ordering and null placement", async () => {
    const schema = new Schema([
      new Field("group", new Int64(), true),
      new Field("score", new Float32(), true),
      new Field("name", new Utf8(), true),
    ]);

    const data = makeArrowTable(
      [
        { group: 1n, score: null, name: "z" },
        { group: 1n, score: 1.0, name: "b" },
        { group: 1n, score: 1.0, name: "a" },
        { group: 2n, score: 0.5, name: "c" },
      ],
      { schema },
    );
    const nullTable = await (await connect(tmpDir.name)).createTable(
      "test_multi_order",
      data,
      { mode: "overwrite" },
    );

    const results = await nullTable
      .query()
      .orderBy([
        { columnName: "group", ascending: true, nullsFirst: false },
        { columnName: "score", ascending: true, nullsFirst: true },
        { columnName: "name", ascending: true, nullsFirst: false },
      ])
      .toArray();

    expect(results.map((r) => [r.group, r.score, r.name])).toEqual([
      [1n, null, "z"],
      [1n, 1.0, "a"],
      [1n, 1.0, "b"],
      [2n, 0.5, "c"],
    ]);
  });
});

describe("IVF search effort", () => {
  let directory: tmp.DirResult;
  let table: Table;
  const vector = Array.from({ length: 16 }, (_, i) => (i === 0 ? 1 : 0));

  beforeEach(async () => {
    directory = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(directory.name);
    const rows = Array.from({ length: 512 }, (_, id) => ({
      id,
      // Keep all eight exact neighbors together even if random IVF training
      // splits the first cluster. This tests effort, not training recall.
      vector:
        id < 8
          ? [...vector]
          : Array.from(
              { length: 16 },
              (_, j) =>
                (Math.floor(id / 32) === j ? 1 : 0) +
                Math.sin(id * 17 + j) * 0.001,
            ),
    }));
    table = await db.createTable("effort", rows.slice(0, 256));
    await table.add(rows.slice(256));
    await table.createIndex("vector", {
      config: Index.ivfFlat({ numPartitions: 16 }),
    });
  });

  afterEach(() => {
    directory.removeCallback();
  });

  it.each([
    [null, 6],
    [0, 1],
    [0.1, 2],
    [0.25, 4],
    [0.5, 6],
    [0.75, 10],
    [1, 16],
  ])(
    "preserves effort %s through execution and probe precedence",
    async (effort, expected) => {
      const partitions = async (query: ReturnType<Table["vectorSearch"]>) => {
        const plan = await query.limit(8).analyzePlan();
        const matches = [...plan.matchAll(/partitions_searched=(\d+)/g)];
        expect(matches.length).toBeGreaterThan(0);
        return matches.reduce((total, match) => total + Number(match[1]), 0);
      };
      expect(
        await partitions(table.vectorSearch(vector).searchEffort(effort)),
      ).toBe(expected);
      expect(
        await partitions(
          table.vectorSearch(vector).nprobes(1).searchEffort(effort),
        ),
      ).toBe(effort === null ? 1 : expected);
      expect(
        await partitions(
          table.vectorSearch(vector).searchEffort(effort).nprobes(1),
        ),
      ).toBe(effort === null ? 1 : expected);
      expect(
        await partitions(
          table
            .vectorSearch(vector)
            .searchEffort(effort)
            .nprobes(1)
            .searchEffort(null),
        ),
      ).toBe(1);
      expect(
        await partitions(
          table.vectorSearch(vector).searchEffort(effort).maximumNprobes(2),
        ),
      ).toBeLessThanOrEqual(2);
      const actual = await table
        .vectorSearch(vector)
        .searchEffort(effort)
        .limit(8)
        .toArray();
      const exact = await table
        .vectorSearch(vector)
        .bypassVectorIndex()
        .limit(8)
        .toArray();
      const ids = new Set(exact.map((row) => row.id));
      expect(
        actual.filter((row) => ids.has(row.id)).length / 8,
      ).toBeGreaterThanOrEqual(0.5);
    },
  );

  it.each([
    -0.1,
    1.1,
    Number.NaN,
    Number.POSITIVE_INFINITY,
    Number.NEGATIVE_INFINITY,
  ])("rejects invalid effort %s before execution", (effort) => {
    expect(() => table.vectorSearch(vector).searchEffort(effort)).toThrow(
      "search_effort must be finite and in [0, 1]",
    );
    expect(() =>
      table.vectorSearch(vector).fullTextSearch("dog").searchEffort(effort),
    ).toThrow("search_effort must be finite and in [0, 1]");
  });
});

describe("Query result metadata", () => {
  let dir: tmp.DirResult;
  let table: Table;

  beforeEach(async () => {
    dir = tmp.dirSync({ unsafeCleanup: true });
    const db = await connect(dir.name);
    table = await db.createTable("docs", [
      { id: 1, text: "cat", vector: [0, 0] },
      { id: 2, text: "cat dog", vector: [0, 1] },
      { id: 3, text: "dog", vector: [1, 0] },
    ]);
  });

  afterEach(() => dir.removeCallback());

  it("keeps metadata pending until EOF and retains it after close", async () => {
    const result = await table
      .query()
      .limit(1)
      .toResult({ trackTotalHits: true });
    expect((await result.batches.next()).value.numRows).toEqual(1);
    expect(() => result.metadata()).toThrow(MetadataPendingError);
    expect(await result.finish()).toEqual({
      totalHits: { value: 3n, relation: "eq" },
    });
    await result.close();
    expect(result.metadata().totalHits?.value).toEqual(3n);
    expect(await (await table.query().toResult()).finish()).toEqual({});
  });

  it("preserves ranking with a capped count and cancels on break", async () => {
    await table.createIndex("text", { config: Index.fts() });
    const query = table.query().fullTextSearch("cat dog").limit(1);
    const capped = await query.toResult({ trackTotalHits: 2n });
    expect(await capped.finish()).toEqual({
      totalHits: { value: 2n, relation: "gte" },
    });
    const early = await query.toResult({ trackTotalHits: true });
    for await (const batch of early.batches) {
      expect(batch.numRows).toEqual(1);
      break;
    }
    expect(() => early.metadata()).toThrow(MetadataCancelledError);
    await expect(
      table.vectorSearch([0, 0]).toResult({ trackTotalHits: true }),
    ).rejects.toThrow(UnsupportedMetadataError);
  });

  it("normalizes threshold boundaries and accepts the largest u64", async () => {
    const query = table.query().limit(1);
    for (const [cap, value, relation] of [
      [2n, 2n, "gte"],
      [3, 3n, "gte"],
      [4n, 3n, "eq"],
      [(1n << 64n) - 1n, 3n, "eq"],
    ] as const) {
      const result = await query.toResult({ trackTotalHits: cap });
      expect((await result.finish()).totalHits).toEqual({ value, relation });
    }
  });

  it.each([0n, -1, 0.5, Number.MAX_SAFE_INTEGER + 1, 1n << 64n])(
    "rejects invalid cap %s",
    async (cap) => {
      await expect(
        table.query().toResult({ trackTotalHits: cap }),
      ).rejects.toThrow(RangeError);
    },
  );
});

describe("useScalarIndex", () => {
  let tmpDir: tmp.DirResult;

  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });

  afterEach(() => {
    tmpDir.removeCallback();
  });

  it("scans instead of using a scalar index without changing results", async () => {
    const db = await connect(tmpDir.name);
    const table = await db.createTable(
      "items",
      Array.from({ length: 1000 }, (_, id) => ({ id, vector: [id, 1] })),
    );
    await table.createIndex("id", { config: Index.btree() });
    const filter = "id >= 100 AND id < 150";
    const usesScalarIndex = (plan: string) =>
      plan.includes("ScalarIndexQuery") || plan.includes("MaterializeIndex");
    const ids = (rows: Array<{ id: number }>) =>
      rows.map((row) => row.id).sort((a, b) => a - b);

    const indexed = table.query().where(filter);
    const scanned = table.query().where(filter).useScalarIndex(false);
    expect(usesScalarIndex(await indexed.explainPlan(true))).toBe(true);
    expect(usesScalarIndex(await scanned.explainPlan(true))).toBe(false);
    const expected = Array.from({ length: 50 }, (_, i) => 100 + i);
    expect(ids(await indexed.toArray())).toEqual(expected);
    expect(ids(await scanned.toArray())).toEqual(expected);

    const vectorSearch = () =>
      table.vectorSearch([120, 1]).where(filter).limit(5);
    expect(usesScalarIndex(await vectorSearch().explainPlan(true))).toBe(true);
    expect(
      usesScalarIndex(
        await vectorSearch().useScalarIndex(false).explainPlan(true),
      ),
    ).toBe(false);
    expect(ids(await vectorSearch().useScalarIndex(false).toArray())).toEqual(
      ids(await vectorSearch().toArray()),
    );
  });
});

describe("ignoredScalarIndices", () => {
  let tmpDir: tmp.DirResult;

  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });

  afterEach(() => {
    tmpDir.removeCallback();
  });

  it("skips the named index without changing results", async () => {
    const db = await connect(tmpDir.name);
    const table = await db.createTable(
      "items",
      Array.from({ length: 1000 }, (_, a) => ({ a, b: a % 100 })),
    );
    await table.createIndex("a", { config: Index.btree(), name: "a_idx" });
    await table.createIndex("b", { config: Index.btree(), name: "b_idx" });
    const filter = "a < 500 AND b < 50";
    const ids = (rows: Array<{ a: number }>) =>
      rows.map((row) => row.a).sort((x, y) => x - y);
    const expected = Array.from({ length: 500 }, (_, a) => a).filter(
      (a) => a % 100 < 50,
    );

    const plan = await table
      .query()
      .where(filter)
      .ignoredScalarIndices(["b_idx"])
      .explainPlan(true);
    expect(plan).toContain("@a_idx");
    expect(plan).not.toContain("@b_idx");
    expect(plan.split("refine_filter=")[1].split("\n")[0]).toContain("b <");

    expect(ids(await table.query().where(filter).toArray())).toEqual(expected);
    expect(
      ids(
        await table
          .query()
          .where(filter)
          .ignoredScalarIndices(["a_idx", "b_idx"])
          .toArray(),
      ),
    ).toEqual(expected);

    await expect(
      table.countRows(filter, { ignoredScalarIndices: ["b_idx"] }),
    ).resolves.toBe(expected.length);
    await expect(
      table.countRows(filter, { useScalarIndex: false }),
    ).resolves.toBe(expected.length);

    await expect(
      table
        .query()
        .where(filter)
        .ignoredScalarIndices(["missing_idx"])
        .toArray(),
    ).rejects.toThrow("missing_idx");
    await expect(
      table.countRows(filter, { ignoredScalarIndices: ["missing_idx"] }),
    ).rejects.toThrow("missing_idx");
  });
});

describe("Query parseJson with wide schemas", () => {
  const rowCount = 30;
  const columnPairs = 20;
  const json = (row: number, col: number) =>
    JSON.stringify({ row, col, nested: { value: row * col } });
  let table: Table;

  beforeAll(async () => {
    const db = await connect("memory://");
    const fields: Field[] = [new Field("id", new Int32(), false)];
    for (let col = 0; col < columnPairs; col++) {
      fields.push(makeJsonField(`json_${col}`));
      fields.push(new Field(`text_${col}`, new Utf8(), true));
    }
    fields.push(
      new Field(
        "nested",
        new Struct([makeJsonField("payload"), new Field("label", new Utf8())]),
        true,
      ),
    );
    table = await db.createEmptyTable("wide_json", new Schema(fields));
    await table.add(
      Array.from({ length: rowCount }, (_, row) => {
        const record: Record<string, unknown> = { id: row };
        for (let col = 0; col < columnPairs; col++) {
          // Every third JSON value and every fifth text value is null.
          record[`json_${col}`] = (row + col) % 3 === 0 ? null : json(row, col);
          record[`text_${col}`] = (row + col) % 5 === 0 ? null : json(row, col);
        }
        record.nested =
          row % 4 === 0 ? null : { payload: json(row, 0), label: json(row, 1) };
        return record;
      }),
    );
  });

  it("looks up each field once per result, not once per row value", async () => {
    const originalFind = Array.prototype.find;
    let fieldScans = 0;
    const spy = jest
      .spyOn(Array.prototype, "find")
      .mockImplementation(function (this: unknown[], ...args: unknown[]) {
        if (this[0] instanceof Field) {
          fieldScans += 1;
        }
        return (originalFind as (...a: unknown[]) => unknown).apply(this, args);
      } as typeof Array.prototype.find);
    try {
      const rows = await table.query().toArray({ parseJson: true });
      expect(rows).toHaveLength(rowCount);
    } finally {
      spy.mockRestore();
    }
    // Rows times columns is 1,260 scans if each value looks its field up.
    expect(fieldScans).toBeLessThan(rowCount);
  });

  it("parses JSON columns and leaves other values unchanged", async () => {
    const raw = await table.query().toArray();
    const rows = await table
      .query()
      .where("id >= 0")
      .toArray({ parseJson: true });
    const rawById = new Map(raw.map((row) => [row.id, row]));
    expect(rows).toHaveLength(rowCount);
    for (const row of rows) {
      const source = rawById.get(row.id);
      expect(Object.keys(row)).toEqual(Object.keys(source));
      for (let col = 0; col < columnPairs; col++) {
        const jsonValue = source[`json_${col}`];
        expect(row[`json_${col}`]).toEqual(
          jsonValue === null ? null : JSON.parse(jsonValue),
        );
        expect(row[`text_${col}`]).toBe(source[`text_${col}`]);
      }
      if (row.id % 4 === 0) {
        expect(row.nested).toBeNull();
      } else {
        expect(row.nested.payload).toEqual(JSON.parse(json(row.id, 0)));
        expect(row.nested.label).toBe(json(row.id, 1));
      }
    }
  });

  it("parses only the projected JSON columns", async () => {
    const rows = await table
      .query()
      .select(["id", "json_3", "text_3", "json_17"])
      .toArray({ parseJson: true });
    expect(rows).toHaveLength(rowCount);
    for (const row of rows) {
      expect(Object.keys(row).sort()).toEqual(
        ["id", "json_17", "json_3", "text_3"].sort(),
      );
      expect(row.json_3).toEqual(
        (row.id + 3) % 3 === 0 ? null : JSON.parse(json(row.id, 3)),
      );
      expect(row.text_3).toBe((row.id + 3) % 5 === 0 ? null : json(row.id, 3));
    }
  });
});

describe("a query result that is not read to the end", () => {
  it("closes its native stream once", async () => {
    const db = await connect("memory://");
    const table = await db.createTable("partial", [{ id: 1 }], {
      storageOptions: { newTableEnableStableRowIds: "true" },
    });
    await table.add([{ id: 2 }]);
    const close = jest.spyOn(NativeBatchIterator.prototype, "close");
    const closes = async (read: () => Promise<unknown>) => {
      close.mockClear();
      await read();
      return close.mock.calls.length;
    };
    const error = new Error("stop");
    try {
      const stops: [string, () => Promise<unknown>][] = [
        [
          "break",
          async () => {
            for await (const batch of table.query()) {
              expect(batch.numRows).toBe(1);
              break;
            }
          },
        ],
        [
          "throw",
          () =>
            expect(async () => {
              for await (const _batch of table.query()) {
                throw error;
              }
            }).rejects.toBe(error),
        ],
        [
          "return before the first batch",
          async () => table.query()[Symbol.asyncIterator]().return?.(),
        ],
        [
          "throw before the first batch",
          () =>
            expect(
              table.query()[Symbol.asyncIterator]().throw?.(error),
            ).rejects.toBe(error),
        ],
        [
          "delta reader with only its schema read",
          async () => {
            const reader = (await table.delta(1)).insertedRows();
            await reader.schema();
            await reader.return?.();
          },
        ],
      ];
      for (const [name, read] of stops) {
        expect([name, await closes(read)]).toEqual([name, 1]);
      }
      // The end of the stream already releases it.
      expect(await closes(() => table.query().toArray())).toBe(0);
    } finally {
      close.mockRestore();
      table.close();
      db.close();
    }
  });

  it("reads nothing more after close", async () => {
    const db = await connect("memory://");
    const table = await db.createTable("closed", [{ id: 1 }]);
    // A second fragment, so that a batch is left when the stream is closed.
    await table.add([{ id: 2 }]);
    const next = jest.spyOn(NativeBatchIterator.prototype, "next");
    try {
      const batches = table.query()[Symbol.asyncIterator]();
      await batches.next();
      const native = next.mock.contexts[0] as NativeBatchIterator;
      await native.close();
      await native.close();
      expect(await native.next()).toBeNull();
      expect(native.schema().length).toBeGreaterThan(0);
    } finally {
      next.mockRestore();
      table.close();
      db.close();
    }
  });

  it("stops for good when it is returned before the first batch", async () => {
    let finishClose: () => void = () => undefined;
    const closing = new Promise<void>((resolve) => {
      finishClose = resolve;
    });
    const native = { next: jest.fn(), close: jest.fn(() => closing) };
    const batches = RecordBatchIterator(
      Promise.resolve(native as unknown as NativeBatchIterator),
    );
    let returned = 0;
    const returns = [1, 2].map(async () => {
      await batches.return(undefined);
      returned += 1;
    });
    expect(await batches.next()).toEqual({ done: true, value: undefined });
    await new Promise((resolve) => setTimeout(resolve, 5));
    expect(returned).toBe(0);
    finishClose();
    await Promise.all(returns);
    expect(native.next).not.toHaveBeenCalled();
    expect(native.close).toHaveBeenCalledTimes(1);
  });

  it.each([
    [
      "throws",
      () => {
        throw new Error("close failed");
      },
    ],
    ["rejects", () => Promise.reject(new Error("close failed"))],
    ["is missing", undefined],
  ])("keeps the caller's error if close %s", async (_name, close) => {
    const batch = tableToIPC(makeArrowTable([{ id: 1 }]), "file");
    const native = { next: async () => batch, close };
    const error = new Error("stop");
    await expect(async () => {
      for await (const _batch of RecordBatchIterator(
        Promise.resolve(native as unknown as NativeBatchIterator),
      )) {
        throw error;
      }
    }).rejects.toBe(error);
  });
});

describe("RecordBatchIterator structured errors", () => {
  it("preserves LanceError subclass and code across toArray, toArrow, and async iteration", async () => {
    const db = await connect("memory://");
    const tbl = await db.createTable("stream_err", [
      { id: 1, text: "not_int" },
    ]);

    const capture = async (fn: () => Promise<unknown>): Promise<unknown> => {
      try {
        await fn();
        throw new Error("expected query to fail");
      } catch (err) {
        return err;
      }
    };

    const arrayErr = await capture(() =>
      tbl.query().select({ bad: "CAST(text AS INT)" }).toArray(),
    );
    const arrowErr = await capture(() =>
      tbl.query().select({ bad: "CAST(text AS INT)" }).toArrow(),
    );
    const iterErr = await capture(async () => {
      for await (const _ of tbl.query().select({ bad: "CAST(text AS INT)" })) {
        // drain
      }
    });

    for (const err of [arrayErr, arrowErr, iterErr]) {
      expect(err).toBeInstanceOf(LanceError);
      expect((err as LanceError).code).toBe("Lance");
      expect((err as Error).cause).toBeInstanceOf(Error);
    }

    tbl.close();
    db.close();
  });
});
