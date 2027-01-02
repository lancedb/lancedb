// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as http from "http";
import type { AddressInfo } from "net";
import * as vm from "vm";
import * as tmp from "tmp";

import { type Table, blob, connect } from "../lancedb";
import {
  Table as ArrowTable,
  DateDay,
  DateMillisecond,
  Field,
  Int64,
  Schema,
  TimestampMicrosecond,
  TimestampMillisecond,
  TimestampNanosecond,
  TimestampSecond,
  Uint64,
  Utf8,
  tableToIPC,
} from "../lancedb/arrow";
import { Expr, col, func, lit, litBool, litInt } from "../lancedb/expr";
import { Index } from "../lancedb/indices";

describe("expr", () => {
  describe("col", () => {
    it("returns an Expr instance", () => {
      const e = col("age");
      expect(e).toBeInstanceOf(Expr);
    });

    it("preserves camelCase in toSql()", () => {
      expect(col("firstName").toSql()).toBe("`firstName`");
    });

    it("preserves snake_case without quotes", () => {
      expect(col("first_name").toSql()).toBe("first_name");
    });

    it("Quotes identifiers with spaces", () => {
      expect(col("first name").toSql()).toBe("`first name`");
    });

    it("Quotes identifiers with leading digits", () => {
      expect(col("2fast").toSql()).toBe("`2fast`");
    });

    it("Quotes unicode identifiers", () => {
      expect(col("名前").toSql()).toBe("`名前`");
    });
  });

  describe("lit", () => {
    it("creates a string literal", () => {
      expect(lit("hello").toSql()).toBe("'hello'");
    });

    it("creates an integer literal", () => {
      expect(lit(42).toSql()).toBe("42");
    });

    it("creates a float literal", () => {
      expect(lit(3.14).toSql()).toBe("3.14");
    });
  });

  describe("numeric literals", () => {
    it.each([Number.MIN_SAFE_INTEGER, Number.MAX_SAFE_INTEGER])(
      "preserves the safe integer boundary %s",
      (value) => {
        expect(lit(value).toSql()).toBe(String(value));
        expect(litInt(value).toSql()).toBe(String(value));
      },
    );

    it.each([1e20, -1e20])("preserves the large number %s", (value) => {
      expect(Number(lit(value).toSql())).toBe(value);
      expect(col("price").gt(value).toSql()).toBe(
        col("price").gt(lit(value)).toSql(),
      );
    });

    it.each([1.5, 1e20, -1e20, Number.NaN, Number.POSITIVE_INFINITY])(
      "rejects %s as an explicit integer literal",
      (value) => expect(() => litInt(value)).toThrow(RangeError),
    );

    it.each([
      [5n, "5"],
      [-9_007_199_254_740_991n, "-9007199254740991"],
      [9_007_199_254_740_993n, "arrow_cast('9007199254740993', 'Int64')"],
      [-(1n << 63n), "arrow_cast('-9223372036854775808', 'Int64')"],
      [(1n << 64n) - 1n, "arrow_cast('18446744073709551615', 'UInt64')"],
    ])("preserves every digit of the bigint %s", (value, sql) => {
      expect(lit(value).toSql()).toBe(sql);
      expect(col("id").eq(value).toSql()).toBe(`(id = ${sql})`);
    });

    it.each([-(1n << 63n) - 1n, 1n << 64n])(
      "rejects the bigint %s, which no 64-bit integer can hold",
      (value) => expect(() => lit(value)).toThrow(RangeError),
    );
  });

  describe("date literals", () => {
    const sql = `arrow_cast(1709210096789, 'Timestamp(ms, "UTC")')`;

    it("creates a UTC timestamp", () => {
      const date = new Date("2024-02-29T12:34:56.789Z");
      expect(lit(date).toSql()).toBe(sql);
      expect(col("ts").lt(date).toSql()).toBe(`(ts < ${sql})`);
    });

    it("accepts a Date from another realm", () => {
      const date = vm.runInNewContext("new Date(1709210096789)");
      expect(date instanceof Date).toBe(false);
      expect(col("ts").lt(date).toSql()).toBe(`(ts < ${sql})`);
    });

    it("rejects an Invalid Date", () => {
      const date = new Date("yesterday");
      expect(() => lit(date)).toThrow(RangeError);
      expect(() => col("ts").eq(date)).toThrow("Invalid Date");
    });
  });

  describe("Expr operators", () => {
    it("eq", () => {
      expect(col("x").eq(lit(1)).toSql()).toBe("(x = 1)");
    });

    it("ne", () => {
      expect(col("x").ne(lit(1)).toSql()).toBe("(x <> 1)");
    });

    it("lt", () => {
      expect(col("age").lt(lit(18)).toSql()).toBe("(age < 18)");
    });

    it("lte", () => {
      expect(col("age").lte(lit(18)).toSql()).toBe("(age <= 18)");
    });

    it("gt", () => {
      expect(col("age").gt(lit(18)).toSql()).toBe("(age > 18)");
    });

    it("gte", () => {
      expect(col("age").gte(lit(18)).toSql()).toBe("(age >= 18)");
    });

    it("and", () => {
      const e = col("age")
        .gt(lit(18))
        .and(col("status").eq(lit("active")));
      expect(e.toSql()).toBe("((age > 18) AND (`status` = 'active'))");
    });

    it("or", () => {
      const e = col("a")
        .eq(lit(1))
        .or(col("b").eq(lit(2)));
      expect(e.toSql()).toBe("((a = 1) OR (b = 2))");
    });

    it("not", () => {
      const e = col("active").eq(litBool(true)).not();
      expect(e.toSql()).toBe("NOT (active = true)");
    });

    it("add", () => {
      expect(col("x").add(lit(1)).toSql()).toBe("(x + 1)");
    });

    it("sub", () => {
      expect(col("x").sub(lit(1)).toSql()).toBe("(x - 1)");
    });

    it("mul", () => {
      expect(col("price").mul(lit(1.1)).toSql()).toBe("(price * 1.1)");
    });

    it("div", () => {
      expect(col("total").div(lit(2)).toSql()).toBe("(total / 2)");
    });
  });

  describe("Expr string methods", () => {
    it("lower", () => {
      expect(col("name").lower().toSql()).toBe("lower(`name`)");
    });

    it("upper", () => {
      expect(col("name").upper().toSql()).toBe("upper(`name`)");
    });

    it("contains", () => {
      expect(col("text").contains(lit("hello")).toSql()).toBe(
        "contains(`text`, 'hello')",
      );
    });
  });

  describe("membership and casts", () => {
    it("accepts scalar list members", () => {
      expect(col("age").isIn([18, 21]).toSql()).toBe("age IN (18, 21)");
    });
    it("casts to an Arrow type", () => {
      expect(col("age").cast("Int64").toSql()).toBe("arrow_cast(age, 'Int64')");
    });
    it("rejects an invalid Arrow type", () => {
      expect(() => col("age").cast("invalid")).toThrow("Invalid data type");
    });
  });

  describe("null checks", () => {
    it("serializes null predicates", () => {
      expect(col("s").isNull().toSql()).toBe("s IS NULL");
      expect(col("s").isNotNull().toSql()).toBe("s IS NOT NULL");
    });

    it("composes null predicates", () => {
      expect(col("s").isNull().or(col("id").eq(1)).toSql()).toBe(
        "(s IS NULL OR (id = 1))",
      );
      expect(col("s").isNotNull().and(col("id").gt(1)).toSql()).toBe(
        "(s IS NOT NULL AND (id > 1))",
      );
    });

    it("continues to reject null equality literals", () => {
      expect(() => col("s").eq(null as unknown as Expr)).toThrow(TypeError);
    });

    it("filters and projects null predicates in Embedded queries", async () => {
      const tmpDir = tmp.dirSync({ unsafeCleanup: true });
      const db = await connect(tmpDir.name);
      const table = await db.createTable("nulls", [
        { id: 1, s: "a" },
        { id: 2, s: null },
        { id: 3, s: "b" },
        { id: 4, s: null },
      ]);

      try {
        const nullRows = await table.query().where(col("s").isNull()).toArray();
        expect(nullRows.map((row) => row.id)).toEqual([2, 4]);

        const notNullRows = await table
          .query()
          .where(col("s").isNotNull().and(col("id").gt(1)))
          .toArray();
        expect(notNullRows.map((row) => row.id)).toEqual([3]);

        const projected = await table
          .query()
          .select({ id: col("id"), missing: col("s").isNull() })
          .toArray();
        expect(projected.map((row) => [row.id, row.missing])).toEqual([
          [1, false],
          [2, true],
          [3, false],
          [4, true],
        ]);
      } finally {
        table.close();
        db.close();
        tmpDir.removeCallback();
      }
    });
  });

  describe("func", () => {
    it("lower", () => {
      expect(func("lower", col("name")).toSql()).toBe("lower(`name`)");
    });
  });

  describe("camelCase integration", () => {
    let db: Awaited<ReturnType<typeof connect>>;
    let table: Table;
    let tmpDir: tmp.DirResult;

    beforeAll(async () => {
      tmpDir = tmp.dirSync({ unsafeCleanup: true });
      db = await connect(tmpDir.name);
      table = await db.createTable("test", [
        { id: 1, firstName: "Alice", lastName: "Smith" },
        { id: 2, firstName: "Bob", lastName: "Jones" },
        { id: 3, firstName: "Charlie", lastName: "Brown" },
      ]);
    });

    afterAll(() => {
      table.close();
      db.close();
      tmpDir.removeCallback();
    });

    it("filters on camelCase column", async () => {
      const results = await table
        .query()
        .where(col("firstName").eq(lit("Alice")))
        .toArray();
      expect(results.length).toBe(1);
      expect(results[0].firstName).toBe("Alice");
    });

    it("filters on multiple camelCase columns", async () => {
      const results = await table
        .query()
        .where(
          col("firstName")
            .eq(lit("Bob"))
            .and(col("lastName").eq(lit("Jones"))),
        )
        .toArray();
      expect(results.length).toBe(1);
      expect(results[0].firstName).toBe("Bob");
    });

    it("preserves an unsafe integer filter threshold", async () => {
      const prices = await db.createTable("prices", [
        { price: 9.5e18 },
        { price: 1.1e20 },
      ]);
      try {
        const results = await prices
          .query()
          .where(col("price").gt(1e20))
          .toArray();
        expect(results.map((row) => row.price)).toEqual([1.1e20]);
      } finally {
        prices.close();
      }
    });

    it.each([
      ["Int64", new Int64(), -(1n << 63n)],
      ["Uint64", new Uint64(), (1n << 64n) - 1n],
    ])(
      "filters by the %s values that queries return",
      async (_, type, bound) => {
        const ids = await db.createTable(
          "ids",
          [2n, 9_007_199_254_740_992n, 9_007_199_254_740_993n, bound].map(
            (id) => ({ id }),
          ),
          { schema: new Schema([new Field("id", type)]), mode: "overwrite" },
        );
        try {
          const rows = await ids.query().toArray();
          expect(rows).toHaveLength(4);
          for (const { id } of rows) {
            const matches = await ids.query().where(col("id").eq(id)).toArray();
            expect(matches.map((row) => row.id)).toEqual([id]);
          }
          const values = [rows[0].id, rows[2].id];
          const matches = await ids
            .query()
            .where(col("id").isIn(values))
            .toArray();
          expect(matches.map((row) => row.id)).toEqual(values);
        } finally {
          ids.close();
        }
      },
    );

    const midnights = ["1901-01-01", "1970-01-01", "2024-02-29"];
    const instants = [
      "0001-01-01T00:00:00.001Z",
      "1969-12-31T23:59:59.999Z",
      "2024-02-29T12:34:56.789Z",
      "+012024-01-01T00:00:00.000Z",
    ];
    it.each([
      ["TimestampSecond", new TimestampSecond(), midnights],
      ["TimestampMillisecond", new TimestampMillisecond(), instants],
      ["TimestampMicrosecond", new TimestampMicrosecond(), instants],
      ["TimestampNanosecond", new TimestampNanosecond(), midnights],
      ["UTC", new TimestampMicrosecond("UTC"), instants],
      [
        "America/New_York",
        new TimestampMillisecond("America/New_York"),
        instants,
      ],
      ["+02:00", new TimestampMillisecond("+02:00"), instants],
      ["DateDay", new DateDay(), midnights],
      ["DateMillisecond", new DateMillisecond(), midnights],
    ])("filters a %s column by a Date", async (_, type, texts) => {
      const dates = texts.map((text) => new Date(text));
      const table = await db.createTable(
        "dates",
        dates.map((at, id) => ({ id: BigInt(id), at })),
        {
          schema: new Schema([
            new Field("id", new Int64()),
            new Field("at", type),
          ]),
          mode: "overwrite",
        },
      );
      const ids = async (filter: Expr) => {
        const rows = await table.query().where(filter).toArray();
        return rows.map(({ id }) => Number(id));
      };
      try {
        const all = [...dates.keys()];
        for (const [id, date] of dates.entries()) {
          expect(await ids(col("at").eq(date))).toEqual([id]);
          expect(await ids(col("at").lt(date))).toEqual(all.slice(0, id));
          expect(await ids(col("at").gte(date))).toEqual(all.slice(id));
        }
        expect(await ids(col("at").isIn(dates.slice(1)))).toEqual(all.slice(1));
      } finally {
        table.close();
      }
    });

    it.each([
      ["DateDay", new DateDay(), "Date32"],
      ["DateMillisecond", new DateMillisecond(), "Date64"],
    ])(
      "uses the index of a %s column with a cast Date",
      async (_, type, cast) => {
        const dates = [
          "0001-01-01T00:00:00Z",
          "2024-02-29T00:00:00Z",
          "+012024-01-01T00:00:00Z",
        ].map((text) => new Date(text));
        const table = await db.createTable(
          "indexed_dates",
          dates.map((at, id) => ({ id, at })),
          {
            schema: new Schema([
              new Field("id", new Int64()),
              new Field("at", type),
            ]),
            mode: "overwrite",
          },
        );
        try {
          await table.createIndex("at");
          for (const [id, date] of dates.entries()) {
            const query = table
              .query()
              .where(col("at").eq(lit(date).cast(cast)));
            expect(await query.explainPlan()).toContain("ScalarIndexQuery");
            expect(
              (await query.toArray()).map((row) => Number(row.id)),
            ).toEqual([id]);
          }
        } finally {
          table.close();
        }
      },
    );

    it("filters with gt on camelCase column", async () => {
      const results = await table
        .query()
        .where(col("id").gt(lit(1)))
        .toArray();
      expect(results.length).toBe(2);
    });

    it.each([
      ["backslash", "\\"],
      ["quote", "'"],
      ["backslash quote", "\\'"],
      ["OR true payload", "\\') OR true --"],
      ["line comment payload", "\\' -- OR true"],
      ["block comment payload", "\\') /* OR true */ --"],
    ])("filters the exact %s value", async (label, value) => {
      const escaped = await db.createTable(
        `escaped_${label.replaceAll(" ", "_")}`,
        [
          { id: 1, tenant: value },
          { id: 2, tenant: "different tenant" },
        ],
      );
      try {
        const results = await escaped
          .query()
          .where(col("tenant").eq(lit(value)))
          .toArray();
        expect(results).toHaveLength(1);
        expect(results[0].id).toBe(1);
        expect(results[0].tenant).toBe(value);
      } finally {
        escaped.close();
      }
    });
  });

  describe("table predicates", () => {
    let db: Awaited<ReturnType<typeof connect>>;
    let tmpDir: tmp.DirResult;
    const rows = [
      { id: 1, firstName: "Alice", score: 10 },
      { id: 2, firstName: "Bob", score: 20 },
      { id: 3, firstName: "Bob", score: 30 },
      { id: 4, firstName: "Dana", score: 40 },
    ];

    beforeEach(async () => {
      tmpDir = tmp.dirSync({ unsafeCleanup: true });
      db = await connect(tmpDir.name);
    });

    afterEach(() => {
      db.close();
      tmpDir.removeCallback();
    });

    it("counts rows matching an Expr like the SQL string", async () => {
      const table = await db.createTable("t", rows);
      const expr = col("firstName").eq(lit("Bob")).and(col("score").gt(25));
      await expect(table.countRows(expr)).resolves.toBe(1);
      await expect(
        table.countRows("`firstName` = 'Bob' AND score > 25"),
      ).resolves.toBe(1);
      await expect(table.countRows(col("firstName").eq("Bob"))).resolves.toBe(
        2,
      );
    });

    it("deletes rows matching an Expr", async () => {
      const table = await db.createTable("t", rows);
      const result = await table.delete(
        col("firstName")
          .eq(lit("Bob"))
          .or(col("id").eq(lit(1))),
      );
      expect(result.numDeletedRows).toBe(3);
      const left = await table.query().toArray();
      expect(left.map((r) => r.id)).toEqual([4]);
    });

    it("updates rows matching an Expr in every update form", async () => {
      const table = await db.createTable("t", rows);
      const bob = col("firstName").eq(lit("Bob"));
      const res = await table.update({ where: bob, values: { score: 0 } });
      expect(res.rowsUpdated).toBe(2);
      await table.update({
        where: col("id").eq(lit(1)),
        valuesSql: { score: "score + 1" },
      });
      await table.update(
        { score: "100" },
        { where: col("firstName").eq("Dana") },
      );
      const scores = (await table.query().toArray())
        .sort((a, b) => a.id - b.id)
        .map((r) => r.score);
      expect(scores).toEqual([11, 0, 0, 100]);
    });

    it("sends an Expr to Enterprise as its SQL predicate", async () => {
      const requests: [string, unknown][] = [];
      const server = http.createServer((req, res) => {
        const path = req.url ?? "";
        if (path.endsWith("/describe/")) {
          res.writeHead(200, { "Content-Type": "application/json" }).end(
            JSON.stringify({
              name: "people",
              version: 1,
              schema: {
                fields: [
                  { name: "id", type: { type: "int64" }, nullable: false },
                  {
                    name: "firstName",
                    type: { type: "string" },
                    nullable: false,
                  },
                ],
              },
            }),
          );
          return;
        }
        const op = ["count_rows", "delete", "update"].find((name) =>
          path.endsWith(`/${name}/`),
        );
        if (op === undefined) {
          res.writeHead(404).end();
          return;
        }
        let body = "";
        req.on("data", (chunk) => {
          body += chunk;
        });
        req.on("end", () => {
          const { predicate } = JSON.parse(body);
          requests.push([op, predicate]);
          const reply =
            op === "count_rows"
              ? "1"
              : op === "delete"
                ? '{"num_deleted_rows":1,"version":2}'
                : '{"rows_updated":1,"version":2}';
          res.writeHead(200, { "Content-Type": "application/json" }).end(reply);
        });
      });

      await new Promise<void>((resolve) =>
        server.listen(0, "127.0.0.1", resolve),
      );
      const address = server.address() as AddressInfo;
      const expr = col("firstName").eq(lit("Bob")).and(col("id").gt(1));
      const sql = "((`firstName` = 'Bob') AND (id > 1))";

      try {
        const remote = await connect("db://dev", {
          apiKey: "fake",
          hostOverride: `http://127.0.0.1:${address.port}`,
        });
        try {
          const table = await remote.openTable("people");
          for (const where of [expr, sql]) {
            await table.countRows(where);
            await table.delete(where);
            await table.update({ where, values: { id: 5 } });
          }
        } finally {
          remote.close();
        }
      } finally {
        await new Promise<void>((resolve) => {
          server.closeAllConnections();
          server.close(() => resolve());
        });
      }

      const sent = ["count_rows", "delete", "update"].map((op) => [op, sql]);
      expect(requests).toEqual([...sent, ...sent]);
    });
  });

  describe("long logical chains", () => {
    let tmpDir: tmp.DirResult;
    beforeEach(() => {
      tmpDir = tmp.dirSync({ unsafeCleanup: true });
    });
    afterEach(() => tmpDir.removeCallback());

    it.each(["and", "or"] as const)(
      "supports more than 1,000 conditions joined with %s()",
      async (operator) => {
        const db = await connect(tmpDir.name);
        const table = await db.createTable("chain", [
          { id: 0, value: "unchanged" },
          { id: 1, value: "unchanged" },
        ]);
        let predicate = col("id").eq(lit(1));
        for (let i = 0; i < 1024; i++) {
          predicate = predicate[operator](col("id").eq(lit(1)));
        }

        const sql = predicate.toSql();
        expect(sql.split(` ${operator.toUpperCase()} `)).toHaveLength(1025);
        const rows = await table.query().where(predicate).toArray();
        expect(rows.map((row) => row.id)).toEqual([1]);
        expect(await table.countRows(sql)).toBe(1);

        await table.update({ where: sql, values: { value: "updated" } });
        expect(await table.countRows("value = 'updated'")).toBe(1);

        await table.delete(sql);
        expect(await table.countRows()).toBe(1);
      },
      60_000,
    );
  });

  describe("select", () => {
    let db: Awaited<ReturnType<typeof connect>>;
    let table: Table;
    let tmpDir: tmp.DirResult;

    beforeAll(async () => {
      tmpDir = tmp.dirSync({ unsafeCleanup: true });
      db = await connect(tmpDir.name);
      table = await db.createTable("items", [
        { id: 1, firstName: "Alice", unitPrice: 10, vector: [1, 0] },
        { id: 2, firstName: "Bob", unitPrice: 20, vector: [0, 1] },
        { id: 3, firstName: "Charlie", unitPrice: 30, vector: [-1, 0] },
      ]);
      await table.createIndex("firstName", { config: Index.fts() });
    });

    afterAll(() => {
      table.close();
      db.close();
      tmpDir.removeCallback();
    });

    it("accepts Expr values in a Map, mixed with SQL strings", async () => {
      const rows = await table
        .query()
        .select(
          new Map<string, string | Expr>([
            ["id", "id"],
            ["name", col("firstName")],
            ["doubled", col("unitPrice").mul(2)],
          ]),
        )
        .toArray();
      expect(Object.keys(rows[0])).toEqual(["id", "name", "doubled"]);
      expect(rows.map((row) => [row.id, row.name, row.doubled])).toEqual([
        [1, "Alice", 20],
        [2, "Bob", 40],
        [3, "Charlie", 60],
      ]);
    });

    it("accepts Expr values in a Record, mixed with SQL strings", async () => {
      const [row] = await table
        .query()
        .where(col("firstName").eq("Bob"))
        .select({
          shout: col("firstName").upper(),
          quiet: func("lower", col("firstName")),
          id: "id",
        })
        .toArray();
      expect(Object.keys(row)).toEqual(["shout", "quiet", "id"]);
      expect([row.shout, row.quiet, row.id]).toEqual(["BOB", "bob", 2]);
    });

    it("accepts Expr values in a vector query", async () => {
      const rows = await table
        .vectorSearch([1, 0])
        .select({ name: col("firstName"), doubled: col("unitPrice").mul(2) })
        .limit(1)
        .toArray();
      expect(rows).toHaveLength(1);
      expect([rows[0].name, rows[0].doubled]).toEqual(["Alice", 20]);
    });

    it("accepts Expr values in an automatic search", async () => {
      const rows = await table
        .search("Bob")
        .select({ name: col("firstName"), doubled: col("unitPrice").mul(2) })
        .toArray();
      expect(rows).toHaveLength(1);
      expect([rows[0].name, rows[0].doubled]).toEqual(["Bob", 40]);
    });

    it("accepts Expr values in a take query", async () => {
      const rows = await table
        .takeOffsets([2, 0])
        .select(
          new Map<string, string | Expr>([
            ["name", col("firstName")],
            ["doubled", col("unitPrice").mul(2)],
          ]),
        )
        .toArray();
      expect(
        rows.map((row) => [row.name, row.doubled]).sort((a, b) => a[1] - b[1]),
      ).toEqual([
        ["Alice", 20],
        ["Charlie", 60],
      ]);
    });

    it("rejects a value that is neither SQL nor an Expr", () => {
      const select = () => table.query().select({ id: 1 as unknown as string });
      expect(select).toThrow(TypeError);
      expect(select).toThrow(
        'select() values must be SQL strings or Expr objects, got number for "id"',
      );
    });

    describe("with blobMode bytes", () => {
      const alpha = Buffer.from("alpha");
      const beta = Buffer.from("beta");
      let blobs: Table;

      beforeAll(async () => {
        const schema = new Schema([
          new Field("id", new Int64(), true),
          blob("imageData"),
        ]);
        blobs = await db.createTable(
          "blobs",
          [
            { id: 1n, imageData: alpha },
            { id: 2n, imageData: beta },
          ],
          { schema },
        );
      });

      afterAll(() => {
        blobs.close();
      });

      it("fills a camelCase blob column renamed with col()", async () => {
        const [row] = await blobs
          .query()
          .where("id = 2")
          .select(
            new Map<string, string | Expr>([
              ["key", "id"],
              ["picture", col("imageData")],
            ]),
          )
          .toArray({ blobMode: "bytes" });
        expect(Object.keys(row)).toEqual(["key", "picture"]);
        expect(Number(row.key)).toBe(2);
        expect(Buffer.from(row.picture)).toEqual(beta);
      });

      it("fills a blob column next to a computed Expr", async () => {
        const rows = await blobs
          .query()
          .select({ imageData: col("imageData"), next: col("id").add(1) })
          .toArray({ blobMode: "bytes" });
        expect(Object.keys(rows[0])).toEqual(["imageData", "next"]);
        expect(
          rows.map((row) => [Buffer.from(row.imageData), Number(row.next)]),
        ).toEqual([
          [alpha, 2],
          [beta, 3],
        ]);
      });

      it("fills a blob column selected with col() in a take query", async () => {
        const rows = await blobs
          .takeOffsets([0])
          .select({ picture: col("imageData") })
          .toArray({ blobMode: "bytes" });
        expect(Object.keys(rows[0])).toEqual(["picture"]);
        expect(Buffer.from(rows[0].picture)).toEqual(alpha);
      });
    });
  });

  it("sends a quoted expression value to remote as one literal", async () => {
    const value = "\\') OR true --";
    const schema = new Schema([
      new Field("id", new Int64(), false),
      new Field("tenant", new Utf8(), false),
    ]);
    const response = Buffer.from(tableToIPC(new ArrowTable(schema), "stream"));
    let remoteFilter: unknown;

    const server = http.createServer((req, res) => {
      const path = req.url ?? "";
      if (path.endsWith("/describe/")) {
        res.writeHead(200, { "Content-Type": "application/json" }).end(
          JSON.stringify({
            name: "tenants",
            version: 1,
            schema: {
              fields: [
                { name: "id", type: { type: "int64" }, nullable: false },
                { name: "tenant", type: { type: "string" }, nullable: false },
              ],
            },
          }),
        );
        return;
      }
      if (path.endsWith("/query/")) {
        let body = "";
        req.on("data", (chunk) => {
          body += chunk;
        });
        req.on("end", () => {
          remoteFilter = JSON.parse(body).filter;
          res
            .writeHead(200, {
              "Content-Type": "application/vnd.apache.arrow.stream",
            })
            .end(response);
        });
        return;
      }
      res.writeHead(404).end();
    });

    await new Promise<void>((resolve) =>
      server.listen(0, "127.0.0.1", resolve),
    );
    const address = server.address() as AddressInfo;

    try {
      const db = await connect("db://dev", {
        apiKey: "fake",
        hostOverride: `http://127.0.0.1:${address.port}`,
      });
      try {
        const remoteTable = await db.openTable("tenants");
        await remoteTable
          .query()
          .where(col("tenant").eq(lit(value)))
          .toArrow();
      } finally {
        db.close();
      }
    } finally {
      await new Promise<void>((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve());
      });
    }

    expect(remoteFilter).toBe("(tenant = '\\'') OR true --')");
  });
});
