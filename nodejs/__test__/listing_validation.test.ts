// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as vm from "node:vm";
import * as tmp from "tmp";
import { LanceError, NotSupportedError, connect } from "../lancedb";
import {
  type ListingOptions,
  validateListingOptions,
} from "../lancedb/listing";

type LanceDbModule = typeof import("../lancedb");

describe("Listing error translation across SDK loads", () => {
  it("binds NameListing and JobListing errors to the creating SDK load", async () => {
    const firstDir = tmp.dirSync({ unsafeCleanup: true });
    const secondDir = tmp.dirSync({ unsafeCleanup: true });
    try {
      let firstViews!: ReturnType<
        Awaited<ReturnType<LanceDbModule["connect"]>>["listViews"]
      >;
      let firstJobs!: ReturnType<
        Awaited<ReturnType<LanceDbModule["connect"]>>["listJobs"]
      >;
      let firstLanceError!: LanceDbModule["LanceError"];
      let firstNotSupportedError!: LanceDbModule["NotSupportedError"];

      let secondViews!: ReturnType<
        Awaited<ReturnType<LanceDbModule["connect"]>>["listViews"]
      >;
      let secondJobs!: ReturnType<
        Awaited<ReturnType<LanceDbModule["connect"]>>["listJobs"]
      >;
      let secondLanceError!: LanceDbModule["LanceError"];
      let secondNotSupportedError!: LanceDbModule["NotSupportedError"];

      let initFirst!: () => Promise<void>;
      jest.isolateModules(() => {
        const lancedb = require("../lancedb") as LanceDbModule;
        firstLanceError = lancedb.LanceError;
        firstNotSupportedError = lancedb.NotSupportedError;
        initFirst = async () => {
          const db = await lancedb.connect(firstDir.name);
          firstViews = db.listViews();
          firstJobs = db.listJobs();
        };
      });
      await initFirst();

      let initSecond!: () => Promise<void>;
      jest.isolateModules(() => {
        const lancedb = require("../lancedb") as LanceDbModule;
        secondLanceError = lancedb.LanceError;
        secondNotSupportedError = lancedb.NotSupportedError;
        initSecond = async () => {
          const db = await lancedb.connect(secondDir.name);
          secondViews = db.listViews();
          secondJobs = db.listJobs();
        };
      });
      await initSecond();

      for (const listing of [firstViews, firstJobs]) {
        let caught: unknown;
        try {
          await listing.next();
        } catch (error) {
          caught = error;
        }
        expect(caught).toBeInstanceOf(firstLanceError);
        expect(caught).toBeInstanceOf(firstNotSupportedError);
        expect(caught).not.toBeInstanceOf(secondLanceError);
        expect(caught).not.toBeInstanceOf(LanceError);
        expect(caught).not.toBeInstanceOf(NotSupportedError);
      }

      for (const listing of [secondViews, secondJobs]) {
        let caught: unknown;
        try {
          await listing.next();
        } catch (error) {
          caught = error;
        }
        expect(caught).toBeInstanceOf(secondLanceError);
        expect(caught).toBeInstanceOf(secondNotSupportedError);
        expect(caught).not.toBeInstanceOf(firstLanceError);
        expect(caught).not.toBeInstanceOf(LanceError);
      }
    } finally {
      firstDir.removeCallback();
      secondDir.removeCallback();
    }
  });
});

describe("validateListingOptions", () => {
  let tmpDir: tmp.DirResult;

  beforeEach(() => {
    tmpDir = tmp.dirSync({ unsafeCleanup: true });
  });

  afterEach(() => {
    tmpDir.removeCallback();
  });

  it("normalizes undefined and valid options into a copy", () => {
    expect(validateListingOptions(undefined)).toEqual({});

    const input: ListingOptions = { pageToken: "tok-1", pageLimit: 25 };
    const normalized = validateListingOptions(input);
    expect(normalized).toEqual({ pageToken: "tok-1", pageLimit: 25 });
    expect(normalized).not.toBe(input);

    input.pageLimit = 99;
    input.pageToken = "tok-2";
    expect(normalized).toEqual({ pageToken: "tok-1", pageLimit: 25 });
  });

  it("captures pageLimit in a single read to prevent getter TOCTOU", async () => {
    let validReads = 0;
    const mutatingValid: ListingOptions = {
      get pageLimit() {
        validReads += 1;
        return validReads === 1 ? 5 : -1;
      },
    };
    const normalized = validateListingOptions(mutatingValid);
    expect(validReads).toBe(1);
    expect(normalized.pageLimit).toBe(5);

    let invalidReads = 0;
    const mutatingInvalid: ListingOptions = {
      get pageLimit() {
        invalidReads += 1;
        return invalidReads === 1 ? 0 : 10;
      },
    };
    expect(() => validateListingOptions(mutatingInvalid)).toThrow(
      "Listing page limit must be an integer between 1 and 2147483647",
    );
    expect(invalidReads).toBe(1);

    const db = await connect(tmpDir.name);
    await db.createTable("t1", [{ id: 1 }]);
    await db.createTable("t2", [{ id: 2 }]);

    let connReads = 0;
    const connOptions: ListingOptions = {
      get pageLimit() {
        connReads += 1;
        return connReads === 1 ? 1 : 2147483648;
      },
    };
    const listing = db.listTables([], connOptions);
    expect(connReads).toBe(1);
    const first = await listing.next();
    expect(first).toEqual({ done: false, value: "t1" });
    expect(listing.pageToken()).toBeDefined();
    const second = await listing.next();
    expect(second).toEqual({ done: false, value: "t2" });

    for (const invoke of [
      (opts: ListingOptions) => db.listTables([], opts),
      (opts: ListingOptions) => db.listViews([], opts),
      (opts: ListingOptions) => db.listNamespaces([], opts),
      (opts: ListingOptions) => db.listMaterializedViews(opts),
      (opts: ListingOptions) => db.listJobs(opts),
    ]) {
      let reads = 0;
      invoke({
        get pageLimit() {
          reads += 1;
          return reads === 1 ? undefined : 2147483648;
        },
      });
      expect(reads).toBe(1);
    }
  });

  it.each([
    null,
    [],
    ["a"],
    "bad",
    123,
    true,
    false,
    () => undefined,
    new Date(),
    new Map(),
    new Set(),
    /abc/,
    new Uint8Array([1, 2]),
    Buffer.from("abc"),
    new ArrayBuffer(4),
    Object("abc"),
    Object(1),
    Object(true),
    new Error("boom"),
    Promise.resolve(),
  ])(
    "rejects invalid options value %p without raw TypeError",
    async (badOptions) => {
      let directError: unknown;
      try {
        validateListingOptions(badOptions as unknown as ListingOptions);
      } catch (error) {
        directError = error;
      }
      expect(directError).toBeInstanceOf(Error);
      expect(directError).not.toBeInstanceOf(TypeError);
      expect((directError as Error).message).toBe(
        "Listing options must be an object",
      );

      const db = await connect(tmpDir.name);
      for (const invoke of [
        () => db.listTables([], badOptions as unknown as ListingOptions),
        () => db.listViews([], badOptions as unknown as ListingOptions),
        () => db.listNamespaces([], badOptions as unknown as ListingOptions),
        () => db.listMaterializedViews(badOptions as unknown as ListingOptions),
        () => db.listJobs(badOptions as unknown as ListingOptions),
      ]) {
        let callError: unknown;
        try {
          invoke();
        } catch (error) {
          callError = error;
        }
        expect(callError).toBeInstanceOf(Error);
        expect(callError).not.toBeInstanceOf(TypeError);
        expect((callError as Error).message).toBe(
          "Listing options must be an object",
        );
      }
    },
  );

  it("accepts null-prototype, cross-realm, and class-instance listing options", () => {
    const nullProtoOptions = Object.assign(Object.create(null), {
      pageLimit: 5,
    }) as ListingOptions;
    expect(validateListingOptions(nullProtoOptions)).toEqual({ pageLimit: 5 });

    const crossRealmOptions = vm.runInNewContext(
      "({ pageLimit: 5 })",
    ) as ListingOptions;
    expect(validateListingOptions(crossRealmOptions)).toEqual({ pageLimit: 5 });

    const taggedOptions = {
      pageLimit: 5,
      [Symbol.toStringTag]: "ListingOptions",
    };
    expect(validateListingOptions(taggedOptions)).toEqual({ pageLimit: 5 });

    class Page {
      limitReads = 0;

      get pageLimit(): number {
        this.limitReads += 1;
        return 10;
      }

      get pageToken(): string {
        return "tok-class";
      }
    }
    const page = new Page();
    expect(validateListingOptions(page)).toEqual({
      pageLimit: 10,
      pageToken: "tok-class",
    });
    expect(page.limitReads).toBe(1);
  });

  it("rejects non-string pageToken values and captures pageToken in a single read", async () => {
    for (const badToken of [null, 123, true, {}, []]) {
      expect(() =>
        validateListingOptions({
          pageToken: badToken as unknown as string,
        }),
      ).toThrow("Listing page token must be a string");
    }

    let tokenReads = 0;
    const normalized = validateListingOptions({
      get pageToken() {
        tokenReads += 1;
        return tokenReads === 1 ? "tok-once" : (123 as unknown as string);
      },
    });
    expect(tokenReads).toBe(1);
    expect(normalized).toEqual({ pageToken: "tok-once" });

    const db = await connect(tmpDir.name);
    for (const invoke of [
      () => db.listTables([], { pageToken: 123 as unknown as string }),
      () => db.listViews([], { pageToken: 123 as unknown as string }),
      () => db.listNamespaces([], { pageToken: 123 as unknown as string }),
      () => db.listMaterializedViews({ pageToken: 123 as unknown as string }),
      () => db.listJobs({ pageToken: 123 as unknown as string }),
    ]) {
      expect(invoke).toThrow("Listing page token must be a string");
    }
  });
});
