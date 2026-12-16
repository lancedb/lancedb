// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

import * as http from "node:http";
import { InvalidInputError, LanceError } from "../lancedb";

type LanceDbModule = typeof import("../lancedb");

async function captureRejection(promise: Promise<unknown>): Promise<unknown> {
  try {
    await promise;
  } catch (error) {
    return error;
  }
  throw new Error("Expected promise to reject");
}

describe("catalog error isolation", () => {
  it("keeps each SDK load's error subclasses after another load initializes", async () => {
    const server = http.createServer((_req, res) => {
      res.writeHead(400, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: "bad request" }));
    });
    try {
      await new Promise<void>((resolve, reject) => {
        const onError = (error: Error) => {
          server.off("listening", onListening);
          reject(error);
        };
        const onListening = () => {
          server.off("error", onError);
          resolve();
        };
        server.once("error", onError);
        server.once("listening", onListening);
        server.listen(0, "127.0.0.1");
      });
      const address = server.address();
      if (!address || typeof address === "string") {
        throw new Error("Missing server address");
      }
      const endpoint = `http://127.0.0.1:${address.port}`;
      let firstLoad!: LanceDbModule;
      let runFirstLoad!: () => Promise<{
        connectError: unknown;
        listError: unknown;
      }>;
      jest.isolateModules(() => {
        firstLoad = require("../lancedb") as LanceDbModule;
        runFirstLoad = async () => {
          const firstCatalog = await firstLoad.connectCatalog(endpoint);
          const connectError = await captureRejection(
            firstCatalog.connectDatabase(""),
          );
          const firstNames = firstCatalog.listDatabases();
          const listError = await captureRejection(firstNames.next());
          return { connectError, listError };
        };
      });
      await runFirstLoad();

      let secondLoad!: LanceDbModule;
      let runSecondLoad!: () => Promise<void>;
      jest.isolateModules(() => {
        secondLoad = require("../lancedb") as LanceDbModule;
        runSecondLoad = async () => {
          const secondCatalog = await secondLoad.connectCatalog(endpoint);
          const secondConnectError = await captureRejection(
            secondCatalog.connectDatabase(""),
          );
          expect(secondConnectError).toBeInstanceOf(
            secondLoad.InvalidInputError,
          );
          const secondListError = await captureRejection(
            secondCatalog.listDatabases().next(),
          );
          expect(secondListError).toBeInstanceOf(secondLoad.LanceError);
        };
      });
      await runSecondLoad();

      const { connectError, listError } = await runFirstLoad();
      expect(connectError).toBeInstanceOf(firstLoad.InvalidInputError);
      expect(connectError).not.toBeInstanceOf(secondLoad.InvalidInputError);
      expect(connectError).not.toBeInstanceOf(InvalidInputError);

      expect(listError).toBeInstanceOf(firstLoad.LanceError);
      expect(listError).not.toBeInstanceOf(secondLoad.LanceError);
      expect(listError).not.toBeInstanceOf(LanceError);
    } finally {
      if (server.listening) {
        const closePromise = new Promise<void>((resolve) =>
          server.close(() => resolve()),
        );
        server.closeAllConnections();
        await closePromise;
      }
    }
  });
});
