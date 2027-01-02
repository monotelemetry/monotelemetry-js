/**
 * Send event batches to a ClickHouse table with `@clickhouse/client`.
 * @packageDocumentation
 */

import { Readable } from "node:stream";
import { finished } from "node:stream/promises";
import type { ClickHouseClient } from "@clickhouse/client";
import {
  BatchSink,
  tableName,
  setupTable,
  type TableOptions,
  schemaSQL,
  type DatabaseSinkOptions,
} from "./batch.js";

/** Batch event records for a ClickHouse table. */
export class ClickHouseSink extends BatchSink {
  readonly #target: string;
  readonly #params;

  /**
   * Optionally create a missing table. Setup failures reject the promise.
   *
   * @example
   * ```ts
   * import type { ClickHouseClient } from "@clickhouse/client";
   * import { ClickHouseSink } from "@monotelemetry/node/clickhouse";
   * async function recordUpload(client: ClickHouseClient) {
   *   const sink = await ClickHouseSink.create(client, { autoCreateTable: true });
   *   await sink.shutdown();
   * }
   * ```
   */
  static async create(
    client: ClickHouseClient,
    { autoCreateTable = false, ...options }: DatabaseSinkOptions & TableOptions = {},
  ): Promise<ClickHouseSink> {
    const sink = new ClickHouseSink(client, options);
    await setupTable(autoCreateTable, async () => {
      const ddl = await schemaSQL("clickhouse", sink.#target);
      await client.command({
        query: ddl.replace("CREATE TABLE ", "CREATE TABLE IF NOT EXISTS "),
        query_params: sink.#params,
      });
    });
    return sink;
  }

  /**
   * Use a caller-owned ClickHouse client. Drain the emitter before closing the client.
   *
   * @example
   * ```ts
   * import * as mtel from "@monotelemetry/node";
   * import type { ClickHouseClient } from "@clickhouse/client";
   * import { ClickHouseSink } from "@monotelemetry/node/clickhouse";
   * async function recordUpload(client: ClickHouseClient) {
   *   const sink = new ClickHouseSink(client, { table: "events" });
   *   const app = mtel.createEmitter({ source: { service: "uploads" }, sink });
   *   app.event("file.uploaded", { size_bytes: 4096 });
   *   await app.shutdown();
   * }
   * ```
   */
  constructor(client: ClickHouseClient, options: DatabaseSinkOptions = {}) {
    const { table = "events" } = options;
    const [name, database] = tableName(table, 2).split(".").reverse();
    const target = database ? "{database:Identifier}.{table:Identifier}" : "{table:Identifier}";
    const params = database ? { database, table: name } : { table: name };
    super(async (rows) => {
      const { stream } = await client.exec({
        query: `INSERT INTO ${target} (time, name, body, source, context) FORMAT JSONEachRow`,
        query_params: params,
        values: Readable.from(Buffer.from(rows.join("\n"))),
        clickhouse_settings: {
          async_insert: 0,
          wait_end_of_query: 1,
          date_time_input_format: "best_effort",
          date_time_overflow_behavior: "throw",
          json_type_escape_dots_in_keys: 1,
          input_format_try_infer_dates: 0,
          input_format_try_infer_datetimes: 0,
          input_format_json_try_infer_numbers_from_strings: 0,
          input_format_json_read_bools_as_numbers: 0,
        },
      });
      await finished(stream.resume());
    }, options);
    this.#params = params;
    this.#target = target;
  }
}
