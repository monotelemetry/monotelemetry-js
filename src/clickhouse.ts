import { Readable } from "node:stream";
import { finished } from "node:stream/promises";
import type { ClickHouseClient } from "@clickhouse/client";
import { BatchSink, tableName, type SinkOptions } from "./batch.js";

export class ClickHouseSink extends BatchSink {
  constructor(client: ClickHouseClient, { table = "events", ...options }: SinkOptions = {}) {
    const [name, database] = tableName(table, 2).split(".").reverse();
    const target = database ? "{database:Identifier}.{table:Identifier}" : "{table:Identifier}";
    super(options, async (rows) => {
      const { stream } = await client.exec({
        query: `INSERT INTO ${target} (time, name, source, context, body) FORMAT JSONEachRow`,
        query_params: database ? { database, table: name } : { table: name },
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
    });
  }
}
