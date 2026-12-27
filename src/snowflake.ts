import type { Connection } from "snowflake-sdk";
import { BatchSink, jsonArray, tableName, type SinkOptions } from "./batch.js";

const sqlText = `INSERT INTO IDENTIFIER(?) (time, name, body, source, context)
SELECT TO_TIMESTAMP_NTZ(value:time::VARCHAR, 'YYYY-MM-DD"T"HH24:MI:SS.FF9"Z"'),
       value:name::VARCHAR, value:body, value:source, value:context
FROM TABLE(FLATTEN(INPUT => PARSE_JSON(?)))`;

export class SnowflakeSink extends BatchSink {
  constructor(connection: Connection, { table = "events", ...options }: SinkOptions = {}) {
    const target = tableName(table, 3);
    super(async (rows) => {
      await new Promise<void>((resolve, reject) => {
        connection.execute({
          sqlText,
          binds: [target, jsonArray(rows)],
          streamResult: true,
          complete(error) {
            if (error) reject(error);
            else resolve();
          },
        });
      });
    }, options);
  }
}
