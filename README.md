# MonoTelemetry for Node.js

MonoTelemetry is an open event format. The Node.js SDK records what happens in your application and carries shared IDs through related work. You can follow one file across services or compare uploads across projects using the same events.

[**Node.js guide**](https://monotelemetry.io/docs/sdk/nodejs) · [**npm**](https://www.npmjs.com/package/@monotelemetry/node) · [**Event specification**](https://monotelemetry.io/docs/specification)

## Record related events

Use Node.js 22.15 or later. Install the SDK in an empty directory. For TypeScript, also install `@types/node` as a development dependency.

```sh
npm install @monotelemetry/node
```

Save this as `main.mjs`.

```js
import * as mtel from "@monotelemetry/node";

mtel.init("uploads", new mtel.TerminalSink());

mtel.scope({ project_id: "P7", file_id: "F42" }).run(() => {
  mtel.event("file.uploaded", { size_bytes: 4096 });
  mtel.event("file.indexed", { pages: 3 });
});

await mtel.shutdown();
```

Run `node main.mjs`. Look for `file.uploaded` and `file.indexed` in the terminal. Both lines should include `project_id="P7"` and `file_id="F42"`.

- **Body** describes one occurrence. Only the upload records `size_bytes` and only indexing records `pages`.
- **Source** describes where the event came from. The emitter supplies `service`. The terminal hides source fields by default.
- **Context** carries the IDs shared by both events. `mtel.scope(fields)` copies the supplied fields. Each `run` adds them to the IDs active when the callback starts.

## Carry IDs into asynchronous work

Promises and timers started inside `run` inherit the callback’s IDs. Await the returned promise before shutting down.

Replace `main.mjs` with this example.

```js
import { setImmediate } from "node:timers/promises";
import * as mtel from "@monotelemetry/node";

async function index() {
  await setImmediate();
  mtel.event("file.indexed", { pages: 3 });
}

mtel.init("uploads", new mtel.TerminalSink());
const file = mtel.scope({ project_id: "P7", file_id: "F42" });

await file.run(async () => {
  mtel.event("file.uploaded", { size_bytes: 4096 });
  await index();
});

await mtel.shutdown();
```

Run `node main.mjs` again. Both events should still carry `project_id="P7"` and `file_id="F42"`.

For an [in-process queue](https://monotelemetry.io/docs/sdk/nodejs#in-process-queues), call `const job = mtel.snapshot()` when you enqueue the work and `job.run(index)` when the worker picks it up. To add file IDs and capture the result in one step, use `const job = file.run(mtel.snapshot)`.

## Choose a destination

Pass a sink to `mtel.init` once at startup. `TerminalSink` writes a summary to standard error. Use `new mtel.JSONSink()` for [JSON Lines](https://monotelemetry.io/docs/sdk/nodejs#json-lines) on standard output.

To store events, choose a [database sink](https://monotelemetry.io/docs/sdk/nodejs#database-sinks). To create a missing table at startup, pass `{ autoCreateTable: true }` to the sink’s async `create` method.

Call `await mtel.shutdown()` after active tasks finish and before closing database clients. Use `await mtel.flush()` when more events will follow. Delivery failures go to standard error.

Use `mtel.createEmitter` for an independent emitter. `app.run(work)` selects it for a callback and keeps the existing IDs. See [custom emitters and routing](https://monotelemetry.io/docs/sdk/nodejs#custom-emitters-and-routing) for filtering and sending events to multiple destinations.

## Integrations

Enable propagation only on [trusted routes and clients](https://monotelemetry.io/docs/context-propagation#trust-boundaries). The adapters carry shared IDs in W3C Baggage and forward incoming Trace Context.

- [HTTP and gRPC](https://monotelemetry.io/docs/sdk/nodejs#http-and-grpc-propagation) — Express, fetch and gRPC.
- [Database sinks](https://monotelemetry.io/docs/sdk/nodejs#database-sinks) — BigQuery, ClickHouse, DuckDB, PostgreSQL, ScopeDB and Snowflake.
- [Log and span capture](https://monotelemetry.io/docs/sdk/nodejs#log-and-span-capture) — Pino, Winston and OpenTelemetry spans.
- [OpenTelemetry export](https://monotelemetry.io/docs/sdk/nodejs#opentelemetry-export) — use an existing logger provider or configure an OTLP exporter.

## Look up an API

The package includes TypeScript declarations with examples for JavaScript and TypeScript callers. In an editor with TypeScript support, hover over `mtel.scope` or the returned `run` method to see how each works.

## License

This project is licensed under the [Apache License, Version 2.0](LICENSE).
