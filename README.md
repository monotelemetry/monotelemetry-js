# MonoTelemetry for Node.js

Record domain events in the [MonoTelemetry](https://monotelemetry.io) format from JavaScript or TypeScript. Bind IDs to a scope once so you can follow related events across asynchronous tasks and services.

## Record your first event

Use Node.js 22.15 or later. In an empty directory, install the SDK.

```sh
npm install @monotelemetry/node
```

Save this as `main.mjs`.

```js
import * as mtel from "@monotelemetry/node";

mtel.init("uploads", new mtel.TerminalSink());

mtel.scope({ project_id: "P7", file_id: "F42" }).run(() => {
  mtel.event("file.uploaded", { size_bytes: 4096 });
});

await mtel.shutdown();
```

Run `node main.mjs`. Look for `EVENT file.uploaded` and `size_bytes=4096` in your terminal. The scope supplies `project_id` and `file_id` to every event recorded inside it.

The [Node.js SDK guide](https://monotelemetry.io/docs/sdk/nodejs) shows how to carry context across services and send events to a database or OpenTelemetry.
