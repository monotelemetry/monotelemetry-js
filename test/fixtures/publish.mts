import assert from "node:assert/strict";
import { AsyncLocalStorage } from "node:async_hooks";
import * as mtel from "@monotelemetry/node";

interface Deployment {
  service: string;
  node?: { id: number; regions: readonly string[] };
}

const source: Deployment = { service: "comments", node: { id: 5, regions: ["east"] } };
const app = mtel.init({ source, sink: new mtel.TerminalSink({ showSource: true }) });

const records: mtel.Event[] = [];
const worker = mtel.createEmitter({ source, sink: { emit(row) { records.push(row); } } });
const queue: Array<() => Promise<void>> = [];
const drain = AsyncLocalStorage.bind(async () => {
  for (const job of queue) await job();
  worker.event("worker.idle");
});

async function send(id: string) {
  try {
    if (id === "B") await Promise.reject(new Error("send failed", { cause: "offline" }));
    mtel.event("send.completed");
  } catch (error) {
    mtel.event("send.failed", { error, attempt: 1 });
    worker.event("retry.queued", { error });
  }
}

for (const id of ["A", "B"]) {
  const request = worker.scope({ request_id: id });
  queue.push(() => request.run(() => send(id)));
}
await mtel.scope({ request_id: "A" }).run(drain);
await worker.shutdown();
assert.deepEqual(records.map((row) => [row.name, row.context]), [
  ["send.completed", { request_id: "A" }],
  ["send.failed", { request_id: "B" }],
  ["retry.queued", { request_id: "B" }],
  ["worker.idle", {}],
]);
assert.deepEqual(records[1].body.error, records[2].body.error);
assert.equal(records[1].body.attempt, 1);

interface Post {
  characters: number;
  mentions: number;
}

interface Discussion {
  user_id: string;
  post_id: string;
  comment_id: string;
}

function publish(mentions: number, error?: Error) {
  if (error) {
    mtel.event("comment.failed", { error } satisfies mtel.EventBody);
    return;
  }
  const post: Post = { characters: 128, mentions };
  mtel.event("comment.posted", post);
}

const ids: Discussion = { user_id: "U7", post_id: "P42", comment_id: "C9" };
app.scope(ids).run(() => publish(2));
await app.shutdown();
