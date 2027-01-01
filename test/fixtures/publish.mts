import assert from "node:assert/strict";
import * as mtel from "@monotelemetry/node";

interface Deployment {
  service: string;
  node?: { id: number; regions: readonly string[] };
}

const source: Deployment = { service: "comments", node: { id: 5, regions: ["east"] } };
const app = mtel.init({ source, sink: new mtel.TerminalSink({ showSource: true }) });

const records: mtel.Event[] = [];
const worker = mtel.createEmitter({
  source,
  sink: {
    emit(row) {
      records.push(row);
    },
  },
});
const queue: Array<() => Promise<void>> = [];
const background: mtel.Scope = mtel.snapshot();
async function drain() {
  for (const job of queue) await job();
  worker.event("worker.idle");
}

async function send(id: string) {
  try {
    if (id === "B") await Promise.reject(new Error("send failed", { cause: "offline" }));
    mtel.event("send.completed");
  } catch (error) {
    if (!(error instanceof Error)) throw error;
    mtel.event("send.failed", { error, attempt: 1 });
    worker.event("retry.queued", { cause: error });
  }
}

interface RequestIds {
  request_id: string;
  batch_id?: string | undefined;
}

function requestScope(ids?: RequestIds) {
  return worker.scope(ids);
}

assert.deepEqual(
  requestScope().run(() => mtel.context()),
  {},
);
const requests: RequestIds[] = [
  { request_id: "A", batch_id: "Q1" },
  { request_id: "B", batch_id: undefined },
];
for (const ids of requests) {
  const request = requestScope(ids);
  queue.push(() => request.run(() => send(ids.request_id)));
}
function drainFrom(trigger: { request_id: string } | { batch_id: string }) {
  return mtel.scope(trigger).run(() => background.run(drain));
}
await drainFrom({ batch_id: "Q1" });
await worker.shutdown();
assert.deepEqual(
  records.map((row) => [row.name, row.context]),
  [
    ["send.completed", { request_id: "A", batch_id: "Q1" }],
    ["send.failed", { request_id: "B" }],
    ["retry.queued", { request_id: "B" }],
    ["worker.idle", {}],
  ],
);
assert.deepEqual(records[1].body.error, records[2].body.cause);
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
