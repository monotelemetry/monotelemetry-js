import assert from "node:assert/strict";
import { once } from "node:events";
import { request } from "node:http";
import { test } from "node:test";
import express from "express";
import * as mtel from "@monotelemetry/node";
import { middleware, wrapFetch } from "@monotelemetry/node/http";

test("Express and fetch carry all eligible context across concurrent requests", async (t) => {
  const events = [];
  const emitter = mtel.createEmitter({
    source: { service: "notifications" },
    sink: {
      emit(e) {
        events.push(e);
      },
    },
  });
  const app = express();
  app.use(middleware());
  app.use(express.json());
  app.post("/notify", async (req, res) => {
    await new Promise((resolve) => setImmediate(resolve));
    emitter.event("notification.sent", { recipient_id: req.body.recipient_id });
    res.json({ id: req.get("x-id"), context: mtel.context() });
  });
  app.get("/redirect", (req, res) => res.redirect("/notify"));
  const server = app.listen(0, "127.0.0.1");
  t.after(() => server.close());
  await once(server, "listening");
  const base = "http://127.0.0.1:" + server.address().port;
  const request = wrapFetch();
  await Promise.all(
    ["U7", "U8", "U9"].map(async (user_id) => {
      const selected = { user_id, post_id: "P42", comment_id: "C9", note: "中文, = 50%" };
      const headers = new Headers({ "x-id": user_id, "content-type": "application/json" });
      const input = new Request(base + "/notify", {
        method: "POST",
        headers,
        body: JSON.stringify({ recipient_id: "U2" }),
      });
      const response = await mtel.scope({ ...selected, tenant: "T1" }).run(() => request(input));
      assert.deepEqual(await response.json(), {
        id: user_id,
        context: { ...selected, tenant: "T1" },
      });
      assert.equal(input.headers.has("baggage"), false);
      await assert.rejects(mtel.scope(selected).run(() => request(base + "/redirect")));
    }),
  );
  assert.equal(events.length, 3);
  for (const event of events) {
    assert.deepEqual(event.body, { recipient_id: "U2" });
    assert.equal(event.source.service, "notifications");
    assert.equal(Object.keys(event.context).length, 5);
  }
});

test("an HTTP relay forwards new keys and preserves local and explicit fields", async (t) => {
  const events = [];
  const emitter = mtel.createEmitter({
    source: { service: "comments" },
    sink: {
      emit(event) {
        events.push(event);
      },
    },
  });
  const traceKeys = ["traceId", "spanId", "traceFlags", "trace_id", "span_id", "trace_flags"];
  const request = wrapFetch();
  const app = express();
  const baggage = [];
  app.get("/inbox", middleware(), (req, res) => {
    baggage.push(req.get("baggage"));
    emitter.event("inbox.opened");
    res.json(mtel.context());
  });
  app.get(
    "/publish",
    (req, res, next) => mtel.scope({ user_id: "local" }).run(next),
    middleware(),
    async (req, res) => {
      emitter.event("comment.accepted");
      const downstream = await mtel
        .scope({
          comment_id: "C9",
          note: "x\ud800",
          ...Object.fromEntries(traceKeys.map((key) => [key, "local"])),
        })
        .run(() => request(origin + "/inbox", { headers: { baggage: "post_id=explicit" } }));
      emitter.event("comment.posted");
      res.json(await downstream.json());
    },
  );
  const server = app.listen(0, "127.0.0.1");
  t.after(() => server.close());
  await once(server, "listening");
  const origin = "http://127.0.0.1:" + server.address().port;
  const response = await fetch(origin + "/publish", {
    headers: {
      baggage: [
        "user_id=external;remote,tenant=T1;origin=edge;flag,post_id=P42;flag,note=%XX",
        ...traceKeys.map((key) => key + "=remote"),
      ].join(","),
    },
  });
  assert.match(baggage[0], /user_id=local/);
  assert.match(baggage[0], /tenant=T1;origin=edge;flag/);
  assert(!baggage[0].includes(";remote"));
  for (const key of traceKeys) assert(baggage[0].includes(key + "=local"));
  assert.deepEqual(await response.json(), {
    comment_id: "C9",
    user_id: "local",
    tenant: "T1",
    post_id: "explicit",
    note: "x\ufffd",
    ...Object.fromEntries(traceKeys.map((key) => [key, "local"])),
  });
  assert.deepEqual(
    events.map((event) => event.name),
    ["comment.accepted", "inbox.opened", "comment.posted"],
  );
  assert.deepEqual(events[0].context, {
    user_id: "local",
    tenant: "T1",
    post_id: "P42",
    ...Object.fromEntries(traceKeys.map((key) => [key, "remote"])),
  });
  assert.deepEqual(events[2].context, events[0].context);
  const oversized = await mtel
    .scope({ note: "x".repeat(8200), comment_id: "C1" })
    .run(() => request(origin + "/inbox", { headers: { baggage: "post_id=P42;flag" } }));
  assert.equal(baggage.at(-1), "post_id=P42;flag");
  assert.deepEqual(await oversized.json(), { post_id: "P42" });
  assert.deepEqual(events.at(-1).context, { post_id: "P42" });
});

test("disconnects keep each HTTP request's IDs and local emitter", { timeout: 10000 }, async (t) => {
  const rows = [];
  const request = wrapFetch();
  const app = express();
  const emitter = mtel.createEmitter({
    source: {},
    sink: {
      emit(row) {
        rows.push(row);
      },
    },
  });
  const ids = ["R1", "R2"];
  const closed = new Map(ids.map((id) => [id, Promise.withResolvers()]));
  app.use(middleware());
  app.get("/:id", (req, res) => {
    const { id } = req.params;
    const removed = () => emitter.event("removed", { id });
    res.once("close", removed);
    res.off("close", removed);
    res.on("close", () => emitter.event("request.closed", { id }));
    emitter.run(() =>
      mtel.scope({ file_id: "F" + id }).run(() => {
        res.once("close", function () {
          mtel.event("download.interrupted", { id, finished: this.writableFinished });
          closed.get(id).resolve();
        });
      }),
    );
    res.write("started");
  });
  const server = app.listen(0, "127.0.0.1");
  t.after(async () => {
    server.close();
    server.closeAllConnections();
    await emitter.shutdown();
  });
  await once(server, "listening");
  const base = "http://127.0.0.1:" + server.address().port;
  await Promise.all(
    ids.map((id) =>
      mtel.scope({ request_id: id }).run(async () => {
        const controller = new AbortController();
        const response = await request(base + "/" + id, { signal: controller.signal });
        await response.body.getReader().read();
        controller.abort();
        await closed.get(id).promise;
      }),
    ),
  );
  for (const id of ids) {
    const events = rows.filter((row) => row.body.id === id);
    assert.deepEqual(
      events.map((row) => row.name),
      ["request.closed", "download.interrupted"],
    );
    assert.deepEqual(events[0].context, { request_id: id });
    assert.deepEqual(events[1].context, { request_id: id, file_id: "F" + id });
    assert.equal(events[1].body.finished, false);
  }
  assert.equal(rows.length, 2 * ids.length);
  assert.deepEqual(mtel.context(), {});
});

test("a streamed POST keeps its IDs across separately delivered chunks", { timeout: 10000 }, async (t) => {
  const app = express();
  app.use(middleware());
  const first = Promise.withResolvers();
  app.post("/", (req, res) => {
    const ids = [];
    req.on("data", () => {
      ids.push(mtel.context().request_id);
      first.resolve();
    });
    req.on("end", () => res.json([...ids, mtel.context().request_id]));
  });
  const server = app.listen(0, "127.0.0.1");
  t.after(() => server.close());
  await once(server, "listening");
  const req = request({
    host: "127.0.0.1",
    port: server.address().port,
    method: "POST",
    headers: { baggage: "request_id=R7" },
  });
  const response = once(req, "response");
  req.write("first");
  await first.promise;
  req.end("last");
  const [res] = await response;
  let body = "";
  for await (const chunk of res) body += chunk;
  assert.deepEqual(JSON.parse(body), ["R7", "R7", "R7"]);
});

test("redirect policy is independent of active fields", async () => {
  const request = wrapFetch(async (_, init) => new Response(init.redirect));
  assert.equal(await (await request("https://example.test")).text(), "error");
  assert.equal(await (await request("https://example.test", { redirect: "manual" })).text(), "manual");
});
