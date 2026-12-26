import assert from "node:assert/strict";
import { once } from "node:events";
import { test } from "node:test";
import express from "express";
import * as mtel from "@monotelemetry/node";

test("Express and fetch carry all eligible context across concurrent requests", async (t) => {
  const events = [];
  const emitter = mtel.createEmitter({
    source: { service: "notifications" },
    sink: { emit(e) { events.push(e); } },
  });
  const wire = mtel.propagation();
  const app = express();
  app.use(wire.middleware);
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
  const request = wire.fetch();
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
    sink: { emit(event) { events.push(event); } },
  });
  const reserved = ["traceId", "spanId", "traceFlags", "trace_id", "span_id", "trace_flags"];
  const accept = mtel.propagation();
  const forward = mtel.propagation();
  const request = forward.fetch();
  const app = express();
  const baggage = [];
  app.get("/inbox", accept.middleware, (req, res) => {
    baggage.push(req.get("baggage"));
    emitter.event("inbox.opened");
    res.json(mtel.context());
  });
  app.get(
    "/publish",
    (req, res, next) => mtel.scope({ user_id: "local" }).run(next),
    accept.middleware,
    async (req, res) => {
      emitter.event("comment.accepted");
      const downstream = await mtel
        .scope({
          comment_id: "C9",
          note: "x\ud800",
          ...Object.fromEntries(reserved.map((key) => [key, "local"])),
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
        ...reserved.map((key) => key + "=ignored"),
      ].join(","),
    },
  });
  assert.match(baggage[0], /user_id=local/);
  assert.match(baggage[0], /tenant=T1;origin=edge;flag/);
  assert(!baggage[0].includes(";remote"));
  for (const key of reserved) assert(!baggage[0].includes(key + "="));
  assert.deepEqual(await response.json(), {
    comment_id: "C9",
    user_id: "local",
    tenant: "T1",
    post_id: "explicit",
    note: "x\ufffd",
  });
  assert.deepEqual(
    events.map((event) => event.name),
    ["comment.accepted", "inbox.opened", "comment.posted"],
  );
  assert.deepEqual(events[0].context, { user_id: "local", tenant: "T1", post_id: "P42" });
  assert.deepEqual(events[2].context, events[0].context);
  const oversized = await mtel
    .scope({ note: "x".repeat(8200), comment_id: "C1" })
    .run(() => request(origin + "/inbox"));
  assert.deepEqual(await oversized.json(), { comment_id: "C1" });
  assert.deepEqual(events.at(-1).context, { comment_id: "C1" });
});
