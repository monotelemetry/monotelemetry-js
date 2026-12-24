import assert from "node:assert/strict";
import { once } from "node:events";
import { test } from "node:test";
import express from "express";
import * as mtel from "monotelemetry";

test("Express and fetch carry only selected context across concurrent requests", async (t) => {
  const events = [];
  mtel.init({ source: { service: "notifications" }, sink: (e) => events.push(e) });
  const wire = mtel.propagation(["user_id", "post_id", "comment_id", "note"]);
  const app = express();
  app.use(wire.middleware);
  app.use(express.json());
  app.post("/notify", async (req, res) => {
    await new Promise((resolve) => setImmediate(resolve));
    mtel.event("notification.sent", { recipient_id: req.body.recipient_id });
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
      const response = await mtel
        .scope({ ...selected, private: "local" })
        .run(() => request(input));
      assert.deepEqual(await response.json(), { id: user_id, context: selected });
      assert.equal(input.headers.has("baggage"), false);
      await assert.rejects(mtel.scope(selected).run(() => request(base + "/redirect")));
    }),
  );
  assert.equal(events.length, 3);
  for (const event of events) {
    assert.deepEqual(event.body, { recipient_id: "U2" });
    assert.equal(event.source.service, "notifications");
    assert.equal(Object.keys(event.context).length, 4);
  }
});

test("an HTTP relay accepts selected baggage, keeps local fields and passes on a narrower set", async (t) => {
  const events = [];
  mtel.init({ source: { service: "comments" }, sink: (event) => events.push(event) });
  const reserved = ["traceId", "spanId", "traceFlags", "trace_id", "span_id", "trace_flags"];
  const accept = mtel.propagation(["user_id", "post_id", "note", "comment_id", ...reserved]);
  const forward = mtel.propagation(["comment_id", "post_id", "user_id", "note", ...reserved]);
  const request = forward.fetch();
  const app = express();
  const baggage = [];
  app.get("/inbox", accept.middleware, (req, res) => {
    baggage.push(req.get("baggage"));
    mtel.event("inbox.opened");
    res.json(mtel.context());
  });
  app.get(
    "/publish",
    (req, res, next) => mtel.scope({ user_id: "local" }).run(next),
    accept.middleware,
    async (req, res) => {
      mtel.event("comment.accepted");
      const downstream = await mtel
        .scope({
          comment_id: "C9",
          note: "x\ud800",
          ...Object.fromEntries(reserved.map((key) => [key, "local"])),
        })
        .run(() => request(origin + "/inbox", { headers: { baggage: "post_id=explicit" } }));
      mtel.event("comment.posted");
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
        "user_id=external,private=x,post_id=P42;flag,note=%XX",
        ...reserved.map((key) => key + "=ignored"),
      ].join(","),
    },
  });
  assert.match(baggage[0], /user_id=local/);
  for (const key of reserved) assert(!baggage[0].includes(key + "="));
  assert.deepEqual(await response.json(), {
    comment_id: "C9",
    user_id: "local",
    post_id: "explicit",
    note: "x\ufffd",
  });
  assert.deepEqual(
    events.map((event) => event.name),
    ["comment.accepted", "inbox.opened", "comment.posted"],
  );
  assert.deepEqual(events[0].context, { user_id: "local", post_id: "P42" });
  assert.deepEqual(events[2].context, events[0].context);
  const oversized = await mtel
    .scope({ note: "x".repeat(8200), comment_id: "C1" })
    .run(() => request(origin + "/inbox"));
  assert.deepEqual(await oversized.json(), { comment_id: "C1" });
  assert.deepEqual(events.at(-1).context, { comment_id: "C1" });
});
