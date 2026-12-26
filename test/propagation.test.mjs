import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { test } from "node:test";
import { setImmediate } from "node:timers/promises";
import * as mtel from "@monotelemetry/node";

const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00";

test("request scopes relay trace headers without persisting them", async () => {
  const plain = [];
  const recorded = [];
  const wire = mtel.propagation();
  const source = { service: "comments" };
  const a = mtel.createEmitter({ source, sink: { emit(row) { plain.push(row); } } });
  const b = mtel.createEmitter({ source, sink: new mtel.TraceIdSink({ emit(row) { recorded.push(row); } }) });
  await Promise.all(
    ["1234", "abcd"].map((post) => {
      const traceparent = parent.replace("4bf9", post);
      const headers = {
        traceparent,
        tracestate: "vendor=" + post,
        baggage: "post_id=" + post + ",traceparent=fake,tracestate=bad,trace_id=bad",
      };
      return wire.receive(headers).run(() =>
        mtel.scope({ comment_id: "C7" }).run(async () => {
          await setImmediate();
          a.event(post);
          b.event(post);
          const next = wire.inject();
          assert.equal(next.get("traceparent"), traceparent);
          assert.equal(next.get("tracestate"), headers.tracestate);
          assert.equal(next.get("baggage"), "comment_id=C7, post_id=" + post);
          assert.equal(wire.inject({ traceparent: "present" }).has("tracestate"), false);
        }),
      );
    }),
  );
  assert.equal(recorded.length, 2);
  for (const [i, event] of recorded.entries()) {
    const fields = { post_id: event.name, comment_id: "C7" };
    assert.deepEqual(plain[i].context, fields);
    assert.deepEqual(event.context, {
      ...fields,
      trace_id: parent.replace("4bf9", event.name).slice(3, 35),
    });
  }
  assert.deepEqual(Object.fromEntries(wire.inject()), {});
});

test("invalid headers don't become parents, and explicit IDs win", () => {
  const wire = mtel.propagation();
  for (const bad of [parent + "-extra", parent.replace(parent.slice(3, 35), "0".repeat(32)), ""]) {
    wire
      .receive({ traceparent: bad, tracestate: "k=1" })
      .run(() => assert.deepEqual(Object.fromEntries(wire.inject()), {}));
  }
  wire.receive({ traceparent: parent, tracestate: "k=1,k=2" }).run(() => {
    assert.deepEqual(Object.fromEntries(wire.inject()), { traceparent: parent });
    const records = [];
    const sink = new mtel.TraceIdSink({ emit(event) { records.push(event); } });
    const app = mtel.createEmitter({ source: {}, sink });
    mtel.scope({ trace_id: "own" }).run(() => app.event("explicit"));
    assert.deepEqual(records[0].context, { trace_id: "own" });
  });
});

test("future trace versions and valid vendor state pass through unchanged", () => {
  const traceparent = "01-" + parent.slice(3) + "-extension";
  const wire = mtel.propagation();
  const relay = (tracestate) =>
    wire.receive({ traceparent, tracestate }).run(() => Object.fromEntries(wire.inject()));
  const tracestate = "a=one, ,1@vendor=two";
  assert.deepEqual(relay(tracestate), { traceparent, tracestate });
  for (const state of ["a =one", "a=one,a=two", "a=one\n", "foo=one,☃=two"]) {
    assert.deepEqual(relay(state), { traceparent });
  }
});

test("baggage byte and member limits apply to the combined header", () => {
  const p = mtel.propagation();
  const full = Array.from({ length: 64 }, (_, i) => `k${i}=ok`).join(",");
  assert.equal(Object.keys(p.extract({ Baggage: full })).length, 64);
  assert.deepEqual(p.extract({ baggage: [full, "more=1"] }), {});
  assert.deepEqual(p.extract({ baggage: "a=1,b=" + "中".repeat(3000) }), {});
  assert.deepEqual(p.extract({ baggage: "valid=1,bad=%ZZ,utf=%FF" }), { valid: "1", utf: "�" });
  const state = "," + Array.from({ length: 32 }, (_, i) => `k${i}=${"x".repeat(20)}`).join(",");
  p.receive({ Traceparent: parent, Tracestate: state }).run(() => {
    assert.equal(p.inject().get("tracestate"), state);
  });
  p.receive({ Traceparent: parent, traceparent: parent }).run(() => {
    assert.equal(p.inject().has("traceparent"), false);
  });
});

test("disabling trace context leaves baggage intact and rejects key lists", () => {
  const wire = mtel.propagation({ traceContext: false });
  for (const opts of [false, ["user_id"], { keys: [] }, { traceContext: "false" }]) {
    assert.throws(() => mtel.propagation(opts), TypeError);
  }
  assert.throws(() => mtel.scope({ user_id: 7 }), TypeError);
  const incoming = { traceparent: parent, tracestate: "k=v", baggage: "a=1,b=2" };
  wire.receive(incoming).run(() => {
    assert.deepEqual(Object.fromEntries(mtel.propagation().inject()), { baggage: "a=1, b=2" });
  });
  mtel
    .propagation()
    .receive(incoming)
    .run(() => {
      assert.deepEqual(Object.fromEntries(wire.inject()), { baggage: "a=1, b=2" });
    });
});

test("baggage properties follow inherited fields only", async () => {
  const p = mtel.propagation({ traceContext: false });
  const baggage = "post_id=P42;origin=edge;flag;tag=a%3Bb;tag=,user_id=U7;vendor=a=b";
  const fields = { post_id: "P42", user_id: "U7" };
  const rows = [];
  const app = mtel.createEmitter({ source: { service: "comments" }, sink: { emit(row) { rows.push(row); } } });
  assert.deepEqual(p.extract({ baggage }), fields);
  await p.receive({ baggage }).run(async () => {
    assert.deepEqual(mtel.context(), fields);
    app.event("comment.posted");
    assert.deepEqual(rows[0].context, fields);
    await Promise.all(
      ["P42", "P43"].map((post_id) =>
        mtel.scope({ post_id }).run(async () => {
          await setImmediate();
          assert.equal(p.baggage(), "post_id=" + post_id + ", user_id=U7;vendor=a=b");
        }),
      ),
    );
    p.receive({ baggage: "post_id=P9;other,extra=1;flag" }).run(() => {
      assert.equal(p.baggage(), "extra=1;flag, " + baggage.replace(",", ", "));
    });
    assert.equal(p.baggage("post_id=explicit;manual"), "post_id=explicit;manual, user_id=U7;vendor=a=b");
    assert.equal(p.baggage(), baggage.replace(",", ", "));
  });
  assert.equal(p.baggage(), undefined);
  const require = createRequire(import.meta.url);
  assert.equal(require.cache[require.resolve("@opentelemetry/core")], undefined);
});

test("baggage property validation and budget", () => {
  const p = mtel.propagation();
  const raw = "a=1;old,b=2; flag ; k = v ,c=3;bad name,d=4;q=%ZZ,e=5;x=bad\nvalue";
  p.receive({ baggage: [raw, "a=2,b=3;"] }).run(() => {
    assert.equal(p.baggage(), "a=2, b=2;flag;k=v");
  });
  const baggage = "a=1;v=" + "x".repeat(8192 - 6);
  p.receive({ baggage }).run(() => {
    assert.equal(p.baggage(), baggage);
    assert.equal(p.baggage("b=2"), "b=2");
  });
  assert.deepEqual(p.extract({ baggage: baggage + "x" }), {});
});
