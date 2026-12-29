import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { test } from "node:test";
import { setImmediate } from "node:timers/promises";
import * as mtel from "@monotelemetry/node";

const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00";

test("plain events and forwarding load no OpenTelemetry modules", async () => {
  const require = createRequire(import.meta.url);
  const events = [];
  const app = mtel.createEmitter({
    source: {},
    sink: new mtel.TraceIdSink({
      emit(row) {
        events.push(row);
      },
    }),
  });
  const wire = mtel.propagation();
  wire.receive({ traceparent: parent, baggage: "post_id=P42" }).run(() => {
    app.event("comment.posted");
    assert.equal(wire.inject().get("traceparent"), parent);
  });
  await app.shutdown();
  assert.deepEqual(events[0].context, { post_id: "P42", trace_id: parent.slice(3, 35) });
  assert.equal(require.cache[require.resolve("@opentelemetry/api")], undefined);
  assert.equal(require.cache[require.resolve("@opentelemetry/core")], undefined);
});

test("request scopes relay trace headers without persisting them", async () => {
  const plain = [];
  const recorded = [];
  const wire = mtel.propagation();
  const source = { service: "comments" };
  const a = mtel.createEmitter({
    source,
    sink: {
      emit(row) {
        plain.push(row);
      },
    },
  });
  const b = mtel.createEmitter({
    source,
    sink: new mtel.TraceIdSink({
      emit(row) {
        recorded.push(row);
      },
    }),
  });
  await Promise.all(
    ["1234", "abcd"].map((post) => {
      const traceparent = parent.replace("4bf9", post);
      const headers = {
        traceparent,
        tracestate: "vendor=" + post,
        baggage: "post_id=" + post,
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

test("trace fields in baggage are independent of trace headers", () => {
  const wire = mtel.propagation();
  const headers = {
    baggage: "spanId=app, trace_id=custom;flag, traceparent=local, tracestate=opaque",
    traceparent: parent,
    tracestate: "vendor=one",
  };
  wire.receive(headers).run(() => {
    assert.deepEqual(Object.fromEntries(wire.inject()), headers);
    assert.equal(mtel.context().trace_id, "custom");
  });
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
    const sink = new mtel.TraceIdSink({
      emit(event) {
        records.push(event);
      },
    });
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

test("injection requires room for all missing baggage members", () => {
  const p = mtel.propagation();
  const members = Array.from({ length: 63 }, (_, i) => "k" + i + "=x");
  p.receive({ traceparent: parent }).run(() =>
    mtel.scope({ a: "1", b: "=" }).run(() => {
      const baggage = members.join(",");
      assert.deepEqual(Object.fromEntries(p.inject({ baggage })), { baggage, traceparent: parent });
      members[0] = "a=;origin=edge";
      const full = p.inject({ baggage: members.join(",") });
      assert.equal(full.get("baggage"), members.join(",") + ", b=%3D");
      assert.equal(p.inject(full).get("baggage"), full.get("baggage"));

      const suffix = ", a=1, b=%3D";
      const prefix = "x=" + "z".repeat(8192 - 2 - suffix.length);
      assert.equal(p.baggage(prefix), prefix + suffix);
      assert.equal(p.baggage(prefix + "z"), prefix + "z");
      mtel.scope({ c: "x".repeat(8193) }).run(() => {
        assert.deepEqual(Object.fromEntries(p.inject()), { traceparent: parent });
      });
    }),
  );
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

test("propagation merges baggage once and preserves the existing values", () => {
  const wire = mtel.propagation();
  for (const opts of [false, ["user_id"], { keys: [] }, { traceContext: false }]) {
    assert.throws(() => mtel.propagation(opts), TypeError);
  }
  assert.throws(() => mtel.scope({ user_id: 7 }), TypeError);
  mtel.scope({ tenant: "local", user: "U7" }).run(() => {
    const merged = wire.inject([
      ["baggage", "tenant=;origin=edge"],
      ["baggage", "team=a"],
    ]);
    assert.equal(merged.get("baggage"), "tenant=;origin=edge, team=a, user=U7");
    assert.equal(wire.inject(merged).get("baggage"), merged.get("baggage"));
  });
});

test("baggage properties follow inherited fields only", async () => {
  const p = mtel.propagation();
  const baggage = "post_id=P42;origin=edge;flag;tag=a%3Bb;tag=,user_id=U7;vendor=a=b";
  const fields = { post_id: "P42", user_id: "U7" };
  const rows = [];
  const app = mtel.createEmitter({
    source: { service: "comments" },
    sink: {
      emit(row) {
        rows.push(row);
      },
    },
  });
  assert.deepEqual(p.extract({ baggage }), fields);
  await p.receive({ baggage }).run(async () => {
    assert.deepEqual(mtel.context(), fields);
    app.event("comment.posted");
    assert.deepEqual(rows[0].context, fields);
    app.scope({ post_id: undefined, job_id: undefined }).run(() => {
      assert.deepEqual(mtel.context(), fields);
      assert.equal(p.baggage(), baggage.replace(",", ", "));
      mtel.scope({ user_id: "", post_id: undefined }).run(() => {
        assert.deepEqual(mtel.context(), { post_id: "P42", user_id: "" });
        assert.equal(p.baggage(), "post_id=P42;origin=edge;flag;tag=a%3Bb;tag=, user_id=");
      });
    });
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

test("a delayed field scope restores incoming headers independently of the active span and emitter", async (t) => {
  const { context, ROOT_CONTEXT, trace } = await import("@opentelemetry/api");
  const { AsyncLocalStorageContextManager } = await import("@opentelemetry/context-async-hooks");
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  t.after(() => context.disable());
  const wire = mtel.propagation();
  const empty = mtel.scope({});
  const saved = wire
    .receive({ traceparent: parent, tracestate: "vendor=1" })
    .run(() => mtel.scope({ post_id: "P42" }));
  const plain = [];
  const otel = await import("@monotelemetry/node/opentelemetry");
  const traced = [];
  const active = [];
  const first = [];
  const second = [];
  const app = mtel.createEmitter({
    source: { service: "worker" },
    sink: new mtel.MultiSink(
      {
        emit(event) {
          plain.push(event);
        },
      },
      new mtel.TraceIdSink({
        emit(event) {
          traced.push(event);
        },
      }),
      new otel.SpanContextSink({
        emit(event) {
          active.push(event);
        },
      }),
      new mtel.TraceIdSink(
        new otel.SpanContextSink({
          emit(event) {
            first.push(event);
          },
        }),
      ),
      new otel.SpanContextSink(
        new mtel.TraceIdSink({
          emit(event) {
            second.push(event);
          },
        }),
      ),
    ),
  });
  t.after(() => app.shutdown());
  const span = { traceId: "a".repeat(32), spanId: "b".repeat(16), traceFlags: 1 };
  const outer = parent.replace("4bf9", "5555");
  await context.with(trace.setSpanContext(ROOT_CONTEXT, span), () =>
    wire.receive({ traceparent: outer }).run(() =>
      app.run(async () => {
        await saved.run(async () => {
          await setImmediate();
          mtel.event("comment.posted");
          mtel.scope({ trace_id: "" }).run(() => mtel.event("comment.edited"));
          mtel.scope({ span_id: "other" }).run(() => mtel.event("job.conflicting"));
          mtel.scope({ span_id: span.spanId }).run(() => mtel.event("job.matching"));
          assert.deepEqual(Object.fromEntries(wire.inject()), {
            baggage: "post_id=P42",
            traceparent: parent,
            tracestate: "vendor=1",
          });
          assert.equal(wire.inject({ traceparent: "owned" }).get("traceparent"), "owned");
        });
        assert.equal(wire.inject().get("traceparent"), outer);
        assert.equal(
          empty.run(() => wire.inject().has("traceparent")),
          false,
        );
      }),
    ),
  );
  assert.deepEqual(plain[0].context, { post_id: "P42" });
  assert.deepEqual(traced[0].context, { post_id: "P42", trace_id: parent.slice(3, 35) });
  assert.deepEqual(active[0].context, { post_id: "P42", trace_id: span.traceId, span_id: span.spanId });
  assert.deepEqual(first[0].context, traced[0].context);
  assert.deepEqual(second[0].context, active[0].context);
  for (const events of [plain, traced, active, first, second]) {
    assert.deepEqual(events[1].context, { post_id: "P42", trace_id: "" });
  }
  for (const events of [first, second]) {
    assert.deepEqual(events[2].context, { post_id: "P42", span_id: "other" });
    assert.deepEqual(events[3].context, active[0].context);
  }
  const copy = mtel.addContext(plain[0], "job", "J1");
  assert.equal(mtel.addContext(copy, "job", "J2").context.job, "J1");
  assert.equal(plain[0].context.job, undefined);
});
