import { TraceIdSink } from "@monotelemetry/node/tracecontext";
import * as wire from "@monotelemetry/node/propagation";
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
    sink: new TraceIdSink({
      emit(row) {
        events.push(row);
      },
    }),
  });
  wire.receive({ traceparent: parent, baggage: "post_id=P42" }).run(() => {
    app.event("comment.posted");
    assert.equal(wire.inject().get("traceparent"), parent);
  });
  await app.shutdown();
  assert.deepEqual(events[0].context, { post_id: "P42", trace_id: parent.slice(3, 35) });
  assert.equal(require.cache[require.resolve("@opentelemetry/api")], undefined);
  assert.equal(require.cache[require.resolve("@opentelemetry/core")], undefined);
});

test("receive saves headers and fills missing IDs on each run", async () => {
  const rows = [];
  const original = mtel.createEmitter({
    source: { service: "original" },
    sink: { emit: (e) => rows.push(e) },
  });
  const app = mtel.createEmitter({ source: { service: "worker" }, sink: { emit: (e) => rows.push(e) } });
  const headers = { baggage: "user=remote;tag,file=F42;public" };
  const incoming = original.scope({ user: "original" }).run(() => wire.receive(headers));
  const passthrough = wire.receive(headers, { traceContext: false });
  headers.baggage = "user=changed";
  const saved = await app.run(() =>
    wire.receive({ traceparent: parent, baggage: "user=local;private" }).run(async () => {
      await incoming.run(async () => {
        await Promise.resolve();
        mtel.event("file.checked");
        assert.equal(wire.inject().get("baggage"), "file=F42;public, user=local;private");
        assert.equal(wire.inject().has("traceparent"), false);
      });
      assert.deepEqual(mtel.context(), { user: "local" });
      assert.equal(wire.inject().get("traceparent"), parent);
      assert.equal(
        passthrough.run(() => wire.inject().get("traceparent")),
        parent,
      );
      return incoming.run(mtel.snapshot);
    }),
  );
  mtel
    .scope({ user: "" })
    .run(() => incoming.run(() => assert.equal(wire.inject().get("baggage"), "file=F42;public, user=")));
  assert.equal(
    incoming.run(() => wire.inject().get("baggage")),
    "file=F42;public, user=remote;tag",
  );
  original.run(() => saved.run(() => mtel.event("file.saved")));
  await Promise.all([app.shutdown(), original.shutdown()]);
  assert.deepEqual(
    rows.map((row) => [row.source.service, row.context]),
    [
      ["worker", { user: "local", file: "F42" }],
      ["worker", { user: "local", file: "F42" }],
    ],
  );
});

test("request scopes relay trace headers without persisting them", async () => {
  const plain = [];
  const recorded = [];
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
    sink: new TraceIdSink({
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
  for (const bad of [parent + "-extra", parent.replace(parent.slice(3, 35), "0".repeat(32)), ""]) {
    wire
      .receive({ traceparent: bad, tracestate: "k=1" })
      .run(() => assert.deepEqual(Object.fromEntries(wire.inject()), {}));
  }
  wire.receive({ traceparent: parent, tracestate: "k=1,k=2" }).run(() => {
    assert.deepEqual(Object.fromEntries(wire.inject()), { traceparent: parent });
    const records = [];
    const sink = new TraceIdSink({
      emit(event) {
        records.push(event);
      },
    });
    const app = mtel.createEmitter({ source: {}, sink });
    mtel.scope({ trace_id: "own" }).run(() => app.event("explicit"));
    assert.deepEqual(records[0].context, { trace_id: "own" });
  });
});

test("an unsupported version clears the inherited trace", () => {
  const future = "01" + parent.slice(2);
  wire.receive({ traceparent: parent, tracestate: "a=outer" }).run(() => {
    for (const traceparent of [future, future + "-extension", "ff" + parent.slice(2)]) {
      wire.receive({ traceparent, tracestate: "a=inner" }).run(() => {
        assert.deepEqual(Object.fromEntries(wire.inject()), {});
      });
    }
  });
});

test("valid vendor state passes through unchanged", () => {
  const traceparent = parent;
  const relay = (tracestate) =>
    wire.receive({ traceparent, tracestate }).run(() => Object.fromEntries(wire.inject()));
  const tracestate = "a=one, ,1@vendor=two";
  assert.deepEqual(relay(tracestate), { traceparent, tracestate });
  for (const state of ["a =one", "a=one,a=two", "a=one\n", "foo=one,☃=two"]) {
    assert.deepEqual(relay(state), { traceparent });
  }
});

test("injection requires room for all missing baggage members", () => {
  const members = Array.from({ length: 63 }, (_, i) => "k" + i + "=x");
  wire.receive({ traceparent: parent }).run(() =>
    mtel.scope({ a: "1", b: "=" }).run(() => {
      const baggage = members.join(",");
      assert.deepEqual(Object.fromEntries(wire.inject({ baggage })), { baggage, traceparent: parent });
      members[0] = "a=;origin=edge";
      const full = wire.inject({ baggage: members.join(",") });
      assert.equal(full.get("baggage"), members.join(",") + ", b=%3D");
      assert.equal(wire.inject(full).get("baggage"), full.get("baggage"));

      const suffix = ", a=1, b=%3D";
      const prefix = "x=" + "z".repeat(8192 - 2 - suffix.length);
      assert.equal(wire.inject({ baggage: prefix }).get("baggage"), prefix + suffix);
      assert.equal(wire.inject({ baggage: prefix + "z" }).get("baggage"), prefix + "z");
      mtel.scope({ c: "x".repeat(8193) }).run(() => {
        assert.deepEqual(Object.fromEntries(wire.inject()), { traceparent: parent });
      });
    }),
  );
});

test("baggage byte and member limits apply to the combined header", () => {
  const full = Array.from({ length: 64 }, (_, i) => `k${i}=ok`).join(",");
  assert.equal(Object.keys(wire.receive({ Baggage: full }).run(mtel.context)).length, 64);
  assert.deepEqual(wire.receive({ baggage: [full, "more=1"] }).run(mtel.context), {});
  assert.deepEqual(wire.receive({ baggage: "a=1,b=" + "中".repeat(3000) }).run(mtel.context), {});
  assert.deepEqual(wire.receive({ baggage: "valid=1,bad=%ZZ,utf=%FF" }).run(mtel.context), {
    valid: "1",
    utf: "�",
  });
  const state = "," + Array.from({ length: 32 }, (_, i) => `k${i}=${"x".repeat(20)}`).join(",");
  wire.receive({ Traceparent: parent, Tracestate: state }).run(() => {
    assert.equal(wire.inject().get("tracestate"), state);
  });
  wire.receive({ Traceparent: parent, traceparent: parent }).run(() => {
    assert.equal(wire.inject().has("traceparent"), false);
  });
});

test("propagation merges baggage once and preserves the existing values", () => {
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
  await wire.receive({ baggage }).run(async () => {
    assert.deepEqual(mtel.context(), fields);
    app.event("comment.posted");
    assert.deepEqual(rows[0].context, fields);
    app.scope({ post_id: undefined, job_id: undefined }).run(() => {
      assert.deepEqual(mtel.context(), fields);
      assert.equal(wire.inject().get("baggage"), baggage.replace(",", ", "));
      mtel.scope({ user_id: "", post_id: undefined }).run(() => {
        assert.deepEqual(mtel.context(), { post_id: "P42", user_id: "" });
        assert.equal(wire.inject().get("baggage"), "post_id=P42;origin=edge;flag;tag=a%3Bb;tag=, user_id=");
      });
    });
    await Promise.all(
      ["P42", "P43"].map((post_id) =>
        mtel.scope({ post_id }).run(async () => {
          await setImmediate();
          assert.equal(wire.inject().get("baggage"), "post_id=" + post_id + ", user_id=U7;vendor=a=b");
        }),
      ),
    );
    wire.receive({ baggage: "post_id=P9;other,extra=1;flag" }).run(() => {
      assert.equal(wire.inject().get("baggage"), "extra=1;flag, " + baggage.replace(",", ", "));
    });
    assert.equal(
      wire.inject({ baggage: "post_id=explicit;manual" }).get("baggage"),
      "post_id=explicit;manual, user_id=U7;vendor=a=b",
    );
    assert.equal(wire.inject().get("baggage"), baggage.replace(",", ", "));
  });
  assert.equal(wire.inject().get("baggage"), null);
  const require = createRequire(import.meta.url);
  assert.equal(require.cache[require.resolve("@opentelemetry/core")], undefined);
});

test("baggage property validation and budget", () => {
  const raw = "a=1;old,b=2; flag ; k = v ,c=3;bad name,d=4;q=%ZZ,e=5;x=bad\nvalue";
  wire.receive({ baggage: [raw, "a=2,b=3;"] }).run(() => {
    assert.equal(wire.inject().get("baggage"), "a=2, b=2;flag;k=v");
  });
  const baggage = "a=1;v=" + "x".repeat(8192 - 6);
  wire.receive({ baggage }).run(() => {
    assert.equal(wire.inject().get("baggage"), baggage);
    assert.equal(wire.inject({ baggage: "b=2" }).get("baggage"), "b=2");
  });
  assert.deepEqual(wire.receive({ baggage: baggage + "x" }).run(mtel.context), {});
});

test("a snapshot restores its incoming headers and emitter without changing the active span", async (t) => {
  const { context, ROOT_CONTEXT, trace } = await import("@opentelemetry/api");
  const { AsyncLocalStorageContextManager } = await import("@opentelemetry/context-async-hooks");
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  t.after(() => context.disable());
  const empty = mtel.snapshot();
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
      new TraceIdSink({
        emit(event) {
          traced.push(event);
        },
      }),
      new otel.SpanContextSink({
        emit(event) {
          active.push(event);
        },
      }),
      new TraceIdSink(
        new otel.SpanContextSink({
          emit(event) {
            first.push(event);
          },
        }),
      ),
      new otel.SpanContextSink(
        new TraceIdSink({
          emit(event) {
            second.push(event);
          },
        }),
      ),
    ),
  });
  t.after(() => app.shutdown());
  const saved = wire
    .receive({ traceparent: parent, tracestate: "vendor=1" })
    .run(() => app.scope({ post_id: "P42" }).run(mtel.snapshot));
  const span = { traceId: "a".repeat(32), spanId: "b".repeat(16), traceFlags: 1 };
  const outer = parent.replace("4bf9", "5555");
  await context.with(trace.setSpanContext(ROOT_CONTEXT, span), () =>
    wire.receive({ traceparent: outer }).run(async () => {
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
  );
  assert.deepEqual(plain[0].context, { post_id: "P42" });
  assert.deepEqual(traced[0].context, { post_id: "P42", trace_id: parent.slice(3, 35) });
  assert.deepEqual(active[0].context, { post_id: "P42", trace_id: span.traceId, span_id: span.spanId });
  assert.deepEqual(first[0].context, traced[0].context);
  assert.deepEqual(second[0].context, active[0].context);
  for (const events of [plain, traced, active, first, second]) {
    assert.deepEqual(events[1].context, { post_id: "P42", trace_id: "" });
  }
  assert.deepEqual(traced[3].context, { post_id: "P42", span_id: span.spanId });
  for (const events of [first, second]) {
    assert.deepEqual(events[2].context, { post_id: "P42", span_id: "other" });
    assert.deepEqual(events[3].context, active[0].context);
  }
});

test("each protocol can be switched off independently", () => {
  const source = { baggage: "a=b", traceparent: parent };
  wire.receive(source).run(() => {
    assert.deepEqual([...wire.inject(undefined, { traceContext: false })], [["baggage", "a=b"]]);
    assert.deepEqual([...wire.inject(undefined, { baggage: false })], [["traceparent", parent]]);
  });
  wire
    .receive(source, { traceContext: false })
    .run(() => assert.equal(wire.inject().has("traceparent"), false));
  wire.receive(source, { baggage: false }).run(() => assert.equal(wire.inject().has("baggage"), false));
});

test("invalid members leave room for the local value on repeated injection", () => {
  mtel.scope({ id: "local" }).run(() => {
    for (const invalid of ["id", "id=%ZZ", "id=bad;=unknown"]) {
      const once = wire.inject({ baggage: invalid });
      assert.equal(once.get("baggage"), invalid + ", id=local");
      assert.equal(wire.inject(once).get("baggage"), once.get("baggage"));
    }
  });
});

test("the incoming trace leaves unlinked span summaries alone", async () => {
  const rows = [];
  const app = mtel.createEmitter({ sink: new TraceIdSink({ emit: (r) => rows.push(r.context) }) });
  wire.receive({ traceparent: parent }).run(() => {
    app.event("span", { span_name: "read", kind: "internal" });
    app.event("span");
  });
  await app.shutdown();
  assert.deepEqual(rows, [{}, { trace_id: parent.slice(3, 35) }]);
});
