import assert from "node:assert/strict";
import { test } from "node:test";
import { createEmitter } from "@monotelemetry/node";
import { Tracker } from "@monotelemetry/node/aggregate";

test("filtering advances the interval and failed samples keep the last reading", (t) => {
  const hits = [];
  let enabled = false;
  const app = createEmitter({
    source: {},
    sink: {
      enabled: () => enabled,
      emit(record) {
        hits.push(record.body.hits);
      },
    },
  });
  t.after(() => app.shutdown());
  const tracker = new Tracker();
  const first = tracker.sample(() => 100);
  assert.equal(first.current, 100);
  assert.equal(first.interval, undefined);

  function report(value) {
    const { interval } = tracker.sample(() => value);
    app.event("cache.activity", { interval_s: interval.elapsed, hits: interval.delta((n) => n) });
  }
  report(112);
  enabled = true;
  assert.throws(
    () =>
      tracker.sample(() => {
        throw new Error("offline");
      }),
    /offline/,
  );
  report(115);
  report(2);
  assert.deepEqual(hits, [3, 2]);
});

test("intervals retain their own snapshots and handle resets per field", () => {
  const tracker = new Tracker();
  tracker.sample(() => ({ hits: 100, misses: 4 }));
  assert.throws(() => tracker.sample(async () => ({ hits: 112, misses: 5 })), /synchronous/);
  const { interval } = tracker.sample(() => ({ hits: 3, misses: 6 }));
  tracker.sample(() => ({ hits: 10, misses: 8 }));
  assert.equal(
    interval.delta((s) => s.hits),
    3,
  );
  assert.equal(
    interval.delta((s) => s.misses),
    2,
  );
});
