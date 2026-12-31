/**
 * Track consecutive snapshots before filtering and emitting events.
 * @packageDocumentation
 */

import { isPromise } from "node:util/types";

export { type Interval, type Reading, Tracker };

/** A successful sample from one source. */
interface Reading<T> {
  /** The latest snapshot. */
  readonly current: T;
  /** The interval since the previous successful sample, absent on the first reading. */
  readonly interval?: Interval<T>;
}

/** Two consecutive successful snapshots of one source. */
interface Interval<T> {
  /** The earlier snapshot. */
  readonly previous: T;
  /** The later snapshot. */
  readonly current: T;
  /** Monotonic time between the samples in seconds. */
  readonly elapsed: number;
  /**
   * Return the increase in a cumulative counter. A decrease counts as a reset to zero.
   *
   * @example
   * ```ts
   * import { Tracker } from "@monotelemetry/node/aggregate";
   * const tracker = new Tracker<{ hits: number }>();
   * tracker.sample(() => ({ hits: 10 }));
   * const { interval } = tracker.sample(() => ({ hits: 13 }));
   * console.log(interval?.delta(s => s.hits));
   * ```
   */
  delta(field: (snapshot: T) => number): number;
}

/** Track independent snapshots of one source. Keep each snapshot unchanged after sampling. */
class Tracker<T> {
  #last?: { at: number; value: T };

  /**
   * Read a synchronous snapshot. If the callback throws, the previous snapshot and time stay intact.
   *
   * @example
   * ```ts
   * import { Tracker } from "@monotelemetry/node/aggregate";
   * const tracker = new Tracker<NodeJS.CpuUsage>();
   * tracker.sample(() => process.cpuUsage());
   * const { current, interval } = tracker.sample(() => process.cpuUsage());
   * console.log(current.user, interval?.delta(s => s.user));
   * ```
   */
  sample(read: () => T): Reading<T> {
    const current = read();
    if (isPromise(current)) {
      current.catch(() => {});
      throw new TypeError("sample requires a synchronous snapshot");
    }
    const at = performance.now();
    const last = this.#last;
    this.#last = { at, value: current };
    if (!last) return { current };

    const previous = last.value;
    return {
      current,
      interval: {
        previous,
        current,
        elapsed: (at - last.at) / 1000,
        delta(field) {
          const end = field(current);
          const start = field(previous);
          return end < start ? end : end - start;
        },
      },
    };
  }
}
