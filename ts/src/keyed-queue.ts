// Runs async tasks one at a time per key. The Node Pub/Sub client emits `message` in order per ordering
// key but does not await the handler, so an async handler needs its own per-order lane.
export type TaskResult = "done" | "retry";

interface Entry {
  task: () => Promise<TaskResult>;
  skip: () => void;
}

export class KeyedSerialQueue {
  readonly #lanes = new Map<string, Entry[]>();
  #idleWaiters: Array<() => void> = [];

  // Tasks of one key run in push order, never overlapping; different keys run concurrently. When a task
  // resolves "retry", the tasks already queued behind it for that key are not run: their `skip` is called
  // instead, in order. A task must not reject; the queue does not catch.
  push(key: string, task: () => Promise<TaskResult>, skip: () => void): void {
    const lane = this.#lanes.get(key);
    if (lane !== undefined) {
      lane.push({ task, skip });
      return;
    }
    const fresh: Entry[] = [{ task, skip }];
    this.#lanes.set(key, fresh);
    void this.#drain(key, fresh);
  }

  // Resolves when nothing is queued or running.
  idle(): Promise<void> {
    if (this.#lanes.size === 0) {
      return Promise.resolve();
    }
    const { promise, resolve } = Promise.withResolvers<void>();
    this.#idleWaiters.push(resolve);
    return promise;
  }

  async #drain(key: string, lane: Entry[]): Promise<void> {
    for (let entry = lane.shift(); entry !== undefined; entry = lane.shift()) {
      if ((await entry.task()) === "retry") {
        for (const behind of lane.splice(0)) {
          behind.skip();
        }
      }
    }
    // No await between the last shift and this delete, so a push cannot slip in between.
    this.#lanes.delete(key);
    if (this.#lanes.size === 0) {
      const waiters = this.#idleWaiters;
      this.#idleWaiters = [];
      for (const resolve of waiters) {
        resolve();
      }
    }
  }
}
