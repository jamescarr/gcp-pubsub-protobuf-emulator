import { describe, expect, it } from "vitest";
import { KeyedSerialQueue, type TaskResult } from "../src/keyed-queue.js";

// One microtask turn: lets other keys' tasks start without a wall-clock wait.
const tick = () => Promise.resolve();

describe("KeyedSerialQueue", () => {
  it("runs the tasks of one key in push order without overlap", async () => {
    const queue = new KeyedSerialQueue();
    const log: string[] = [];
    let running = 0;
    let maxRunning = 0;
    const task = (name: string) => async (): Promise<TaskResult> => {
      running++;
      maxRunning = Math.max(maxRunning, running);
      log.push(`start ${name}`);
      await tick();
      log.push(`end ${name}`);
      running--;
      return "done";
    };

    for (const name of ["a", "b", "c"]) {
      queue.push("order-1", task(name), () => log.push(`skip ${name}`));
    }
    await queue.idle();

    expect(log).toEqual(["start a", "end a", "start b", "end b", "start c", "end c"]);
    expect(maxRunning).toBe(1);
  });

  it("runs different keys concurrently", async () => {
    const queue = new KeyedSerialQueue();
    let running = 0;
    let maxRunning = 0;
    const task = async (): Promise<TaskResult> => {
      running++;
      maxRunning = Math.max(maxRunning, running);
      await tick();
      running--;
      return "done";
    };

    queue.push("order-1", task, () => {});
    queue.push("order-2", task, () => {});
    await queue.idle();

    expect(maxRunning).toBe(2);
  });

  it("skips the tasks queued behind a retry, in order, and leaves other keys alone", async () => {
    const queue = new KeyedSerialQueue();
    const log: string[] = [];
    const task = (name: string, result: TaskResult) => async (): Promise<TaskResult> => {
      await tick();
      log.push(`run ${name}`);
      return result;
    };
    const skip = (name: string) => () => log.push(`skip ${name}`);

    queue.push("order-1", task("a1", "retry"), skip("a1"));
    queue.push("order-1", task("a2", "done"), skip("a2"));
    queue.push("order-1", task("a3", "done"), skip("a3"));
    queue.push("order-2", task("b1", "done"), skip("b1"));
    queue.push("order-2", task("b2", "done"), skip("b2"));
    await queue.idle();

    expect(log.filter((entry) => entry.includes("a"))).toEqual(["run a1", "skip a2", "skip a3"]);
    expect(log.filter((entry) => entry.includes("b"))).toEqual(["run b1", "run b2"]);
  });

  it("runs a task pushed after its key drained", async () => {
    const queue = new KeyedSerialQueue();
    const log: string[] = [];
    queue.push("order-1", async () => (log.push("first"), "retry"), () => {});
    await queue.idle();

    queue.push("order-1", async () => (log.push("second"), "done"), () => log.push("skipped"));
    await queue.idle();

    expect(log).toEqual(["first", "second"]);
  });

  it("resolves idle() only after the last task finished", async () => {
    const queue = new KeyedSerialQueue();
    let finished = false;
    queue.push(
      "order-1",
      async () => {
        await tick();
        finished = true;
        return "done";
      },
      () => {},
    );

    await queue.idle();

    expect(finished).toBe(true);
  });

  it("resolves idle() at once when nothing was pushed", async () => {
    await new KeyedSerialQueue().idle();
  });
});
