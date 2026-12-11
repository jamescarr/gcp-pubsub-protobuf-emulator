import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import { decodeEvent, EVENT_TYPE, encodeEvent, InvalidEventError } from "../src/envelope.js";

interface Vector {
  name: string;
  data_hex: string;
  attributes: Record<string, string>;
  expect: string;
  expect_type: string | null;
}

const vectors: Vector[] = JSON.parse(
  readFileSync(new URL("../../testdata/envelope_vectors.json", import.meta.url), "utf8"),
);

describe("envelope vectors shared with Python", () => {
  it.each(vectors)("$name", (vector) => {
    const data = Uint8Array.from(Buffer.from(vector.data_hex, "hex"));
    if (vector.expect !== "ok") {
      let thrown: unknown;
      try {
        decodeEvent(data, vector.attributes);
      } catch (err) {
        thrown = err;
      }
      expect(thrown).toBeInstanceOf(InvalidEventError);
      expect((thrown as InvalidEventError).reason).toBe(vector.expect);
      return;
    }

    const decoded = decodeEvent(data, vector.attributes);
    const type = decoded.payload.case === undefined ? null : EVENT_TYPE[decoded.payload.case];
    expect(type).toBe(vector.expect_type);
    if (vector.expect_type !== null) {
      const wire = encodeEvent(decoded);
      expect(wire.attributes).toEqual(vector.attributes);
      expect(wire.orderingKey).toBe("ord-1");
    }
  });
});
