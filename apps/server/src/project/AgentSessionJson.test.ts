import { describe, expect, it } from "@effect/vitest";

import { createTranscriptJsonReader, TranscriptJsonLimitError } from "./AgentSessionJson.ts";

function read(
  json: string,
  size: number,
  select: (path: ReadonlyArray<string | number | null>) => boolean = () => true,
) {
  const reader = createTranscriptJsonReader(() => {}, select);
  for (let offset = 0; offset < json.length; offset += size)
    reader.write(json.slice(offset, offset + size));
  return reader.finish();
}

/** Feeds `writes` under a reserve budget; the record must drop, not assemble. */
function budgeted(limit: number, writes: ReadonlyArray<string>) {
  let used = 0;
  const reported: Array<readonly [string, string]> = [];
  const dropped: Array<string | undefined> = [];
  const reader = createTranscriptJsonReader(
    (bytes) => {
      used += bytes;
      return used <= limit;
    },
    () => true,
    {
      onTopLevelString: (key, value) => reported.push([key, value]),
      onTopLevelStringDropped: (key) => dropped.push(key),
    },
  );
  for (const write of writes) reader.write(write);
  expect(reader.finish()).toBeUndefined();
  return { reported, dropped };
}

describe("transcript JSON projection", () => {
  it("matches JSON.parse across 1-character boundaries", () => {
    for (const text of [
      '{"a":1,"a":2,"b":"before","b":"after"}',
      '{"a":{"x":1},"a":{"y":2},"b":[],"c":{}}',
      '{"a":[null,true,false,1,-2.3e4,"😀\\u0061\\\\\\"",{},[],[1,2]]}',
      '{"a":"s","a":null,"b":null,"b":"s","c":0,"c":false}',
      '{"__proto__":{"polluted":true},"constructor":1,"__proto__":2}',
    ])
      expect(read(text, 1)).toEqual(JSON.parse(text));
  });

  it("projects siblings and array elements without merging repeated parent objects", () => {
    const text =
      '{"message":{"usage":{"input":100},"content":"large"},"message":{"usage":{"output":5},"content":[1,2]},"rows":[{"keep":1,"drop":2},{"keep":3}],"drop":{"keep":4}}';
    const projected = read(text, 1, (path) => {
      if (path[0] === "drop") return false;
      return !path.includes("content") && !path.includes("drop");
    });
    expect(projected).toEqual({
      message: { usage: { output: 5 } },
      rows: [{ keep: 1 }, { keep: 3 }],
    });
  });

  it("rejects malformed input", () => {
    expect(read('{"a":', 1)).toBeUndefined();
  });

  it("retains the import allocation and depth limits", () => {
    const limited = createTranscriptJsonReader(
      () => {
        throw new TranscriptJsonLimitError({ message: "budget" });
      },
      () => true,
    );
    expect(() => limited.write('{"a":1}')).toThrow(TranscriptJsonLimitError);
    expect(() => read("[".repeat(129) + "0" + "]".repeat(129), 10)).toThrow(
      TranscriptJsonLimitError,
    );
  });

  it("drops the record when reserve returns false but still reports a later type", () => {
    // However the oversized value is chunked, the dropped record is not
    // assembled, but a later top-level type still tells a tool call from
    // a real message.
    const { reported } = budgeted(100, [
      `{"content":"${"x".repeat(5000)}`,
      '","type":"TOOL_CALL"}',
    ]);
    expect(reported).toEqual([["type", "TOOL_CALL"]]);
  });

  it("never reports a key truncated by the reserve budget or the dropped cap", () => {
    // A trailing "type" chunk must not pose as the whole key, whether the
    // budget ran out inside a longer key, split a real "type" key, or a
    // giant key in a dropped record exceeded the key cap; a later real
    // type field is still reported.
    const cases: ReadonlyArray<readonly [number, ReadonlyArray<string>]> = [
      [65, ['{"x', 'type":"TOOL_CALL","type":"USER_INPUT"}']],
      [70, ['{"ty', 'pe":"TOOL_CALL","type":"USER_INPUT"}']],
      [
        100,
        [
          `{"content":"${"x".repeat(5000)}`,
          `","${"x".repeat(5000)}`,
          'type":"TOOL_CALL","type":"USER_INPUT"}',
        ],
      ],
    ];
    for (const [limit, writes] of cases)
      expect(budgeted(limit, writes).reported).toEqual([["type", "USER_INPUT"]]);
  });

  it("reports a top-level key or type value cut by the reserve budget as dropped", () => {
    const cases = [
      // Budget ends inside the "type" key: the field name is unknown, so
      // the record must not be assumed not-a-message; a later duplicate
      // type is still reported in full.
      {
        limit: 70,
        writes: ['{"ty', 'pe":"USER_INPUT","type":"TOOL_CALL"}'],
        reported: [["type", "TOOL_CALL"]],
        dropped: [undefined],
      },
      // Budget ends inside the type value: key known, partial value never reported.
      { limit: 250, writes: ['{"type":"USER_', 'INPUT"}'], reported: [], dropped: ["type"] },
      // A drop in another field names it, so it can be ignored while the
      // following type is still learned.
      {
        limit: 250,
        writes: ['{"content":"xxxx', 'xxxx","type":"TOOL_CALL"}'],
        reported: [["type", "TOOL_CALL"]],
        dropped: ["content"],
      },
      // Budget ends exactly at endString: the complete type was already
      // reported and must not also count as dropped (unknown).
      {
        limit: 300,
        writes: ['{"type":"USER_INPUT"}'],
        reported: [["type", "USER_INPUT"]],
        dropped: [],
      },
    ];
    for (const { limit, writes, reported, dropped } of cases)
      expect(budgeted(limit, writes)).toEqual({ reported, dropped });
  });

  it("does not charge keys in unselected objects", () => {
    const unselected = Object.fromEntries(
      Array.from({ length: 80 }, (_, index) => [`key-${index}-${"x".repeat(80)}`, null]),
    );
    const text = JSON.stringify({ cwd: "/tmp/project", drop: unselected });
    const limited = (
      limit: number,
      select: (path: ReadonlyArray<string | number | null>) => boolean,
    ) => {
      let used = 0;
      const reader = createTranscriptJsonReader((bytes) => {
        used += bytes;
        if (used > limit) throw new TranscriptJsonLimitError({ message: "budget" });
      }, select);
      reader.write(text);
      return reader.finish();
    };
    expect(limited(10_000, (path) => path.length === 0 || path[0] === "cwd")).toEqual({
      cwd: "/tmp/project",
    });
    expect(() => limited(100, () => true)).toThrow(TranscriptJsonLimitError);
  });
});
