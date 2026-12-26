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

function readLimited(limit: number, writes: ReadonlyArray<string>) {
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
    // Dropped records are not assembled, but trailing top-level type fields
    // are still reported so callers can distinguish tool calls from messages.
    expect(
      readLimited(100, [`{"content":"${"x".repeat(5000)}`, '","type":"TOOL_CALL"}']).reported,
    ).toEqual([["type", "TOOL_CALL"]]);
  });

  it("never reports a key truncated by the reserve budget or the dropped cap", () => {
    // A key ending in "type" cut by the budget must not pose as the whole key.
    expect(readLimited(65, ['{"x', 'type":"TOOL_CALL","type":"USER_INPUT"}']).reported).toEqual([
      ["type", "USER_INPUT"],
    ]);
    // A real "type" key split across the budget boundary is incomplete too.
    expect(readLimited(70, ['{"ty', 'pe":"TOOL_CALL","type":"USER_INPUT"}']).reported).toEqual([
      ["type", "USER_INPUT"],
    ]);
    // A giant key past the cap in an already dropped record must not match either.
    expect(
      readLimited(100, [
        `{"content":"${"x".repeat(5000)}`,
        `","${"x".repeat(5000)}`,
        'type":"TOOL_CALL","type":"USER_INPUT"}',
      ]).reported,
    ).toEqual([["type", "USER_INPUT"]]);
  });

  it("reports a top-level key or type value cut by the reserve budget as dropped", () => {
    // Cut inside "type" key: field name is unknown; later duplicate type clears it.
    expect(readLimited(70, ['{"ty', 'pe":"USER_INPUT","type":"TOOL_CALL"}'])).toEqual({
      reported: [["type", "TOOL_CALL"]],
      dropped: [undefined],
    });
    // Cut inside type value: key is known, partial value is never reported.
    expect(readLimited(250, ['{"type":"USER_', 'INPUT"}'])).toEqual({
      reported: [],
      dropped: ["type"],
    });
    // Cut inside another top-level value names it so the following type is still learned.
    expect(readLimited(250, ['{"content":"xxxx', 'xxxx","type":"TOOL_CALL"}'])).toEqual({
      reported: [["type", "TOOL_CALL"]],
      dropped: ["content"],
    });
    // Cut exactly at endString: complete type was already reported, not dropped.
    expect(readLimited(300, ['{"type":"USER_INPUT"}'])).toEqual({
      reported: [["type", "USER_INPUT"]],
      dropped: [],
    });
    // Cut on the keyValue token of a top-level string: long value past the
    // dropped cap fires onTopLevelStringDropped; short value still reports cleanly.
    expect(readLimited(100, [`{"content":"${"x".repeat(5000)}`, '","type":"TOOL_CALL"}'])).toEqual({
      reported: [["type", "TOOL_CALL"]],
      dropped: ["content"],
    });
    expect(readLimited(100, ['{"type":"USER_INPUT"}'])).toEqual({
      reported: [["type", "USER_INPUT"]],
      dropped: [],
    });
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
