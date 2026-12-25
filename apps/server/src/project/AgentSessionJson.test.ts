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
    let used = 0;
    const reported: Array<readonly [string, string]> = [];
    const reader = createTranscriptJsonReader(
      (bytes) => {
        used += bytes;
        return used <= 100;
      },
      () => true,
      { onTopLevelString: (key, value) => reported.push([key, value]) },
    );
    reader.write(`{"content":"${"x".repeat(5000)}`);
    // The dropped record is not assembled, however it is chunked, but a
    // top-level type after the oversized value is still reported so the
    // caller can tell a tool call from a real message.
    reader.write('","type":"TOOL_CALL"}');
    expect(reader.finish()).toBeUndefined();
    expect(reported).toEqual([["type", "TOOL_CALL"]]);
  });

  it("never reports a key truncated by the reserve budget or the dropped cap", () => {
    const reportedWithLimit = (limit: number, writes: ReadonlyArray<string>) => {
      let used = 0;
      const reported: Array<readonly [string, string]> = [];
      const reader = createTranscriptJsonReader(
        (bytes) => {
          used += bytes;
          return used <= limit;
        },
        () => true,
        { onTopLevelString: (key, value) => reported.push([key, value]) },
      );
      for (const write of writes) reader.write(write);
      expect(reader.finish()).toBeUndefined();
      return reported;
    };
    // The budget runs out inside a key ending in "type": the remaining
    // chunk must not pose as the whole key, while a later real type
    // field is still reported.
    expect(reportedWithLimit(65, ['{"x', 'type":"TOOL_CALL","type":"USER_INPUT"}'])).toEqual([
      ["type", "USER_INPUT"],
    ]);
    // A real "type" key split across the budget boundary is incomplete
    // once reserve fails, so it is not reported either.
    expect(reportedWithLimit(70, ['{"ty', 'pe":"TOOL_CALL","type":"USER_INPUT"}'])).toEqual([
      ["type", "USER_INPUT"],
    ]);
    // A giant key in an already dropped record exceeds the key cap; its
    // trailing "type" chunk must not pose as the whole key.
    expect(
      reportedWithLimit(100, [
        `{"content":"${"x".repeat(5000)}`,
        `","${"x".repeat(5000)}`,
        'type":"TOOL_CALL","type":"USER_INPUT"}',
      ]),
    ).toEqual([["type", "USER_INPUT"]]);
  });

  it("reports a top-level key or type value cut by the reserve budget as dropped", () => {
    const run = (limit: number, writes: ReadonlyArray<string>) => {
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
    };
    // The budget runs out inside the "type" key itself: the field name is
    // unknown, so the caller must not assume the record is not a message.
    // A later duplicate type field is still reported in full.
    expect(run(70, ['{"ty', 'pe":"USER_INPUT","type":"TOOL_CALL"}'])).toEqual({
      reported: [["type", "TOOL_CALL"]],
      dropped: [undefined],
    });
    // The budget runs out inside the type value: the key is known, the
    // value is not, and the partial value is never reported.
    expect(run(250, ['{"type":"USER_', 'INPUT"}'])).toEqual({
      reported: [],
      dropped: ["type"],
    });
    // A drop inside another top-level value names that field, so the
    // caller can ignore it and still learn the type that follows.
    expect(run(250, ['{"content":"xxxx', 'xxxx","type":"TOOL_CALL"}'])).toEqual({
      reported: [["type", "TOOL_CALL"]],
      dropped: ["content"],
    });
    // The budget runs out exactly at endString: the complete type value
    // was already reported, so it must not also be reported as dropped
    // (which would mark a known type as unknown).
    expect(run(300, ['{"type":"USER_INPUT"}'])).toEqual({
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
