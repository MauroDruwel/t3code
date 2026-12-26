import * as Schema from "effect/Schema";
import * as SchemaAST from "effect/SchemaAST";
import { none, type Many } from "stream-chain/defs.js";
import { Assembler } from "stream-json/core/assembler.js";
import * as StreamJson from "stream-json/core/parser.js";
import type { ParserOptions, Token } from "stream-json/core/parser.js";

type JsonPath = ReadonlyArray<string | number | null>;
type JsonValueKind = "object" | "array" | "string" | "number" | "null" | "boolean";

export function createTranscriptJsonSelector(schema: { readonly ast: SchemaAST.AST }) {
  const ast = SchemaAST.toEncoded(schema.ast);
  const includes = (node: SchemaAST.AST, path: JsonPath, index: number): boolean => {
    if (index === path.length) return true;
    switch (node._tag) {
      case "Objects":
        if (node.indexSignatures.length > 0) return true;
        return node.propertySignatures.some(
          (property) =>
            String(property.name) === path[index] && includes(property.type, path, index + 1),
        );
      case "Arrays": {
        const key = path[index];
        if (typeof key !== "number") return true;
        const element = node.elements[key];
        if (element) return includes(element, path, index + 1);
        return node.rest.length === 0 || node.rest.some((item) => includes(item, path, index + 1));
      }
      case "Union":
        return node.types.some((type) => includes(type, path, index));
      case "Suspend":
        return includes(node.thunk(), path, index);
      case "Unknown":
      case "Any":
      case "ObjectKeyword":
      case "Declaration":
        return true;
      default:
        return false;
    }
  };
  return (path: JsonPath) => includes(ast, path, 0);
}

export class TranscriptJsonLimitError extends Schema.TaggedError<TranscriptJsonLimitError>()(
  "TranscriptJsonLimitError",
  { message: Schema.String },
) {}

// Dropped records still tokenize for trailing type fields, capped without assembling.
const MAX_DROPPED_VALUE_CHARS = 4096;

export function createTranscriptJsonReader(
  // Returning false stops assembling and makes finish() return undefined.
  reserve: (bytes: number) => boolean | void,
  selectPath: (path: JsonPath, kind: JsonValueKind) => boolean,
  options?: {
    readonly maxDepth?: number;
    // Reports each selected top-level string field as soon as it ends, before the record does.
    readonly onTopLevelString?: (key: string, value: string) => void;
    // Reports a top-level string whose key (undefined) or value was cut by reserve,
    // unlike values dropped under the cap which are too long to match.
    readonly onTopLevelStringDropped?: (key: string | undefined) => void;
  },
) {
  // 3.6.0 omits the synchronous tokenizer from types; parser() adds an unnecessary async generator.
  const { jsonParser } = StreamJson as typeof StreamJson & {
    jsonParser: (
      options: ParserOptions,
    ) => (input: string | typeof none) => Many<Token> | typeof none;
  };
  const tokenize = jsonParser({ packValues: false });
  const assembler = new Assembler();
  let key: string | null = null;
  let keySelected = false;
  // Truncated keys must never be reported as a field name like "type".
  let keyTruncated = false;
  let value = "";
  let valueTruncated = false;
  let depth = 0;
  let complete = false;
  let malformed = false;
  let dropped = false;

  const assemble = (token: Token) => {
    if (dropped) {
      // Track only the current string value, capped, for onTopLevelString.
      if (token.name === "startString") {
        value = "";
        valueTruncated = false;
      } else if (token.name === "stringChunk" && !valueTruncated) {
        // Once truncated, never append again so later chunks cannot form a suffix.
        if (value.length + token.value.length > MAX_DROPPED_VALUE_CHARS) {
          valueTruncated = true;
          value = "";
        } else {
          value += token.value;
        }
      }
      return;
    }
    if (
      reserve(
        64 + ("value" in token && typeof token.value === "string" ? token.value.length * 2 : 0),
      ) === false
    ) {
      const valueWasTruncated = valueTruncated;
      dropped = true;
      value = "";
      valueTruncated = true;
      // Report drops inside a selected top-level string unless endString already reported it.
      const parent = stack[0];
      if (
        selectedValue &&
        stack.length === 1 &&
        typeof parent?.key === "string" &&
        !parent.keyTruncated &&
        (token.name === "startString" ||
          token.name === "stringChunk" ||
          (token.name === "endString" && valueWasTruncated))
      ) {
        options?.onTopLevelStringDropped?.(parent.key);
      }
      return;
    }
    switch (token.name) {
      case "startString":
      case "startNumber":
        value = "";
        valueTruncated = false;
        break;
      case "stringChunk":
      case "numberChunk":
        value += token.value;
        break;
      case "endString":
        assembler.consume({ name: "stringValue", value });
        value = "";
        break;
      case "endNumber":
        assembler.consume({ name: "numberValue", value });
        value = "";
        break;
      default:
        assembler.consume(token);
    }
  };
  // Preserve actual keys; adjacent duplicates share a path, but JSON.parse keeps the last value.
  const stack: Array<{
    path: JsonPath;
    key: string | number | null;
    keyTruncated: boolean;
    selected: boolean;
  }> = [];
  let selectedValue = false;
  let pendingTopLevelStringDrop = false;
  const startValue = (kind: JsonValueKind) => {
    const parent = stack.at(-1);
    const path = parent?.selected ? [...parent.path, parent.key] : [];
    const selected = (parent?.selected ?? true) && selectPath(path, kind);
    if (selected && typeof parent?.key === "string" && !parent.keyTruncated) {
      const wasDropped = dropped;
      assemble({ name: "keyValue", value: parent.key });
      if (!wasDropped && dropped && kind === "string" && stack.length === 1) {
        pendingTopLevelStringDrop = true;
      }
    }
    return { path, selected };
  };
  const endValue = () => {
    const parent = stack.at(-1);
    if (parent && typeof parent.key === "number") parent.key++;
  };
  const selectToken = (token: Token | typeof none) => {
    if (token === none) return;
    switch (token.name) {
      case "keyValue": {
        const parent = stack.at(-1);
        if (parent) {
          parent.key = token.value;
          parent.keyTruncated = keyTruncated;
        }
        return;
      }
      case "startObject":
      case "startArray": {
        const frame = startValue(token.name === "startObject" ? "object" : "array");
        stack.push({
          ...frame,
          key: token.name === "startArray" ? 0 : null,
          keyTruncated: false,
        });
        if (frame.selected) assemble(token);
        return;
      }
      case "endObject":
      case "endArray":
        if (stack.pop()?.selected) assemble(token);
        endValue();
        return;
      case "startString":
      case "startNumber":
        selectedValue = startValue(token.name === "startString" ? "string" : "number").selected;
        if (selectedValue) assemble(token);
        return;
      case "endString":
      case "endNumber":
        if (selectedValue) {
          const parent = stack[0];
          if (
            token.name === "endString" &&
            stack.length === 1 &&
            typeof parent?.key === "string" &&
            !parent.keyTruncated
          ) {
            if (!valueTruncated) {
              options?.onTopLevelString?.(parent.key, value);
            } else if (pendingTopLevelStringDrop) {
              options?.onTopLevelStringDropped?.(parent.key);
            }
          }
          if (token.name === "endString") pendingTopLevelStringDrop = false;
          assemble(token);
        }
        endValue();
        return;
      case "nullValue":
      case "trueValue":
      case "falseValue":
        if (startValue(token.name === "nullValue" ? "null" : "boolean").selected) assemble(token);
        endValue();
        return;
      default:
        if (selectedValue) assemble(token);
    }
  };
  const consume = (input: string | typeof none) => {
    if (malformed) return;
    try {
      const tokens = tokenize(input);
      if (tokens === none) return;
      for (const token of tokens.values) {
        if (token.name === "startObject" || token.name === "startArray") {
          if (++depth > (options?.maxDepth ?? 128))
            throw new TranscriptJsonLimitError({
              message: "Transcript JSON nesting exceeds the depth limit",
            });
        } else if (token.name === "endObject" || token.name === "endArray") {
          if (--depth === 0) complete = true;
        }
        if (token.name === "startKey") {
          key = "";
          keySelected = stack.at(-1)?.selected !== false;
          keyTruncated = false;
        } else if (token.name === "stringChunk" && key !== null) {
          if (keySelected && !keyTruncated) {
            if (dropped) {
              if (key.length + token.value.length <= MAX_DROPPED_VALUE_CHARS) {
                key += token.value;
              } else {
                // Past the cap, the retained prefix cannot be trusted as a key.
                keyTruncated = true;
              }
            } else if (reserve(token.value.length * 2) === false) {
              // Incomplete key: keep scanning, but the unseen remainder could complete any field name, so report top-level cut keys as unknown.
              dropped = true;
              keyTruncated = true;
              if (stack.length === 1) options?.onTopLevelStringDropped?.(undefined);
            } else {
              key += token.value;
            }
          }
        } else if (token.name === "endKey") {
          selectToken({ name: "keyValue", value: key ?? "" });
          key = null;
          keySelected = false;
          keyTruncated = false;
        } else {
          selectToken(token);
        }
      }
    } catch (cause) {
      if (cause instanceof Error && cause.message.startsWith("Parser ")) {
        malformed = true;
      } else {
        throw cause;
      }
    }
  };
  return {
    write: (chunk: string) => consume(chunk),
    finish: (): unknown => {
      consume(none);
      if (malformed || dropped || !complete) return undefined;
      selectToken(none);
      return assembler.done ? assembler.current : undefined;
    },
  };
}
