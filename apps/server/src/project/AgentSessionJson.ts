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

// Dropped records stay tokenized so a later type field is still reported; values are capped, longer
// ones unreported.
const MAX_DROPPED_VALUE_CHARS = 4096;

export function createTranscriptJsonReader(
  // Returning false drops the record; finish() is then undefined.
  reserve: (bytes: number) => boolean | void,
  selectPath: (path: JsonPath, kind: JsonValueKind) => boolean,
  options?: {
    readonly maxDepth?: number;
    // Reports each selected top-level string field as soon as it ends, before the record does.
    readonly onTopLevelString?: (key: string, value: string) => void;
    // Reports a top-level string cut by the reserve budget (key undefined if the key was cut),
    // unlike a cap-dropped field, which is provably too long to match.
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
  // Retained key is only a prefix; never report it as a field name like "type".
  let keyTruncated = false;
  let value = "";
  let valueTruncated = false;
  let depth = 0;
  let complete = false;
  let malformed = false;
  let dropped = false;

  const assemble = (token: Token) => {
    if (dropped) {
      if (token.name === "startString") {
        value = "";
        valueTruncated = false;
      } else if (token.name === "stringChunk") {
        // Once truncated, stop appending: a later chunk must not rebuild a complete-looking suffix.
        if (!valueTruncated) {
          if (value.length + token.value.length > MAX_DROPPED_VALUE_CHARS) {
            valueTruncated = true;
            value = "";
          } else {
            value += token.value;
          }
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
      // A budget drop loses a selected top-level string, except at endString where selectToken
      // already reported it (unless truncated).
      const topKey = topLevelKey();
      if (
        selectedValue &&
        topKey !== undefined &&
        (token.name === "startString" ||
          token.name === "stringChunk" ||
          (token.name === "endString" && valueWasTruncated))
      ) {
        options?.onTopLevelStringDropped?.(topKey);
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
      case "endNumber":
        assembler.consume({
          name: token.name === "endString" ? "stringValue" : "numberValue",
          value,
        });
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
  const topLevelKey = (): string | undefined => {
    const parent = stack[0];
    return stack.length === 1 && typeof parent?.key === "string" && !parent.keyTruncated
      ? parent.key
      : undefined;
  };
  const startValue = (kind: JsonValueKind) => {
    const parent = stack.at(-1);
    const path = parent?.selected ? [...parent.path, parent.key] : [];
    const selected = (parent?.selected ?? true) && selectPath(path, kind);
    if (selected && typeof parent?.key === "string" && !parent.keyTruncated) {
      assemble({ name: "keyValue", value: parent.key });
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
          const topKey = topLevelKey();
          if (token.name === "endString" && topKey !== undefined && !valueTruncated) {
            options?.onTopLevelString?.(topKey, value);
          }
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
                // Past the cap the key remainder is unseen; the prefix is not a trusted field name.
                keyTruncated = true;
              }
            } else if (reserve(token.value.length * 2) === false) {
              // Keep scanning for a later type, but report this cut top-level key as unknown: its
              // remainder could complete any field name.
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
