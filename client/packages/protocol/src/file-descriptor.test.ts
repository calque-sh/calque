import { toBinary, type DescFile } from "@bufbuild/protobuf";
import { base64Encode } from "@bufbuild/protobuf/wire";
import { fileDesc } from "@bufbuild/protobuf/codegenv2";
import { FileDescriptorProtoSchema } from "@bufbuild/protobuf/wkt";
import { expect, test } from "vitest";

import { file_change_stream } from "./gen/change_stream_pb.js";
import { file_mutation } from "./gen/mutation_pb.js";

/**
 * Every value a descriptor holds or inherits, by path. A descriptor met again
 * is written as where it was first met, since descriptors name each other.
 */
function contents(file: DescFile): Map<string, unknown> {
  const met = new Map<object, string>();
  const values = new Map<string, unknown>();
  const visit = (value: unknown, path: string): void => {
    if (typeof value === "function") return;
    if (typeof value !== "object" || value === null) {
      values.set(path, value);
      return;
    }
    const first = met.get(value);
    if (first !== undefined) {
      values.set(path, `see ${first}`);
      return;
    }
    met.set(value, path);
    values.set(path, Array.isArray(value) ? value.length : "object");
    for (const key in value)
      visit((value as Record<string, unknown>)[key], `${path}.${key}`);
  };
  visit(file, file.name);
  return values;
}

test.each([file_change_stream, file_mutation])(
  "$name is described as protobuf-es describes it from bytes",
  (file) => {
    const bytes = toBinary(FileDescriptorProtoSchema, file.proto);
    const reference = contents(fileDesc(base64Encode(bytes)));
    expect(reference.size).toBeGreaterThan(500);
    expect(contents(file)).toEqual(reference);
  },
);
