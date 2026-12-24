/**
 * Rewrites the `fileDesc("…")` protoc-gen-es generates, a base64 descriptor,
 * into the `fileDescriptor({ … })` of `src/file-descriptor.ts`.
 */
import { readFileSync, readdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { argv } from "node:process";
import { pathToFileURL } from "node:url";

import { create, equals, isMessage } from "@bufbuild/protobuf";
import { fileDesc } from "@bufbuild/protobuf/codegenv2";
import { FileDescriptorProtoSchema } from "@bufbuild/protobuf/wkt";

/** The fields set on `message`; what it leaves unset reads as its default. */
function literalOf(message) {
  return Object.fromEntries(
    Object.entries(message).flatMap(([name, value]) => {
      if (name === "$typeName" || name === "$unknown" || value === undefined)
        return [];
      if (!Array.isArray(value))
        return [[name, isMessage(value) ? literalOf(value) : value]];
      if (value.length === 0) return [];
      return [
        [name, value.map((one) => (isMessage(one) ? literalOf(one) : one))],
      ];
    }),
  );
}

/** Reserved numbers and names bind whoever edits the `.proto`, not a reader. */
function dropReserved({ messageType, nestedType = messageType, enumType }) {
  for (const one of [...nestedType, ...enumType]) {
    one.reservedRange = [];
    one.reservedName = [];
  }
  nestedType.forEach(dropReserved);
}

function inlined(source, path) {
  const generated =
    /^(export const \w+: GenFile = \/\*@__PURE__\*\/)\s*fileDesc\("([A-Za-z0-9+/=]+)"\);$/mu.exec(
      source,
    );
  if (!generated) throw new Error(`${path} has no single-file descriptor`);
  const [statement, declared, encoded] = generated;
  const { proto } = fileDesc(encoded);
  dropReserved(proto);
  const literal = literalOf(proto);
  if (
    !equals(
      FileDescriptorProtoSchema,
      create(FileDescriptorProtoSchema, literal),
      proto,
    )
  )
    throw new Error(`${path}'s descriptor is not what its literal says`);
  return source
    .replace(
      statement,
      () =>
        `// prettier-ignore\n${declared} fileDescriptor(${JSON.stringify(literal)});`,
    )
    .replace(/\bfileDesc, /u, "")
    .replace(
      /^import type \{ Message \} .*$/mu,
      (line) =>
        `${line}\n\nimport { fileDescriptor } from "../file-descriptor.js";`,
    );
}

export function inlineDescriptors(directory) {
  for (const name of readdirSync(directory)) {
    const path = join(directory, name);
    writeFileSync(path, inlined(readFileSync(path, "utf8"), name));
  }
}

if (import.meta.url === pathToFileURL(argv[1] ?? "").href)
  inlineDescriptors("src/gen");
