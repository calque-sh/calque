import { createFileRegistry, type DescFile } from "@bufbuild/protobuf";
import type {
  DescriptorProto,
  EnumDescriptorProto,
  EnumValueDescriptorProto,
  FieldDescriptorProto,
  FileDescriptorProto,
  OneofDescriptorProto,
} from "@bufbuild/protobuf/wkt";

type Fields<T> = Partial<Omit<T, "$typeName" | "$unknown">>;

type EnumLiteral = Fields<Omit<EnumDescriptorProto, "value">> & {
  readonly value: readonly Fields<EnumValueDescriptorProto>[];
};

type MessageLiteral = Fields<
  Omit<DescriptorProto, "field" | "nestedType" | "enumType" | "oneofDecl">
> & {
  readonly field?: readonly Fields<FieldDescriptorProto>[];
  readonly nestedType?: readonly MessageLiteral[];
  readonly enumType?: readonly EnumLiteral[];
  readonly oneofDecl?: readonly Fields<OneofDescriptorProto>[];
};

/** A `FileDescriptorProto`'s set fields, as `inline-descriptors.mjs` wrote them. */
export type FileLiteral = Fields<
  Omit<FileDescriptorProto, "messageType" | "enumType">
> & {
  readonly name: string;
  readonly messageType?: readonly MessageLiteral[];
  readonly enumType?: readonly EnumLiteral[];
};

/** Unset fields read as `defaults` through the prototype, as protobuf-es keeps them. */
function proto(type: string, defaults: object, ...fields: object[]) {
  return Object.assign(
    Object.create(defaults),
    { $typeName: `google.protobuf.${type}` },
    ...fields,
  );
}

function enumProto(literal: EnumLiteral): EnumDescriptorProto {
  return proto(
    "EnumDescriptorProto",
    { visibility: 0 },
    { reservedRange: [], reservedName: [] },
    literal,
    {
      value: literal.value.map((value) =>
        proto("EnumValueDescriptorProto", {}, value),
      ),
    },
  );
}

function messageProto(literal: MessageLiteral): DescriptorProto {
  const {
    field = [],
    nestedType = [],
    enumType = [],
    oneofDecl = [],
  } = literal;
  return proto(
    "DescriptorProto",
    { visibility: 0 },
    {
      extension: [],
      extensionRange: [],
      reservedRange: [],
      reservedName: [],
    },
    literal,
    {
      field: field.map((one) =>
        proto(
          "FieldDescriptorProto",
          {
            label: 1,
            typeName: "",
            extendee: "",
            defaultValue: "",
            oneofIndex: 0,
            jsonName: "",
            proto3Optional: false,
          },
          one,
        ),
      ),
      nestedType: nestedType.map(messageProto),
      enumType: enumType.map(enumProto),
      oneofDecl: oneofDecl.map((one) => proto("OneofDescriptorProto", {}, one)),
    },
  );
}

/**
 * The descriptor of one `.proto` file. protobuf-es's `fileDesc` reads it from
 * bytes, for which it carries and evaluates the descriptors of protobuf's own
 * schema: 5 KB of brotli and half the schema's start-up time, once in the page
 * and once in the engine worker.
 */
export function fileDescriptor(literal: FileLiteral): DescFile {
  const file: FileDescriptorProto = proto(
    "FileDescriptorProto",
    { syntax: "", edition: 0 },
    {
      dependency: [],
      publicDependency: [],
      weakDependency: [],
      optionDependency: [],
      service: [],
      extension: [],
    },
    literal,
    {
      messageType: (literal.messageType ?? []).map(messageProto),
      enumType: (literal.enumType ?? []).map(enumProto),
    },
  );
  const described = createFileRegistry(file, () => undefined).getFile(
    literal.name,
  );
  if (!described) throw new Error(`${literal.name} describes no file`);
  return described;
}
