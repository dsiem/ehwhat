import { Schema } from "effect";
import type { Column, Representation, SqlType } from "./ir.js";
import { numericPattern } from "./numeric.js";

const descriptorType: unique symbol = Symbol("Scalar");
const descriptors = new WeakSet<object>();
interface Wire {
  readonly text: string;
  readonly int4: number;
  readonly int8: string;
  readonly numeric: string;
  readonly boolean: boolean;
}

export interface Scalar<
  T extends SqlType,
  S extends Schema.Top,
  N extends boolean = false,
  Rep extends Representation = Representation,
> extends Column {
  readonly [descriptorType]: true;
  readonly baseSchema: Schema.Top;
  readonly representation: Rep;
  readonly sqlType: T;
  readonly schema: S;
  readonly nullable: N;
}

export function isScalar(
  value: unknown,
): value is Scalar<SqlType, Schema.Top, boolean> {
  return typeof value === "object" && value !== null && descriptors.has(value);
}
function descriptor<
  const T extends SqlType,
  S extends Schema.Top,
  const N extends boolean,
  const Rep extends Representation,
>(
  sqlType: T,
  schema: S,
  nullable: N,
  representation: Rep,
  pureEncoder: boolean,
  baseSchema: Schema.Top = schema,
): Scalar<T, S, N, Rep> {
  const column = Object.freeze({
    sqlType,
    representation,
    pureEncoder,
    schema,
    baseSchema,
    nullable,
    [descriptorType]: true as const,
  });
  descriptors.add(column);
  return column;
}

export function make<
  const T extends SqlType,
  S extends Schema.Top & { readonly Encoded: NoInfer<Wire[T]> },
>(sqlType: T, schema: S): Scalar<T, S, false, symbol>;
export function make<
  const T extends SqlType,
  S extends Schema.Top & { readonly Encoded: NoInfer<Wire[T]> },
  const Rep extends NoInfer<T> | symbol,
>(sqlType: T, schema: S, representation: Rep): Scalar<T, S, false, Rep>;
export function make<T extends SqlType, S extends Schema.Top>(
  sqlType: T,
  schema: S,
  representation: T | symbol = Symbol(sqlType),
): Scalar<T, S> {
  if (
    !["text", "int4", "int8", "numeric", "boolean"].includes(sqlType) ||
    (typeof representation !== "symbol" && representation !== sqlType) ||
    !Schema.isSchema(schema)
  )
    throw new TypeError(
      "Expected a supported SQL scalar type and an Effect Schema",
    );
  return descriptor(sqlType, schema, false, representation, false);
}

export type Nullable<C extends Column> = C extends { readonly nullable: true }
  ? C
  : Scalar<
      C["sqlType"],
      | Schema.Union<readonly [Schema.Null, C["schema"]]>
      | (true extends C["nullable"] ? C["schema"] : never),
      true,
      C["representation"]
    >;

export function nullable<
  const T extends SqlType,
  S extends Schema.Top,
  const Rep extends Representation,
  C extends Scalar<T, S, boolean, Rep> = Scalar<T, S, boolean, Rep>,
>(column: C): Nullable<C>;
export function nullable(column: Scalar<SqlType, Schema.Top, boolean>) {
  if (!isScalar(column)) throw new TypeError("Expected a scalar descriptor");
  if (column.nullable) return column;
  return descriptor(
    column.sqlType,
    // SQL NULL takes precedence over a domain codec's fallback or sentinel.
    Schema.Union([Schema.Null, column.schema]),
    true,
    column.representation,
    column.pureEncoder,
    column.baseSchema,
  );
}

function builtin<
  const T extends SqlType,
  S extends Schema.Top & { readonly Encoded: NoInfer<Wire[T]> },
>(sqlType: T, schema: S) {
  return descriptor(sqlType, schema, false, sqlType, true);
}

export const text = builtin("text", Schema.String);
export const bool = builtin("boolean", Schema.Boolean);
export const int4 = builtin(
  "int4",
  Schema.Int.check(
    Schema.isBetween({ minimum: -2147483648, maximum: 2147483647 }),
  ),
);

export const int8 = builtin(
  "int8",
  Schema.BigIntFromString.check(
    Schema.isBetweenBigInt({ minimum: -(2n ** 63n), maximum: 2n ** 63n - 1n }),
  ),
);

export const numeric = builtin(
  "numeric",
  Schema.String.check(Schema.isPattern(numericPattern)),
);
