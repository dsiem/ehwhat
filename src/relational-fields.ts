import type { Schema } from "effect";
import type { Column, Fields, JoinKind, SetOperator } from "./ir.js";
import * as Scalar from "./scalar.js";

export type NullableField<C extends Column> = C extends {
  readonly nullable: true;
}
  ? C
  : Scalar.Scalar<
      C["sqlType"],
      Schema.NullOr<C["schema"]>,
      true,
      C["representation"]
    >;

export function nullableField<C extends Column>(column: C): NullableField<C> {
  if (!Scalar.isScalar(column))
    throw new TypeError("Expected a scalar descriptor");
  return (
    column.nullable ? column : Scalar.nullable(column)
  ) as NullableField<C>;
}

type Padded<F extends Fields> = {
  readonly [K in keyof F]: NullableField<F[K]>;
};
function paddedFields(fields: Fields): Fields {
  return Object.freeze(
    Object.fromEntries(
      Object.entries(fields).map(([field, column]) => [
        field,
        nullableField(column),
      ]),
    ),
  );
}

export type JoinFields<
  K extends JoinKind,
  L extends Fields,
  R extends Fields,
> = readonly [
  K extends "right" | "full" ? Padded<L> : L,
  K extends "left" | "full" ? Padded<R> : R,
];

export function joinProjectionFields<
  K extends JoinKind,
  L extends Fields,
  R extends Fields,
>(kind: K, left: L, right: R): JoinFields<K, L, R>;
export function joinProjectionFields(
  kind: JoinKind,
  left: Fields,
  right: Fields,
) {
  return [
    kind === "right" || kind === "full" ? paddedFields(left) : left,
    kind === "left" || kind === "full" ? paddedFields(right) : right,
  ] as const;
}

export function validateSetOperands(
  operator: SetOperator,
  left: Fields,
  right: Fields,
): string | undefined {
  for (const [field, lhs] of Object.entries(left)) {
    const rhs = right[field];
    if (!Object.hasOwn(right, field) || !rhs) {
      return `Right operand of ${operator} is missing field ${JSON.stringify(field)}`;
    }
    if (
      lhs.sqlType !== rhs.sqlType ||
      lhs.representation !== rhs.representation
    ) {
      return `Field ${JSON.stringify(field)} has incompatible storage types or representations for ${operator}`;
    }
    if (
      operator === "union" &&
      (!Scalar.isScalar(lhs) ||
        !Scalar.isScalar(rhs) ||
        lhs.baseSchema !== rhs.baseSchema)
    ) {
      return `UNION field ${JSON.stringify(field)} requires the same underlying codec on both operands`;
    }
  }
  const extra = Object.keys(right).find((field) => !Object.hasOwn(left, field));
  return extra === undefined
    ? undefined
    : `Right operand of ${operator} has extra field ${JSON.stringify(extra)}`;
}

type UnionFields<L extends Fields, R extends Fields> = {
  readonly [K in keyof L]: K extends keyof R
    ? true extends R[K]["nullable"]
      ? NullableField<L[K]>
      : L[K]
    : L[K];
};

export type SetFields<
  Op extends SetOperator,
  L extends Fields,
  R extends Fields,
> = Op extends "union" ? UnionFields<L, R> : L;

export function setOutputFields<
  Op extends SetOperator,
  L extends Fields,
  R extends Fields,
>(operator: Op, left: L, right: R): SetFields<Op, L, R>;
export function setOutputFields(
  operator: SetOperator,
  left: Fields,
  right: Fields,
) {
  if (operator !== "union") return left;
  return Object.freeze(
    Object.fromEntries(
      Object.entries(left).map(([name, column]) => [
        name,
        Object.hasOwn(right, name) && right[name]?.nullable
          ? nullableField(column)
          : column,
      ]),
    ),
  );
}
